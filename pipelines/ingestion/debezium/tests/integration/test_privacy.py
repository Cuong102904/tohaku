import base64
import json
import os
import random
import string

import httpx
import pytest
from psycopg.types.json import Jsonb

from tohaku_cdc.avro import read_raw_messages
from tohaku_cdc.connector import output_topics

pytestmark = pytest.mark.source


def registered_row_fields(settings, topic):
    """Column names of the row schema the registry holds for this topic (latest version)."""
    response = httpx.get(
        f"{settings.ccompat_url}/subjects/{topic}.Value/versions/latest", timeout=10
    )
    response.raise_for_status()
    return {field["name"] for field in json.loads(response.json()["schema"])["fields"]}


def test_excluded_canaries(streaming, policy, caplog):
    cdc = streaming
    p, m = cdc.run_id + "_p", cdc.run_id + "_m"
    cdc.insert_pair(p, m)
    canary = "SYNTHETIC_CANARY_" + cdc.run_id
    cdc.update_attempt(
        p,
        m,
        browser_info=Jsonb({"canary": canary}),
        error_reason=canary,
        encrypted_payment_method_data=canary.encode(),
        status="authorized",
    )
    events = cdc.events_until(
        lambda es: any(e.key.get("attempt_id") == p and e.op == "u" for e in es)
    )
    serialized = json.dumps([(e.raw_key, e.raw_value) for e in events], default=repr)
    # Boolean assertions avoid printing any schema or payload on failure.
    canary_absent = canary not in serialized
    assert canary_absent, "Excluded canary leaked into Kafka"
    bytes_absent = base64.b64encode(canary.encode()).decode() not in serialized
    assert bytes_absent, "Excluded BYTEA leaked into Kafka"
    # The registered schema is checked below; here the raw wire bytes of every run topic.
    raw = b"".join(
        (k or b"") + (v or b"")
        for _, k, v in read_raw_messages(
            cdc.settings.kafka_bootstrap, output_topics(cdc.settings.topic_prefix, policy)
        )
    )
    raw_absent = canary.encode() not in raw and canary.encode() not in base64.b64encode(raw)
    assert raw_absent, "Excluded canary leaked into raw Kafka bytes"
    logs_clean = canary not in caplog.text
    assert logs_clean, "Excluded canary leaked into tooling logs"
    for event in events:
        if event.tombstone:
            continue
        table = "public." + event.source["table"]
        excluded = {rule.name for rule in policy.tables[table] if not rule.include}
        schema_clean = not registered_row_fields(cdc.settings, event.topic) & excluded
        assert schema_clean, "Excluded fields leaked into the registered value schema"
        payload_clean = not set(event.after or {}) & excluded
        assert payload_clean, "Excluded fields leaked into payload"
        amount_valid = event.after["amount"] == 9007199254740993
        assert amount_valid, "Retained amount changed"
    status_valid = any(
        e.op == "u" and e.after.get("status") == "authorized" for e in events if e.after
    )
    assert status_valid, "Authorized status was not retained"


def test_null_toast_and_excluded_only_update(streaming):
    cdc = streaming
    p, m = cdc.run_id + "_p", cdc.run_id + "_m"
    cdc.insert_pair(p, m)
    rng = random.Random(17)
    toast = "".join(rng.choices(string.ascii_letters + string.digits, k=12000))
    cdc.update_attempt(p, m, payment_method=toast, error_code=None)
    cdc.update_attempt(p, m, status="authorized")
    cdc.update_attempt(p, m, error_reason="SYNTHETIC_EXCLUDED_ONLY")
    events = cdc.events_until(
        lambda es: len([e for e in es if e.key.get("attempt_id") == p and e.op == "u"]) >= 3
    )
    updates = [e for e in events if e.key.get("attempt_id") == p and e.op == "u"]
    assert len(updates) == 3
    null_preserved = all(e.after["error_code"] is None for e in updates)
    assert null_preserved, "Retained null changed"
    toast_retained = all(e.after["payment_method"] == toast for e in updates)
    assert toast_retained, "Retained TOAST value was lost"
    status_valid = updates[-1].after["status"] == "authorized"
    assert status_valid, "Authorized status was not retained"


def test_excluded_canaries_all_13_tables(streaming, policy, caplog):
    cdc = streaming
    canary = f"CANARY_{cdc.run_id}"
    oltp_tables = [t for t in policy.tables if t != "cdc.heartbeat"]
    inserted_keys = {}
    for idx, table in enumerate(oltp_tables):
        payload = cdc.canary_payload(table, canary, f"c{idx}")
        key = cdc.insert_row(table, payload)
        inserted_keys[table] = key
        updates = cdc.canary_update(table, canary)
        if updates:
            cdc.update_row(table, key, **updates)
        cdc.delete_row(table, key)

    def all_deleted(es):
        seen_ops = {}
        for e in es:
            if e.tombstone or "table" not in e.source:
                continue
            tbl = "public." + e.source["table"]
            if tbl in inserted_keys:
                seen_ops.setdefault(tbl, set()).add(e.op)
        return len(seen_ops) == len(oltp_tables) and all(
            {"c", "u", "d"} <= ops for ops in seen_ops.values()
        )

    events = cdc.events_until(all_deleted, timeout_s=180)
    serialized = json.dumps([(e.raw_key, e.raw_value) for e in events], default=repr)
    assert canary not in serialized, "Excluded canary leaked into serialized envelope"
    assert canary.encode().hex() not in serialized, "Excluded hex canary leaked into envelope"
    for offset in (0, 1, 2):
        b64_core = base64.b64encode(b"\x00" * offset + canary.encode()).decode()
        fragment = b64_core[4 if offset else 0 :].rstrip("=")
        assert fragment not in serialized, f"Excluded base64 offset={offset} leaked into envelope"

    raw = b"".join(
        (k or b"") + (v or b"")
        for _, k, v in read_raw_messages(
            cdc.settings.kafka_bootstrap, output_topics(cdc.settings.topic_prefix, policy)
        )
    )
    assert canary.encode() not in raw, "Excluded canary leaked into raw Kafka wire bytes"
    assert canary.encode().hex().encode() not in raw, "Excluded hex canary leaked into wire bytes"
    for offset in (0, 1, 2):
        b64_core = base64.b64encode(b"\x00" * offset + canary.encode())
        fragment = b64_core[4 if offset else 0 :].rstrip(b"=")
        assert fragment not in raw, f"Excluded base64 offset={offset} leaked into wire bytes"
    assert canary not in caplog.text, "Excluded canary leaked into tooling logs"

    checked_schemas = set()
    for event in events:
        if event.tombstone or "table" not in event.source:
            continue
        table = "public." + event.source["table"]
        excluded = {rule.name for rule in policy.tables[table] if not rule.include}
        if event.topic not in checked_schemas:
            assert not (registered_row_fields(cdc.settings, event.topic) & excluded), table
            checked_schemas.add(event.topic)
        assert not (set(event.after or {}) & excluded), table
        assert not (set(event.before or {}) & excluded), table


def test_refund_toast_replica_identity_full_preserved(streaming):
    cdc = streaming
    # High-entropy incompressible payload (>8KB decoded = 16,000 hex chars) forces Postgres TOAST storage.
    toast = os.urandom(8000).hex()

    def refund_toast_stats():
        return cdc.db.execute(
            "SELECT relreplident, COALESCE(pg_relation_size(reltoastrelid), 0) AS toast_bytes "
            "FROM pg_class WHERE oid = to_regclass('public.refund')"
        ).fetchone()

    before_stats = refund_toast_stats()
    assert before_stats["relreplident"] == "f"

    row = cdc.base_row("public.refund", "toast")
    row["refund_error_code"] = toast
    row["refund_status"] = "pending"
    key = cdc.insert_row("public.refund", row)

    after_stats = refund_toast_stats()
    assert after_stats["toast_bytes"] > before_stats["toast_bytes"], (
        "refund_error_code was compressed/inlined instead of written out-of-line to TOAST"
    )

    cdc.update_row("public.refund", key, refund_status="success")
    events = cdc.events_until(
        lambda es: any(
            e.topic.endswith(".refund")
            and not e.tombstone
            and e.key.get("refund_id") == key["refund_id"]
            and e.op == "u"
            for e in es
        )
    )
    refund_events = [
        e
        for e in events
        if e.topic.endswith(".refund")
        and not e.tombstone
        and e.key.get("refund_id") == key["refund_id"]
    ]
    assert [e.op for e in refund_events] == ["c", "u"]
    assert refund_events[0].after["refund_error_code"] == toast
    assert refund_events[1].before["refund_error_code"] == toast
    assert refund_events[1].after["refund_error_code"] == toast
    assert refund_events[1].after["refund_status"] == "success"
