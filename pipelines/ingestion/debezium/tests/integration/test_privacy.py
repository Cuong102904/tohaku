import base64
import json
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
            cdc.settings.kafka_bootstrap, output_topics(cdc.settings.topic_prefix)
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
