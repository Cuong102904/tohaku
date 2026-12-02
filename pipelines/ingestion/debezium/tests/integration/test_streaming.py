"""Acceptance assertions use committed records from the real Kafka consumer."""

import time

import pytest

from tohaku_cdc.status import lsn_value

pytestmark = pytest.mark.source


def attempt_events(events, key):
    return [e for e in events if e.topic.endswith(".payment_attempt") and e.key == key]


def test_insert_update_delete_and_tombstone(streaming):
    cdc = streaming
    p, m = cdc.run_id + "_p", cdc.run_id + "_m"
    key = {"attempt_id": p, "merchant_id": m}
    cdc.insert_pair(p, m)
    cdc.update_attempt(p, m, status="authorized")
    cdc.delete_pair(p, m)
    events = cdc.events_until(lambda es: any(e.tombstone for e in attempt_events(es, key)))
    records = attempt_events(events, key)
    assert [e.op for e in records] == ["c", "u", "d", None]
    assert records[0].before is None and records[0].after["status"] == "started"
    assert records[1].before["status"] == "started" and records[1].after["status"] == "authorized"
    assert records[2].before["status"] == "authorized" and records[2].after is None
    assert records[3].raw_value is None


def test_same_id_different_merchants(streaming):
    cdc = streaming
    p = cdc.run_id + "_p"
    merchants = {cdc.run_id + "_m1", cdc.run_id + "_m2"}
    for m in merchants:
        cdc.insert_pair(p, m)
    events = cdc.events_until(
        lambda es: {
            e.key.get("merchant_id")
            for e in es
            if e.topic.endswith(".payment_attempt") and e.key.get("attempt_id") == p
        }
        == merchants
    )
    assert (
        len({tuple(sorted(e.key.items())) for e in events if e.topic.endswith(".payment_attempt")})
        == 2
    )


def test_multiple_updates_one_transaction(streaming):
    cdc = streaming
    p, m = cdc.run_id + "_p", cdc.run_id + "_m"
    cdc.insert_pair(p, m)
    with cdc.db.transaction():
        cdc.update_attempt(p, m, status="authorized")
        cdc.update_attempt(p, m, status="charged")
    key = {"attempt_id": p, "merchant_id": m}
    events = cdc.events_until(
        lambda es: len([e for e in attempt_events(es, key) if e.op == "u"]) >= 2
    )
    updates = [e for e in attempt_events(events, key) if e.op == "u"]
    assert [e.after["status"] for e in updates] == ["authorized", "charged"]
    assert updates[0].offset < updates[1].offset
    assert updates[0].source["lsn"] <= updates[1].source["lsn"]
    # Debezium 3.3 ids are "<txid>:<lsn>" and the LSN part differs per event of one transaction.
    assert updates[0].transaction["id"].split(":")[0] == updates[1].transaction["id"].split(":")[0]
    assert updates[0].transaction["total_order"] < updates[1].transaction["total_order"]


def test_rollback_is_not_emitted(streaming):
    cdc = streaming
    p, m = cdc.run_id + "_rollback", cdc.run_id + "_m"

    class Rollback(Exception):
        pass

    with pytest.raises(Rollback):
        with cdc.db.transaction():
            cdc.insert_pair(p, m)
            raise Rollback()
    marker = cdc.run_id + "_marker"
    cdc.insert_pair(marker, m)
    events = cdc.events_until(
        lambda es: any(
            e.topic.endswith(".payment_attempt") and e.key.get("attempt_id") == marker for e in es
        )
    )
    assert all(e.key.get("attempt_id") != p and e.key.get("payment_id") != p for e in events)


def test_idle_source_heartbeat(streaming):
    cdc = streaming

    def progress():
        return cdc.db.execute(
            "SELECT confirmed_flush_lsn::text AS lsn FROM pg_replication_slots WHERE slot_name=%s",
            (cdc.settings.slot_name,),
        ).fetchone()["lsn"]

    before = progress()
    stamp = cdc.db.execute("SELECT updated_at FROM cdc.heartbeat WHERE id=1").fetchone()
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        later = cdc.db.execute("SELECT updated_at FROM cdc.heartbeat WHERE id=1").fetchone()
        if (
            later
            and (stamp is None or later["updated_at"] > stamp["updated_at"])
            and progress()
            and lsn_value(progress()) > lsn_value(before)
        ):
            break
        time.sleep(0.1)
    else:
        pytest.fail("Heartbeat marker and confirmed LSN did not advance")
    p, m = cdc.run_id + "_marker", cdc.run_id + "_m"
    cdc.insert_pair(p, m)
    events = cdc.events_until(lambda es: any(e.key.get("attempt_id") == p for e in es))
    assert all(
        e.source.get("table") in {"payment_intent", "payment_attempt"}
        for e in events
        if not e.tombstone
    )


def test_blocklist_delete_carries_before_keys_with_null_and_non_null_profile(streaming):
    cdc = streaming
    rows = []
    for suffix, profile_id in (("nullp", None), ("nonnullp", f"{cdc.run_id}_pro")):
        row = cdc.base_row("public.blocklist", suffix)
        row["profile_id"] = profile_id
        key = cdc.insert_row("public.blocklist", row)
        rows.append((suffix, profile_id, key))

    cdc.events_until(
        lambda es: sum(
            1
            for e in es
            if e.topic.endswith(".blocklist")
            and e.op == "c"
            and e.key.get("merchant_id", "").startswith(cdc.run_id)
        )
        == 2
    )
    for _, _, key in rows:
        cdc.delete_row("public.blocklist", key)

    events = cdc.events_until(
        lambda es: sum(
            1
            for e in es
            if e.topic.endswith(".blocklist")
            and e.tombstone
            and e.key.get("merchant_id", "").startswith(cdc.run_id)
        )
        == 2
    )
    for _, profile_id, key in rows:
        matching = [e for e in events if e.topic.endswith(".blocklist") and e.key == key]
        assert [e.op for e in matching] == ["c", "d", None]
        assert matching[1].before["merchant_id"] == key["merchant_id"]
        assert matching[1].before["fingerprint_id"] == key["fingerprint_id"]
        assert matching[1].before["profile_id"] == profile_id
        assert matching[2].tombstone and matching[2].key == key


def test_fraud_check_insert_streams_to_kafka(streaming):
    cdc = streaming
    row = cdc.base_row("public.fraud_check", "frm")
    key = cdc.insert_row("public.fraud_check", row)
    events = cdc.events_until(
        lambda es: any(
            e.topic.endswith(".fraud_check") and not e.tombstone and e.key == key for e in es
        )
    )
    ev = next(
        e for e in events if e.topic.endswith(".fraud_check") and not e.tombstone and e.key == key
    )
    assert ev.op == "c"
    assert ev.after["frm_id"] == key["frm_id"]
    assert ev.after["last_step"] == "pre_frm"
    assert ev.after["frm_status"] == "legit"


def test_upgrade_2_to_13_tables_with_preexisting_data_resnapshot_reconciles(
    cdc, source_db, policy, tmp_path
):
    from tohaku_cdc.bootstrap import bootstrap_source
    from tohaku_cdc.connector import register
    from tohaku_cdc.policy import ColumnPolicy
    from tohaku_cdc.reconcile import run_reconcile
    from tohaku_cdc.status import wait_ready

    settings = cdc.settings
    subset_tables = {
        t: policy.tables[t]
        for t in ("public.payment_intent", "public.payment_attempt", "cdc.heartbeat")
    }
    policy_2 = ColumnPolicy(subset_tables, {t: policy.keys[t] for t in subset_tables})
    with source_db.cursor() as cursor:
        cursor.execute(f'DROP PUBLICATION IF EXISTS "{settings.publication_name}"')
    source_db.commit()
    assert bootstrap_source(settings, policy_2).ok
    register(settings, policy_2, cdc.api)
    wait_ready(settings, cdc.api)

    p, m = cdc.run_id + "_up", cdc.run_id + "_um"
    cdc.insert_pair(p, m)
    cdc.events_until(lambda es: any(e.key.get("attempt_id") == p for e in es))

    # Seed pre-existing rows into all 11 new tables while the 2-table publication is active.
    new_tables = [
        t
        for t in policy.tables
        if t not in {"public.payment_intent", "public.payment_attempt", "cdc.heartbeat"}
    ]
    for idx, table in enumerate(new_tables):
        row = cdc.base_row(table, f"up{idx}")
        if table == "public.blocklist":
            row["profile_id"] = None
        cdc.insert_row(table, row)

    # Upgrade publication, then run clean re-snapshot (connector delete + offset reset + re-register).
    assert bootstrap_source(settings, policy).ok
    cdc.api.stop_connector(settings.connector_name)
    cdc.api.reset_offsets(settings.connector_name)
    cdc.api.delete_connector(settings.connector_name)
    register(settings, policy, cdc.api)
    wait_ready(settings, cdc.api)

    result = run_reconcile(settings, policy, {}, tmp_path)
    assert result["passed"], result["fail_reasons"]
    for table in policy.tables:
        if table == "cdc.heartbeat":
            continue
        metrics = result["tables"][table]
        assert (metrics["missing"], metrics["extra"], metrics["mismatched"]) == (0, 0, 0), (
            table,
            metrics,
        )
        assert metrics["pg_rows"] >= 1, table
