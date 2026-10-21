import time
from urllib.parse import urlsplit
import pytest
from prometheus_client.parser import text_string_to_metric_families
from tohaku_cdc.connector import register, render_connector
from tohaku_cdc.status import wait_ready

pytestmark = pytest.mark.source


def test_initial_snapshot_existing_rows(cdc, policy):
    keys = set()
    for i in range(3):
        p, m = cdc.run_id + f"_p{i}", cdc.run_id + "_m"
        cdc.insert_pair(p, m)
        keys.add((p, m))
    register(cdc.settings, policy, cdc.api)
    events = cdc.events_until(lambda es: len([e for e in es if e.op == "r"]) >= 6)
    for table, id_field in (("payment_intent", "payment_id"), ("payment_attempt", "attempt_id")):
        rows = [e for e in events if e.topic.endswith("." + table) and e.op == "r"]
        assert {(e.key[id_field], e.key["merchant_id"]) for e in rows} == keys
        assert all(e.after["amount"] == 9007199254740993 for e in rows)
        assert all(e.after["created_at"] == 1792454400123456 for e in rows)
        for event in rows:
            from psycopg import sql
            from datetime import datetime, timezone

            columns = [rule.name for rule in policy.tables["public." + table] if rule.include]
            row = cdc.db.execute(
                sql.SQL("SELECT {} FROM public.{} WHERE {}=%s AND merchant_id=%s").format(
                    sql.SQL(",").join(map(sql.Identifier, columns)),
                    sql.Identifier(table),
                    sql.Identifier(id_field),
                ),
                (event.key[id_field], event.key["merchant_id"]),
            ).fetchone()
            for name, value in row.items():
                if isinstance(value, datetime):
                    utc = (
                        value.replace(tzinfo=timezone.utc)
                        if value.tzinfo is None
                        else value.astimezone(timezone.utc)
                    )
                    delta = utc - datetime(1970, 1, 1, tzinfo=timezone.utc)
                    value = (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds
                equal = event.after.get(name) == value
                assert equal, "Retained snapshot projection differs from source"
            complete = set(event.after) == set(columns)
            assert complete, "Snapshot retained projection has unexpected fields"


def test_snapshot_concurrent_update(cdc, policy):
    for i in range(50000):
        cdc.insert_pair(cdc.run_id + f"_p{i}", cdc.run_id + "_m")
    config = render_connector(cdc.settings, policy)
    config.update({"snapshot.fetch.size": "100", "max.queue.size": "256", "max.batch.size": "128"})
    assert not cdc.api.validate(config)
    cdc.api.put_config(cdc.settings.connector_name, config)
    host = urlsplit(cdc.settings.connect_url).hostname
    deadline = time.monotonic() + 120
    started = None
    while time.monotonic() < deadline:
        response = cdc.api.client.get(f"http://{host}:9404/metrics")
        response.raise_for_status()
        samples = [
            s
            for f in text_string_to_metric_families(response.text)
            for s in f.samples
            if s.labels.get("server") == cdc.settings.topic_prefix
            and s.name == "tohaku_cdc_snapshot_running"
        ]
        if samples and samples[0].value == 1:
            started = time.time_ns()
            break
        time.sleep(0.1)
    assert started is not None, "SnapshotRunning was not observed; fixture may be too fast"
    p, m = cdc.run_id + "_p0", cdc.run_id + "_m"
    cdc.update_attempt(p, m, status="authorized")
    updated = time.time_ns()
    response = cdc.api.client.get(f"http://{host}:9404/metrics")
    response.raise_for_status()
    running = [
        s.value
        for f in text_string_to_metric_families(response.text)
        for s in f.samples
        if s.labels.get("server") == cdc.settings.topic_prefix
        and s.name == "tohaku_cdc_snapshot_running"
    ]
    assert running == [1], "Snapshot finished before update overlap could be established"
    # Drain every record without retaining 100,000 envelopes.
    from tohaku_cdc.events import collect_events

    matching = []
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:
        batch = collect_events(
            cdc.consumer, lambda es: bool(es), max(0.001, deadline - time.monotonic()), cdc.decoder
        )
        event = batch[0]
        if event.key.get("attempt_id") == p and event.after:
            matching.append(event)
            if event.op == "u" and event.after["status"] == "authorized":
                break
    else:
        pytest.fail("Snapshot update did not reach streaming watermark")
    wait_ready(cdc.settings, cdc.api)
    current = cdc.db.execute(
        "SELECT status FROM public.payment_attempt WHERE attempt_id=%s AND merchant_id=%s", (p, m)
    ).fetchone()
    assert matching[-1].after["status"] == current["status"]
    assert started <= updated <= matching[-1].observed_ns
