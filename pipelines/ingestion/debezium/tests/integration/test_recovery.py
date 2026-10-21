"""Recovery acceptance (CDC-06/07/11, snapshot restart) against the real stack.

Fault scenarios run as phases driven by test-stack.sh recovery: prepare, write while
the service is stopped, then assert-recovered after restart. BLOCKED without handoff.
"""

import time

import pytest
from recovery import (
    check_fault,
    read_evidence,
    read_timeline,
    recovery_report,
    snapshot_reads,
    write_evidence,
)

from tohaku_cdc.bootstrap import bootstrap_source
from tohaku_cdc.connector import register, render_connector
from tohaku_cdc.registry import make_client
from tohaku_cdc.settings import CdcError
from tohaku_cdc.status import lsn_value, wait_ready

# Amounts are a deterministic sequence so every committed change maps to one event.
AMOUNTS = list(range(1001, 1101))


def attempt_key(cdc):
    return {"attempt_id": cdc.run_id + "_p", "merchant_id": cdc.run_id + "_m"}


def slot_state(cdc):
    return cdc.db.execute(
        "SELECT slot_name, confirmed_flush_lsn::text AS confirmed FROM pg_replication_slots WHERE slot_name=%s",
        (cdc.settings.slot_name,),
    ).fetchone()


def committed_lsn(cdc):
    response = cdc.api.client.get(
        cdc.api.base_url + "/connectors/" + cdc.settings.connector_name + "/offsets"
    )
    response.raise_for_status()
    lsns = [item["offset"].get("lsn") for item in response.json()["offsets"]]
    return max((lsn for lsn in lsns if lsn is not None), default=None)


def prepare_streaming(cdc, policy):
    key = attempt_key(cdc)
    register(cdc.settings, policy, cdc.api)
    wait_ready(cdc.settings, cdc.api)
    cdc.insert_pair(key["attempt_id"], key["merchant_id"])
    cdc.update_attempt(key["attempt_id"], key["merchant_id"], amount=1000)
    events = cdc.events_until(lambda es: any(e.key == key and e.op == "u" for e in es))
    update = next(e for e in events if e.key == key and e.op == "u")
    checkpoint, lsn = update.offset, update.source["lsn"]
    # Fault only after Connect has flushed the source offset past the checkpoint.
    deadline = time.monotonic() + 60
    while (committed_lsn(cdc) or 0) < lsn:
        assert time.monotonic() < deadline, "Connect did not flush source offsets within 60 seconds"
        time.sleep(1)
    write_evidence(
        cdc.evidence_root,
        cdc.run_id,
        "scenario",
        {
            "checkpoint_offset": checkpoint,
            "slot": slot_state(cdc)["slot_name"],
            "confirmed": slot_state(cdc)["confirmed"],
            "committed_lsn": committed_lsn(cdc),
        },
    )


def assert_caught_up(cdc, service, min_down_s):
    check_fault(read_timeline(cdc.evidence_root, cdc.run_id), service, min_down_s)
    state = read_evidence(cdc.evidence_root, cdc.run_id, "scenario")
    key = attempt_key(cdc)
    complete = cdc.drain(
        lambda events: not recovery_report(events, key, AMOUNTS, state["checkpoint_offset"])[
            "missing"
        ],
        300,
    )
    report = recovery_report(cdc.events, key, AMOUNTS, state["checkpoint_offset"])
    # The report survives cleanup; it holds counts and synthetic amounts only.
    write_evidence(cdc.evidence_root, cdc.run_id, "report", {**report, "complete": complete})
    assert complete, f"{len(report['missing'])} committed changes missing after 300s catch-up"
    assert report["ordered"], "Committed transitions arrived out of order for one key"
    assert report["reads"] == 0, "Restart re-ran a snapshot that had already completed"
    slot = slot_state(cdc)
    assert slot["slot_name"] == state["slot"], "Tooling replaced the replication slot"
    assert lsn_value(slot["confirmed"]) >= lsn_value(state["confirmed"])
    assert committed_lsn(cdc) >= state["committed_lsn"], "Connect source offset was reset"


def run_outage(cdc, policy, service, min_down_s):
    key = attempt_key(cdc)
    if cdc.phase == "prepare":
        prepare_streaming(cdc, policy)
    elif cdc.phase == "write":
        # One committed transaction per change, written while the service is down.
        for amount in AMOUNTS:
            cdc.update_attempt(key["attempt_id"], key["merchant_id"], amount=amount)
    else:
        assert_caught_up(cdc, service, min_down_s)


@pytest.mark.fault
def test_broker_outage_catch_up(phased, policy):
    """CDC-07: broker down 60s while 100 updates commit."""
    run_outage(phased, policy, "kafka", 60)


@pytest.mark.fault
def test_worker_restart_after_offset_flush(phased, policy):
    """CDC-06: Connect worker stopped after offsets flush, restarted later."""
    run_outage(phased, policy, "connect", 60)


@pytest.mark.fault
def test_interrupted_initial_snapshot_converges(phased, policy):
    """Initial snapshot interrupted while SnapshotRunning; the retry must converge."""
    cdc = phased
    if cdc.phase == "prepare":
        for i in range(50000):
            cdc.insert_pair(cdc.run_id + f"_p{i}", cdc.run_id + "_m")
        config = render_connector(cdc.settings, policy)
        config.update(
            {"snapshot.fetch.size": "100", "max.queue.size": "256", "max.batch.size": "128"}
        )
        cdc.api.put_config(cdc.settings.connector_name, config)
        deadline = time.monotonic() + 120
        while not wait_snapshot_running(cdc):
            assert time.monotonic() < deadline, (
                "SnapshotRunning was not observed; fixture may be too fast"
            )
            time.sleep(0.1)
        write_evidence(
            cdc.evidence_root, cdc.run_id, "scenario", {"snapshot_running_ns": time.time_ns()}
        )
    elif cdc.phase == "assert-recovered":
        stop_ns, _ = check_fault(read_timeline(cdc.evidence_root, cdc.run_id), "connect", 0)
        running_ns = read_evidence(cdc.evidence_root, cdc.run_id, "scenario")["snapshot_running_ns"]
        # 100,000 rows at fetch size 100 take ~50s, so a stop within 10s of SnapshotRunning interrupts it.
        assert 0 <= stop_ns - running_ns < 10_000_000_000, (
            "Connect was not stopped while the snapshot ran"
        )
        wait_ready(cdc.settings, cdc.api)
        expected = {p for p, _ in cdc.owned}
        merchant = cdc.run_id + "_m"
        seen, reads = set(), 0
        # Count only this run's READs, without retaining 100,000+ schema-bearing envelopes.
        deadline = time.monotonic() + 300
        while seen != expected and time.monotonic() < deadline:
            try:
                batch = cdc.events_until(
                    lambda events: len(events) > 0, timeout_s=min(5, deadline - time.monotonic())
                )
            except CdcError as error:
                if error.code != "TIMEOUT":
                    raise
                continue
            keys, count = snapshot_reads(batch, merchant)
            seen |= keys
            reads += count
            cdc.events.clear()
        write_evidence(
            cdc.evidence_root,
            cdc.run_id,
            "report",
            {"expected": len(expected), "seen": len(seen), "reads": reads},
        )
        assert seen == expected, f"{len(expected - seen)} snapshot rows missing after retry"
        # Exactly-once: the killed task's open transaction is aborted, so read_committed consumers
        # may see no repeated READs at all; batches committed before the stop may repeat.
        assert reads >= len(expected)


def wait_snapshot_running(cdc):
    from urllib.parse import urlsplit

    from prometheus_client.parser import text_string_to_metric_families

    host = urlsplit(cdc.settings.connect_url).hostname
    response = cdc.api.client.get(f"http://{host}:9404/metrics")
    response.raise_for_status()
    return any(
        s.value == 1
        for f in text_string_to_metric_families(response.text)
        for s in f.samples
        if s.labels.get("server") == cdc.settings.topic_prefix
        and s.name == "tohaku_cdc_snapshot_running"
    )


@pytest.mark.source
def test_bootstrap_and_register_rerun_keep_streaming(streaming, policy):
    """CDC-11: rerunning bootstrap/register neither resets offsets nor re-snapshots."""
    cdc = streaming
    key = attempt_key(cdc)
    cdc.insert_pair(key["attempt_id"], key["merchant_id"])
    cdc.update_attempt(key["attempt_id"], key["merchant_id"], amount=1001)
    cdc.events_until(lambda es: any(e.key == key and e.op == "u" for e in es))
    before = slot_state(cdc)
    assert bootstrap_source(cdc.settings, policy, make_client(cdc.settings)).ok
    assert register(cdc.settings, policy, cdc.api) == "unchanged"
    cdc.update_attempt(key["attempt_id"], key["merchant_id"], amount=1002)
    events = cdc.events_until(
        lambda es: any(e.key == key and e.op == "u" and e.after["amount"] == 1002 for e in es)
    )
    report = recovery_report(events, key, [1001, 1002], checkpoint_offset=-1)
    assert report["missing"] == [] and report["ordered"]
    assert report["reads"] == 0
    after = slot_state(cdc)
    assert after["slot_name"] == before["slot_name"]
    assert lsn_value(after["confirmed"]) >= lsn_value(before["confirmed"])
