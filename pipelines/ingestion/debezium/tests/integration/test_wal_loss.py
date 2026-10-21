"""CDC-14: a slot whose retained WAL is lost must be reported, never silently replaced.

Runs only through test-stack.sh wal-loss on a dedicated instance whose owner set a
small WAL budget; otherwise BLOCKED and excluded from the PASS suite.
"""

import time

import pytest
from recovery import check_fault, read_evidence, read_timeline, recovery_report, write_evidence

from tohaku_cdc.connector import register
from tohaku_cdc.status import read_status, wait_ready

MIB = 1024 * 1024


def slot_row(cdc):
    return cdc.db.execute(
        "SELECT slot_name, wal_status FROM pg_replication_slots WHERE slot_name=%s",
        (cdc.settings.slot_name,),
    ).fetchone()


@pytest.mark.fault
def test_lost_slot_is_reported(phased, policy):
    cdc = phased
    key = {"attempt_id": cdc.run_id + "_p", "merchant_id": cdc.run_id + "_m"}
    if cdc.phase == "prepare":
        register(cdc.settings, policy, cdc.api)
        wait_ready(cdc.settings, cdc.api)
        cdc.insert_pair(key["attempt_id"], key["merchant_id"])
        events = cdc.events_until(lambda es: any(e.key == key and e.op == "c" for e in es))
        config = cdc.api.get_config(cdc.settings.connector_name)
        write_evidence(
            cdc.evidence_root,
            cdc.run_id,
            "scenario",
            {
                "checkpoint_offset": max(e.offset for e in events if e.key == key),
                "slot": slot_row(cdc)["slot_name"],
                "topic_prefix": config["topic.prefix"],
                "snapshot_mode": config["snapshot.mode"],
            },
        )
    elif cdc.phase == "write":
        # Bounded synthetic WAL (no table rows) while Connect is stopped: 120s or 256MiB.
        deadline, written = time.monotonic() + 120, 0
        while slot_row(cdc)["wal_status"] != "lost":
            assert time.monotonic() < deadline and written < 256 * MIB, (
                "Slot WAL was not lost within 120s/256MiB; check the source WAL budget"
            )
            cdc.db.execute(
                "SELECT pg_logical_emit_message(false, 'tohaku_wal_fault', repeat('x', %s))", (MIB,)
            )
            written += MIB
        write_evidence(cdc.evidence_root, cdc.run_id, "wal", {"written_mib": written // MIB})
    else:
        check_fault(read_timeline(cdc.evidence_root, cdc.run_id), "connect", 0)
        state = read_evidence(cdc.evidence_root, cdc.run_id, "scenario")
        deadline = time.monotonic() + 120
        status = read_status(cdc.settings, cdc.api)
        while "FAILED" not in status.task_states and status.connector_state != "FAILED":
            assert time.monotonic() < deadline, (
                "Lost WAL was not reported as a failed task within 120s"
            )
            time.sleep(1)
            status = read_status(cdc.settings, cdc.api)
        assert status.caught_up is not True
        slot = slot_row(cdc)
        assert slot is not None and slot["slot_name"] == state["slot"], (
            "Tooling dropped or replaced the lost slot"
        )
        config = cdc.api.get_config(cdc.settings.connector_name)
        assert (config["topic.prefix"], config["snapshot.mode"]) == (
            state["topic_prefix"],
            state["snapshot_mode"],
        )
        # Other rows of the _test database are snapshotted once at prepare; only a
        # READ of this run's key after the checkpoint would mean a new snapshot.
        cdc.drain(lambda events: False, 15)
        reads = recovery_report(cdc.events, key, [], state["checkpoint_offset"])["reads"]
        assert reads == 0, "A recovery snapshot ran without an operator decision"
