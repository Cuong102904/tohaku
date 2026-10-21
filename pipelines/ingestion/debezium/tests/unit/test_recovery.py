import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from recovery import check_fault, read_evidence, recovery_report, write_evidence

from tohaku_cdc.settings import CdcError, Event

KEY = {"attempt_id": "r1_p", "merchant_id": "r1_m"}


def update(offset, amount, key=KEY, op="u"):
    return Event(
        "t.public.payment_attempt", 0, offset, key, op, None, {"amount": amount}, {}, None, 0, False
    )


def test_evidence_roundtrip_stays_under_run_directory(tmp_path):
    path = write_evidence(
        tmp_path, "r1", "prepare", {"checkpoint_offset": 4, "keys": [["r1_p", "r1_m"]]}
    )
    assert path == tmp_path / "r1" / "prepare.json"
    assert read_evidence(tmp_path, "r1", "prepare")["checkpoint_offset"] == 4


@pytest.mark.parametrize(
    "run_id,name", [("../x", "prepare"), ("r1", "../prepare"), ("R1", "prepare"), ("r1", "")]
)
def test_evidence_rejects_paths_outside_run(tmp_path, run_id, name):
    with pytest.raises(CdcError):
        write_evidence(tmp_path, run_id, name, {})


def test_missing_evidence_is_reported_without_creating_it(tmp_path):
    with pytest.raises(CdcError, match="evidence"):
        read_evidence(tmp_path, "r1", "prepare")
    assert not (tmp_path / "r1").exists()


def test_fault_must_have_happened(tmp_path):
    with pytest.raises(AssertionError, match="not injected"):
        check_fault([], "kafka", 60)


def test_fault_shorter_than_requested_fails():
    timeline = [
        {"service": "kafka", "action": "stop", "ns": 0},
        {"service": "kafka", "action": "start", "ns": 30 * 10**9},
    ]
    with pytest.raises(AssertionError, match="shorter"):
        check_fault(timeline, "kafka", 60)


def test_fault_window_returns_stop_and_start():
    timeline = [
        {"service": "connect", "action": "stop", "ns": 5},
        {"service": "connect", "action": "start", "ns": 5 + 61 * 10**9},
    ]
    assert check_fault(timeline, "connect", 60) == (5, 5 + 61 * 10**9)


def test_recovery_report_counts_missing_duplicates_and_reads_after_checkpoint():
    events = [
        update(1, 100),
        update(2, 101),
        update(3, 102),
        update(4, 102),
        update(5, 104),
        update(6, 0, op="r"),
        update(7, 103, key={"attempt_id": "x", "merchant_id": "y"}),
    ]
    report = recovery_report(events, KEY, [102, 103, 104], checkpoint_offset=2)
    assert report == {"missing": [103], "duplicates": 1, "ordered": True, "reads": 1, "received": 4}


def test_recovery_report_detects_reordered_transitions():
    report = recovery_report([update(1, 2), update(2, 1)], KEY, [1, 2], checkpoint_offset=-1)
    assert report["ordered"] is False and report["missing"] == []


def fake_stack(tmp_path):
    repository = Path(__file__).resolve().parents[5]
    copied = tmp_path / "pipelines/ingestion/debezium/scripts/test-stack.sh"
    copied.parent.mkdir(parents=True)
    shutil.copyfile(repository / "pipelines/ingestion/debezium/scripts/test-stack.sh", copied)
    fakebin = tmp_path / "bin"
    fakebin.mkdir()
    (fakebin / "uv").write_text("#!/bin/sh\ncat >/dev/null\n")
    (fakebin / "docker").write_text('#!/bin/sh\nprintf \'%s\\n\' "$*" >> "$TEST_DOCKER_LOG"\n')
    for file in fakebin.iterdir():
        file.chmod(0o755)
    handoff = tmp_path / "handoff.json"
    handoff.write_text("{}")
    log = tmp_path / "docker.log"
    env = dict(
        os.environ,
        PATH=str(fakebin) + os.pathsep + os.environ["PATH"],
        COMPOSE_PROJECT_NAME="tohaku-cdc-test-rec",
        TOHAKU_SOURCE_HANDOFF_FILE=str(handoff),
        TOHAKU_ADMIN_PASSWORD_FILE="secret",
        TOHAKU_SOURCE_PASSWORD_FILE="secret",
        TOHAKU_CONNECT_SECRET_FILE="secret",
        TOHAKU_SOURCE_NETWORK="shared-source",
        TOHAKU_FAULT_SECONDS="0",
        TEST_DOCKER_LOG=str(log),
    )
    env.pop("TOHAKU_ALLOW_WAL_FAULT", None)
    return copied, env, log


def test_recovery_refuses_demo_project_before_docker(tmp_path):
    wrapper, env, log = fake_stack(tmp_path)
    env["COMPOSE_PROJECT_NAME"] = "tohaku-cdc"
    result = subprocess.run(
        ["bash", str(wrapper), "recovery"], env=env, capture_output=True, text=True
    )
    assert result.returncode == 2
    assert not log.exists()


def test_wal_loss_is_blocked_without_dedicated_fault_instance(tmp_path):
    wrapper, env, log = fake_stack(tmp_path)
    result = subprocess.run(
        ["bash", str(wrapper), "wal-loss"], env=env, capture_output=True, text=True
    )
    assert result.returncode == 3 and "BLOCKED" in result.stderr
    assert not log.exists()


def test_recovery_faults_only_core_services_of_test_project(tmp_path):
    wrapper, env, log = fake_stack(tmp_path)
    result = subprocess.run(
        ["bash", str(wrapper), "recovery"], env=env, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    calls = log.read_text().splitlines()
    faults = [c.split()[-2:] for c in calls if c.split()[-2:-1] in (["stop"], ["start"])]
    assert ["stop", "kafka"] in faults and ["start", "kafka"] in faults
    assert ["stop", "connect"] in faults and ["start", "connect"] in faults
    assert {service for _, service in faults} == {"kafka", "connect"}
    assert all("-p tohaku-cdc-test-rec" in c for c in calls if " stop " in c or " start " in c)
    timelines = list((tmp_path / ".data/cdc/tests").glob("*/timeline.jsonl"))
    assert len(timelines) == 3
    entries = [json.loads(line) for t in timelines for line in t.read_text().splitlines()]
    assert {(e["service"], e["action"]) for e in entries} == {
        ("kafka", "stop"),
        ("kafka", "start"),
        ("connect", "stop"),
        ("connect", "start"),
    }
    phases = [c for c in calls if "TOHAKU_RECOVERY_PHASE=" in c]
    assert phases and all("-m fault" in c for c in phases)


def test_timeline_is_read_from_wrapper_jsonl(tmp_path):
    from recovery import read_timeline

    (tmp_path / "r1").mkdir()
    (tmp_path / "r1/timeline.jsonl").write_text('{"service":"kafka","action":"stop","ns":1}\n')
    assert read_timeline(tmp_path, "r1") == [{"service": "kafka", "action": "stop", "ns": 1}]
    assert read_timeline(tmp_path, "r2") == []


def test_drain_keeps_events_received_before_timeout():
    from support import TestContext
    from test_test_safety import settings as safe_settings

    context = TestContext(safe_settings(), "abc")
    arrivals = [update(1, 1001), None]

    def events_until(predicate, timeout_s):
        event = arrivals.pop(0) if arrivals else None
        if event is None:
            raise CdcError("TIMEOUT", "no more events")
        context.events.append(event)
        return context.events

    context.events_until = events_until
    assert context.drain(lambda events: False, 0.05) is False
    assert [e.offset for e in context.events] == [1]


@pytest.mark.parametrize(
    "phase,fresh,consume,keep",
    [
        ("prepare", True, True, True),
        ("write", False, False, True),
        ("assert-recovered", False, True, False),
    ],
)
def test_phase_plan_consumes_wherever_events_are_read(phase, fresh, consume, keep):
    from recovery import phase_plan

    assert phase_plan(phase) == {"fresh": fresh, "consume": consume, "keep_namespace": keep}


def test_failed_phase_is_detected_from_test_report():
    from types import SimpleNamespace

    from recovery import run_failed

    assert run_failed(SimpleNamespace(rep_call=SimpleNamespace(failed=True))) is True
    assert (
        run_failed(
            SimpleNamespace(
                rep_setup=SimpleNamespace(failed=False), rep_call=SimpleNamespace(failed=False)
            )
        )
        is False
    )
    assert run_failed(SimpleNamespace()) is True  # no report means the test never completed


def test_report_hook_is_registered_for_fixtures():
    import conftest

    assert hasattr(conftest, "pytest_runtest_makereport")


def test_snapshot_reads_count_only_this_run():
    from recovery import snapshot_reads

    def mine(i, op="r"):
        return Event(
            "t.public.payment_attempt",
            0,
            i,
            {"attempt_id": f"r1_p{i}", "merchant_id": "r1_m"},
            op,
            None,
            {},
            {},
            None,
            0,
            False,
        )

    foreign = Event(
        "t.public.payment_attempt",
        0,
        9,
        {"attempt_id": "x", "merchant_id": "other"},
        "r",
        None,
        {},
        {},
        None,
        0,
        False,
    )
    intent = Event(
        "t.public.payment_intent",
        0,
        8,
        {"payment_id": "r1_p0", "merchant_id": "r1_m"},
        "r",
        None,
        {},
        {},
        None,
        0,
        False,
    )
    seen, reads = snapshot_reads([mine(0), mine(0), mine(1), mine(2, "c"), foreign, intent], "r1_m")
    assert seen == {"r1_p0", "r1_p1"} and reads == 3
