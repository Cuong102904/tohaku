"""CDC-06, 07, 11 and the snapshot restarts. Faults need Docker, so the host wrapper injects them:

    prepare  ->  wrapper stops/restarts a service  ->  during  ->  wrapper restores it  ->  assert

Each scenario is three tests named test_<scenario>__<phase>; they run only when scripts/test-stack.sh
sets TOHAKU_SCENARIO and TOHAKU_PHASE. State passes between phases through the evidence directory.
"""

import os
import time

import httpx
import pytest
from conftest import load_test_source_settings  # tests/integration/conftest.py

from support import CdcEnv, load_state, save_state
from tohaku_cdc.bootstrap import bootstrap_source
from tohaku_cdc.connector import connector_owns_slot, register
from tohaku_cdc.status import read_status

pytestmark = [pytest.mark.source, pytest.mark.recovery]

SUFFIX = {"worker_restart": "wr", "broker_outage": "bo", "snapshot_restart": "ss",
          "rerun_tooling": "rr", "restart_after_snapshot": "ra"}
ATTEMPT = "payment_attempt"


@pytest.fixture(autouse=True)
def _phase_gate(request):
    scenario, _, phase = request.node.name.removeprefix("test_").partition("__")
    if os.environ.get("TOHAKU_SCENARIO") != scenario or os.environ.get("TOHAKU_PHASE") != phase:
        pytest.skip("runs only in its own phase, driven by scripts/test-stack.sh")


def _env(scenario) -> CdcEnv:
    return CdcEnv(load_test_source_settings(), suffix=SUFFIX[scenario])


def _attached(scenario):
    env = _env(scenario)
    state = load_state(env.run_id, scenario)
    env.attach()
    env.ctx.adopt(state.get("pairs", []))
    for prefix in state.get("bulk", []):
        env.ctx.adopt_bulk(prefix)
    return env, state


def _of(events, attempt_id):
    return [e for e in events if e.topic.endswith(ATTEMPT) and e.key and e.key["attempt_id"] == attempt_id]


def _reads(events):
    return [e for e in events if e.op == "r"]


def _assert_reads_stay_at(env, expected: int, quiet_s: float = 10) -> None:
    """Read until the `expected` snapshot READs are seen, then require that no further READ arrives."""
    env.ctx.events_until(lambda evs: len(_reads(evs)) >= expected, 90)
    try:
        env.ctx.events_until(lambda evs: len(_reads(evs)) > expected, quiet_s)
    except TimeoutError:
        return
    pytest.fail(f"more than {expected} snapshot READ events appeared: the tables were read again")


def _offsets_lsn(env) -> int:
    body = httpx.get(f"{env.api._base}/connectors/{env.settings.connector_name}/offsets", timeout=10).json()
    return int(body["offsets"][0]["offset"]["lsn"])


def _slot(env):
    return env.ctx.read("SELECT slot_name, plugin, wal_status FROM pg_replication_slots WHERE slot_name = %s",
                        (env.settings.slot_name,))


def _retained_wal(env) -> int:
    return int(env.ctx.read("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) FROM pg_replication_slots "
                            "WHERE slot_name = %s", (env.settings.slot_name,))[0][0])


# --- CDC-06: the Connect worker restarts --------------------------------------------------------

def test_worker_restart__prepare():
    env = _env("worker_restart")
    env.start()
    env.wait_ready()
    pid = f"{env.run_id}_a"
    env.ctx.insert_pair(pid, "m1")
    env.ctx.events_until(lambda evs: bool(_of(evs, f"{pid}_1")))
    time.sleep(12)  # Connect flushes source offsets every 10 s; a restart should resume from a saved one
    save_state(env.run_id, "worker_restart", {"pairs": [[pid, "m1"]], "before": pid})


def test_worker_restart__during():
    env, state = _attached("worker_restart")
    pid = f"{env.run_id}_b"
    env.ctx.insert_pair(pid, "m1")
    env.ctx.update_attempt(f"{pid}_1", "m1", status="authorized")
    env.ctx.update_attempt(f"{pid}_1", "m1", status="charged")
    save_state(env.run_id, "worker_restart", {**state, "pairs": state["pairs"] + [[pid, "m1"]], "during": pid})


def test_worker_restart__assert():
    env, state = _attached("worker_restart")
    try:
        env.wait_ready(300)
        att = f"{state['during']}_1"
        events = env.ctx.events_until(lambda evs: any(e.after and e.after.get("status") == "charged" for e in _of(evs, att)), 180)
        mine = _of(events, att)
        seen = []
        for e in mine:  # collapse deliveries repeated by the recovery, keeping order
            status = (e.after or {}).get("status")
            if status and (not seen or seen[-1] != status):
                seen.append(status)
        assert seen == ["started", "authorized", "charged"], "every committed transition must arrive, in order"
        assert [e.offset for e in mine] == sorted(e.offset for e in mine)
        assert not _reads(_of(events, f"{state['before']}_1")), "a restart must not re-snapshot"
        assert _slot(env) and _slot(env)[0][1] == "pgoutput", "the slot must still exist"
        save_state(env.run_id, "worker_restart", {**state, "duplicates": len(mine) - len({(e.source["lsn"], e.op) for e in mine})})
    finally:
        env.stop()


# --- CDC-07: the broker is down for a minute while the source keeps changing ---------------------

def test_broker_outage__prepare():
    env = _env("broker_outage")
    env.start()
    env.wait_ready()
    pid = f"{env.run_id}_a"
    env.ctx.insert_pair(pid, "m1")
    env.ctx.events_until(lambda evs: bool(_of(evs, f"{pid}_1")))
    save_state(env.run_id, "broker_outage", {"pairs": [[pid, "m1"]], "pid": pid})


def test_broker_outage__during():
    env, state = _attached("broker_outage")
    att = f"{state['pid']}_1"
    for i in range(1, 101):
        env.ctx.update_attempt(att, "m1", amount=1000 + i)
    save_state(env.run_id, "broker_outage", {**state, "retained_wal_bytes_during": _retained_wal(env)})


def test_broker_outage__assert():
    env, state = _attached("broker_outage")
    try:
        started = time.monotonic()
        env.wait_ready(300)
        catchup_s = time.monotonic() - started
        att = f"{state['pid']}_1"
        events = env.ctx.events_until(lambda evs: {e.after["amount"] for e in _of(evs, att) if e.op == "u"} >= set(range(1001, 1101)), 300)
        amounts = [e.after["amount"] for e in _of(events, att) if e.op == "u"]
        assert set(range(1001, 1101)) <= set(amounts), "no committed change may be skipped"
        firsts = list(dict.fromkeys(amounts))
        assert firsts == sorted(firsts), "per-key order must hold after the outage"
        save_state(env.run_id, "broker_outage", {**state, "catchup_seconds": round(catchup_s, 1),
                   "duplicates": len(amounts) - len(set(amounts)), "retained_wal_bytes_after": _retained_wal(env)})
    finally:
        env.stop()


# --- snapshot interrupted by a worker restart ---------------------------------------------------

def test_snapshot_restart__prepare():
    env = _env("snapshot_restart")
    prefix, target = f"{env.run_id}_b", f"{env.run_id}_t"
    env.ctx.seed_bulk(prefix, 50_000)
    env.ctx.insert_pair(target, "m1")
    env.start({"snapshot.fetch.size": "100", "max.queue.size": "256", "max.batch.size": "128"})
    deadline = time.monotonic() + 90
    while not _snapshot_running(env):
        assert time.monotonic() < deadline, "the snapshot never ran long enough to interrupt"
        time.sleep(0.1)
    save_state(env.run_id, "snapshot_restart", {"pairs": [[target, "m1"]], "bulk": [prefix], "rows": 50_001})


def _snapshot_running(env) -> bool:
    try:
        return bool(read_status(env.settings, env.api).snapshot_running)
    except Exception:  # noqa: BLE001 - Connect answers 404 for a moment after creation
        return False


def test_snapshot_restart__assert():
    env, state = _attached("snapshot_restart")
    try:
        env.wait_ready(900)
        keys, reads = set(), [0]

        def keep(event):  # count instead of retaining ~100k events in memory
            if event.op == "r" and event.topic.endswith("payment_intent"):
                reads[0] += 1
                keys.add(event.key["payment_id"])
            return False

        env.ctx.events_until(lambda evs: len(keys) >= state["rows"], 900, keep=keep)
        assert len(keys) == state["rows"], "the retried snapshot must cover every row"
        save_state(env.run_id, "snapshot_restart", {**state, "snapshot_reads": reads[0], "distinct": len(keys),
                   "duplicates": reads[0] - len(keys)})
    finally:
        env.stop()


# --- CDC-11: re-running the tooling must not reset anything --------------------------------------

def test_rerun_tooling__prepare():
    env = _env("rerun_tooling")
    pids = [f"{env.run_id}_{i}" for i in range(2)]
    for pid in pids:
        env.ctx.insert_pair(pid, "m1")
    env.start()
    env.wait_ready()
    events = env.ctx.events_until(lambda evs: len(_reads(evs)) >= 4)
    save_state(env.run_id, "rerun_tooling", {"pairs": [[p, "m1"] for p in pids], "reads": len(_reads(events)),
                                             "offset_lsn": _offsets_lsn(env)})


def test_rerun_tooling__assert():
    env, state = _attached("rerun_tooling")
    try:
        assert bootstrap_source(env.settings, env.policy,
                                slot_owner_verified=lambda: connector_owns_slot(env.settings, env.api)).ok
        assert register(env.settings, env.policy, env.api) == "unchanged"
        env.wait_ready(120)
        _assert_reads_stay_at(env, state["reads"])
        assert _offsets_lsn(env) >= state["offset_lsn"], "the saved offset must not move backwards"
        assert _slot(env), "the slot must be the same one, not a re-created one"
    finally:
        env.stop()


# --- a restart after a completed initial snapshot must not read the tables again -----------------

def test_restart_after_snapshot__prepare():
    env = _env("restart_after_snapshot")
    pids = [f"{env.run_id}_{i}" for i in range(3)]
    for pid in pids:
        env.ctx.insert_pair(pid, "m1")
    env.start()
    env.wait_ready()
    events = env.ctx.events_until(lambda evs: len(_reads(evs)) >= 6)
    time.sleep(12)
    save_state(env.run_id, "restart_after_snapshot", {"pairs": [[p, "m1"] for p in pids], "reads": len(_reads(events))})


def test_restart_after_snapshot__assert():
    env, state = _attached("restart_after_snapshot")
    try:
        env.wait_ready(300)
        fresh = f"{env.run_id}_new"
        env.ctx.insert_pair(fresh, "m1")
        events = env.ctx.events_until(lambda evs: bool(_of(evs, f"{fresh}_1")), 120)
        assert len(_reads(events)) == state["reads"], "no READ events may appear after the snapshot completed"
        _assert_reads_stay_at(env, state["reads"], quiet_s=5)
    finally:
        env.stop()
