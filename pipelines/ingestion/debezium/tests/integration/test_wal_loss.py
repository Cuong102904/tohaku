"""CDC-14: the slot loses the WAL it needs. Runs only on a DEDICATED test instance whose owner set a
small max_slot_wal_keep_size and allowed it with TOHAKU_ALLOW_WAL_FAULT=1 (see scripts/test-stack.sh).

Phases: prepare -> wrapper stops Connect -> during -> wrapper starts Connect -> assert.
"""

import os
import time

import pytest
from conftest import load_test_source_settings  # tests/integration/conftest.py

from support import CdcEnv, load_state, save_state
from tohaku_cdc.settings import CdcError
from tohaku_cdc.status import read_status, wait_ready

pytestmark = [pytest.mark.source, pytest.mark.recovery]
SCENARIO = "wal_loss"


@pytest.fixture(autouse=True)
def _phase_gate(request):
    phase = request.node.name.removeprefix("test_wal_loss__")
    if os.environ.get("TOHAKU_SCENARIO") != SCENARIO or os.environ.get("TOHAKU_PHASE") != phase:
        pytest.skip("runs only in its own phase, driven by scripts/test-stack.sh wal-loss")
    if os.environ.get("TOHAKU_ALLOW_WAL_FAULT") != "1":
        pytest.skip("BLOCKED: no dedicated WAL-fault instance handed over (TOHAKU_ALLOW_WAL_FAULT=1)")


def _env() -> CdcEnv:
    return CdcEnv(load_test_source_settings(), suffix="wl")


def _slot_status(env):
    rows = env.ctx.read("SELECT wal_status FROM pg_replication_slots WHERE slot_name = %s", (env.settings.slot_name,))
    return rows[0][0] if rows else None


def test_wal_loss__prepare():
    env = _env()
    pid = f"{env.run_id}_a"
    env.ctx.insert_pair(pid, "m1")
    env.start()
    env.wait_ready()
    events = env.ctx.events_until(lambda evs: sum(e.op == "r" for e in evs) >= 2)
    time.sleep(12)
    save_state(env.run_id, SCENARIO, {"pairs": [[pid, "m1"]], "reads": sum(e.op == "r" for e in events)})


def test_wal_loss__during():
    env = _env()
    state = load_state(env.run_id, SCENARIO)
    env.attach()
    deadline = time.monotonic() + 120
    while _slot_status(env) != "lost" and time.monotonic() < deadline:
        env.ctx.generate_wal(max_bytes=64 * 1024 * 1024, timeout_s=60)  # synthetic, bounded; touches no table
        env.ctx.checkpoint()
        time.sleep(1)
    assert _slot_status(env) == "lost", "could not make the slot lose its WAL: is max_slot_wal_keep_size small enough?"
    save_state(env.run_id, SCENARIO, {**state, "slot_status": "lost"})


def test_wal_loss__assert():
    env = _env()
    state = load_state(env.run_id, SCENARIO)
    env.attach()
    env.ctx.adopt(state["pairs"])
    try:
        # Debezium 3.3.2 does not stop when the slot is lost: it keeps retrying (900 x 2 s, not
        # configurable) with the task still RUNNING. So the contract is "never READY", not "FAILED".
        with pytest.raises(CdcError) as exc:
            wait_ready(env.settings, env.api, timeout_s=60)
        assert exc.value.code in {"READY_TIMEOUT", "CONNECTOR_FAILED"}
        assert read_status(env.settings, env.api).stream_connected is not True
        slot = env.ctx.read("SELECT slot_name, wal_status FROM pg_replication_slots WHERE slot_name = %s",
                            (env.settings.slot_name,))
        assert slot == [(env.settings.slot_name, "lost")], "the slot must not be silently replaced"
        reads = lambda evs: sum(e.op == "r" for e in evs)  # noqa: E731
        env.ctx.events_until(lambda evs: reads(evs) >= state["reads"], 60)
        try:
            env.ctx.events_until(lambda evs: reads(evs) > state["reads"], 8)
        except TimeoutError:
            pass
        else:
            pytest.fail("a snapshot ran to 'rescue' the gap")
    finally:
        env.stop()
