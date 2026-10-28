"""CDC-01 and CDC-08: the initial snapshot, with and without concurrent changes."""

import time

import pytest

from tohaku_cdc.settings import CdcError
from tohaku_cdc.status import read_status

pytestmark = pytest.mark.source


def _ids(events, topic_suffix, *key_names):
    return {tuple(e.key[k] for k in key_names) for e in events if e.topic.endswith(topic_suffix)}


def test_initial_snapshot_existing_rows(make_env):  # CDC-01
    env = make_env()
    pids = [f"{env.run_id}_s{i}" for i in range(3)]
    for pid in pids:
        env.ctx.insert_pair(pid, "m1")
    env.start()
    env.wait_ready()

    events = env.ctx.events_until(lambda evs: sum(e.op == "r" for e in evs) >= 6)
    reads = [e for e in events if e.op == "r"]
    assert _ids(reads, "payment_intent", "payment_id", "merchant_id") == {(p, "m1") for p in pids}
    assert _ids(reads, "payment_attempt", "attempt_id", "merchant_id") == {(f"{p}_1", "m1") for p in pids}

    db = {r[0]: r[1:] for r in env.ctx.read(
        "SELECT payment_id, status, amount FROM public.payment_intent WHERE payment_id = ANY(%s)", (pids,))}
    for event in (e for e in reads if e.topic.endswith("payment_intent")):
        assert (event.after["status"], event.after["amount"]) == db[event.key["payment_id"]]
        assert event.source["snapshot"] != "false"


def test_snapshot_concurrent_update(make_env):  # CDC-08
    env = make_env()
    target = f"{env.run_id}_target"
    env.ctx.seed_bulk(f"{env.run_id}_b", 50_000)
    env.ctx.insert_pair(target, "m1")
    env.start({"snapshot.fetch.size": "100", "max.queue.size": "256", "max.batch.size": "128"})

    deadline = time.monotonic() + 90
    while True:  # change a row only while the snapshot is demonstrably running
        try:
            if read_status(env.settings, env.api).snapshot_running:
                break
        except CdcError as error:  # Connect answers 404 for a moment after a connector is created
            if error.code != "CONNECTOR_NOT_FOUND":
                raise
        assert time.monotonic() < deadline, "the snapshot never ran long enough to overlap: the fixture is too fast"
        time.sleep(0.1)
    env.ctx.update_attempt(f"{target}_1", "m1", status="authorized")
    env.wait_ready(timeout_s=900)

    mine = lambda e: e.key and e.key.get("attempt_id") == f"{target}_1"  # noqa: E731
    events = env.ctx.events_until(
        lambda evs: any(mine(e) and e.after and e.after["status"] == "authorized" for e in evs), 240, keep=mine)
    assert events[-1].after["status"] == "authorized"
    assert env.ctx.read("SELECT status::text FROM public.payment_attempt WHERE attempt_id = %s",
                        (f"{target}_1",)) == [("authorized",)]
