"""CDC-02, 03, 04, 05 and 13: changes after the snapshot."""

import time

import pytest

from support import read_topic
from tohaku_cdc.status import lsn_to_int

pytestmark = pytest.mark.source


@pytest.fixture
def live(make_env):
    env = make_env()
    env.start()
    env.wait_ready()
    return env


def _attempt(events, attempt_id, merchant_id="m1"):
    return [e for e in events if e.topic.endswith("payment_attempt") and e.key
            and e.key == {"attempt_id": attempt_id, "merchant_id": merchant_id}]


def test_insert_update_delete_and_tombstone(live):  # CDC-02
    pid, ctx = f"{live.run_id}_a", live.ctx
    ctx.insert_pair(pid, "m1")
    ctx.update_attempt(f"{pid}_1", "m1", status="authorized")
    ctx.delete_pair(pid, "m1")
    events = ctx.events_until(lambda evs: any(e.tombstone for e in _attempt(evs, f"{pid}_1")))

    mine = _attempt(events, f"{pid}_1")
    assert [e.op for e in mine] == ["c", "u", "d", None] and mine[-1].tombstone
    created, updated, deleted = mine[:3]
    assert created.before is None and created.after["status"] == "started"
    assert updated.before["status"] == "started" and updated.after["status"] == "authorized"
    assert deleted.before["status"] == "authorized" and deleted.after is None
    assert [e.offset for e in mine] == sorted(e.offset for e in mine)


def test_same_id_different_merchants(live):  # CDC-03
    pid = f"{live.run_id}_same"
    live.ctx.insert_pair(pid, "m1")
    live.ctx.insert_pair(pid, "m2")
    events = live.ctx.events_until(lambda evs: len({e.key["merchant_id"] for e in evs if e.topic.endswith("payment_attempt")}) >= 2)
    attempts = {(e.key["attempt_id"], e.key["merchant_id"]) for e in events if e.topic.endswith("payment_attempt")}
    assert attempts == {(f"{pid}_1", "m1"), (f"{pid}_1", "m2")}


def test_multiple_updates_one_transaction(live):  # CDC-04
    pid, att = f"{live.run_id}_tx", f"{live.run_id}_tx_1"
    live.ctx.insert_pair(pid, "m1")
    live.ctx.update_attempts_in_transaction([(att, "m1", {"status": "authorized"}), (att, "m1", {"status": "charged"})])
    events = live.ctx.events_until(lambda evs: sum(e.op == "u" for e in _attempt(evs, att)) >= 2)

    updates = [e for e in _attempt(events, att) if e.op == "u"]
    assert [e.after["status"] for e in updates] == ["authorized", "charged"]
    # The suffix of transaction.id is an LSN that differs per event, so only source.txId (and the
    # id's txid prefix) identify the source transaction. Decision 006 must not dedupe on transaction.id.
    assert len({e.source["txId"] for e in updates}) == 1, "both updates belong to one source transaction"
    assert len({e.transaction["id"].split(":")[0] for e in updates}) == 1
    assert updates[0].transaction["total_order"] < updates[1].transaction["total_order"]
    print("CDC-04 lsn/transaction evidence:", [(e.source["lsn"], e.transaction) for e in updates])


def test_rollback_is_not_emitted(live):  # CDC-05
    rolled, marker = f"{live.run_id}_rb", f"{live.run_id}_mark"
    live.ctx.insert_pair_then_rollback(rolled, "m1")
    live.ctx.insert_pair(marker, "m1")
    events = live.ctx.events_until(lambda evs: bool(_attempt(evs, f"{marker}_1")))
    assert not [e for e in events if e.key and rolled in str(e.key)]


def test_idle_source_heartbeat(live):  # CDC-13
    def confirmed():
        return live.ctx.read("SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = %s",
                             (live.settings.slot_name,))[0][0]

    first = confirmed()
    time.sleep(25)  # no business writes: only the heartbeat can move the slot
    assert lsn_to_int(confirmed()) > lsn_to_int(first)
    heartbeat = read_topic(live.settings, f"{live.settings.topic_prefix}.cdc.heartbeat", lambda evs: len(evs) >= 1)
    assert heartbeat and all(e.key == {"id": 1} for e in heartbeat)
    # Read the business topics from the start up to a real marker change: heartbeats were written
    # during the sleep above, so if they were mixed in they would be seen before the marker.
    marker = f"{live.run_id}_hb"
    live.ctx.insert_pair(marker, "m1")
    business = live.ctx.events_until(lambda evs: bool(_attempt(evs, f"{marker}_1")), 60)
    assert any(e.key and e.key.get("attempt_id") == f"{marker}_1" for e in business), "the reader must have read something"
    assert not [e for e in business if e.source.get("table") == "heartbeat"]
