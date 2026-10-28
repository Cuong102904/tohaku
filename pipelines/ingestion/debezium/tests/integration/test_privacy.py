"""CDC-09 and CDC-10: what must never leave the source, and what must not be lost."""

import json
import os

import pytest
from psycopg.types.json import Jsonb

pytestmark = pytest.mark.source


@pytest.fixture
def live(make_env):
    env = make_env()
    env.start()
    env.wait_ready()
    return env


def _mine(events, attempt_id):
    return [e for e in events if e.topic.endswith("payment_attempt") and e.key and e.key["attempt_id"] == attempt_id]


def test_excluded_canaries(live):  # CDC-09
    canary, pid = f"CANARY-{live.run_id}", f"{live.run_id}_p"
    live.ctx.insert_pair(
        pid, "m1",
        intent_extra={"description": canary, "client_secret": canary, "return_url": canary,
                      "metadata": Jsonb({"x": canary}), "customer_details": canary.encode()},
        attempt_extra={"error_message": canary, "payment_token": canary, "payment_method_data": Jsonb({"last4": canary})},
    )
    events = live.ctx.events_until(lambda evs: len(evs) >= 2)

    assert events
    for event in events:
        everything = json.dumps([event.key, event.before, event.after, event.source, event.transaction], default=str)
        assert canary not in everything
    attempt = next(e for e in events if e.topic.endswith("payment_attempt"))
    assert attempt.after["status"] == "started" and attempt.after["amount"] == 1000
    assert not {"error_message", "payment_token", "payment_method_data"} & set(attempt.after)


def test_null_toast_and_excluded_only_update(live):  # CDC-10
    pid = f"{live.run_id}_t"
    att, ctx = f"{pid}_1", live.ctx
    ctx.insert_pair(pid, "m1")

    ctx.update_attempt(att, "m1", error_code="E1")
    ctx.update_attempt(att, "m1", error_code=None)
    events = ctx.events_until(lambda evs: sum(e.op == "u" for e in _mine(evs, att)) >= 2)
    nulled = [e for e in _mine(events, att) if e.op == "u"][-1]
    assert nulled.before["error_code"] == "E1" and nulled.after["error_code"] is None

    big = os.urandom(12_000).hex()  # incompressible enough to be stored out of line (TOAST)
    ctx.update_attempt(att, "m1", payment_method=big)
    ctx.update_attempt(att, "m1", status="authorized")
    events = ctx.events_until(lambda evs: sum(e.op == "u" for e in _mine(evs, att)) >= 4)
    status_update = [e for e in _mine(events, att) if e.op == "u"][-1]
    assert status_update.after["status"] == "authorized" and status_update.after["payment_method"] == big

    before_count = sum(e.op == "u" for e in _mine(events, att))
    ctx.update_attempt(att, "m1", error_message="only an excluded column changes")
    events = ctx.events_until(lambda evs: sum(e.op == "u" for e in _mine(evs, att)) > before_count)
    assert _mine(events, att)[-1].after["status"] == "authorized"
