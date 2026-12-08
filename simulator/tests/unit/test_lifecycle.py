from datetime import date, timedelta

import numpy as np
import pytest

from tests.conftest import SEED
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.lifecycle import simulate_order
from tohaku_sim.clock import vn_datetime

ALLOWED = {
    "started": {"authentication_pending", "authorizing", "router_declined"},
    "authentication_pending": {"authentication_failed", "authentication_successful"},
    "authentication_successful": {"authorizing"},
    "authorizing": {
        "pending",
        "charged",
        "authorized",
        "failure",
        "authorization_failed",
        "integrity_failure",
    },
    "pending": {"charged", "failure", "authorization_failed"},
    "authorized": {"capture_initiated", "void_initiated"},
    "capture_initiated": {"charged", "capture_failed"},
    "void_initiated": {"voided"},
    "charged": {"authorized"},
}
T0 = vn_datetime(date(2025, 10, 14), 20)


def _make_plans(cfg, merchants, card_world, n=3000):
    plans = []
    for i in range(n):
        arrival = Arrival(0, i, T0 + timedelta(seconds=i), merchants[i % len(merchants)])
        plans.append(simulate_order(cfg, card_world, arrival, np.random.default_rng([SEED, i])))
    return plans


@pytest.fixture(scope="module")
def plans(cfg, merchants, card_world):
    return _make_plans(cfg, merchants, card_world)


def _attempts(plan, payment_id: str | None = None):
    pid = payment_id or plan.payment_id
    prefix = f"{pid}_"
    out = {}
    for e in plan.events:
        if e.table == "payment_attempt" and e.key["attempt_id"].startswith(prefix):
            out.setdefault(e.key["attempt_id"], []).append(e)
    return out


def _intent_statuses(plan, payment_id: str | None = None):
    pid = payment_id or plan.payment_id
    return [
        e.values["status"]
        for e in plan.events
        if e.table == "payment_intent" and e.key["payment_id"] == pid
    ]


def test_events_are_time_ordered_and_start_with_intent_insert(plans):
    for plan in plans:
        first = plan.events[0]
        assert (first.op, first.table) == ("insert", "payment_intent")
        times = [e.at for e in plan.events]
        assert times == sorted(times)
        assert all(e.values["modified_at"] == e.at for e in plan.events)


def test_attempt_ids_are_sequential_and_at_most_three(plans):
    for plan in plans:
        ids = list(_attempts(plan))
        assert 1 <= len(ids) <= 3
        assert ids == [f"{plan.payment_id}_{n}" for n in range(1, len(ids) + 1)]
        if plan.double_charge_payment_id is not None:
            dc_ids = list(_attempts(plan, plan.double_charge_payment_id))
            assert dc_ids == [f"{plan.double_charge_payment_id}_1"]


def test_attempt_status_transitions_are_valid(plans):
    for plan in plans:
        for pid in [plan.payment_id] + (
            [plan.double_charge_payment_id] if plan.double_charge_payment_id else []
        ):
            for events in _attempts(plan, pid).values():
                assert events[0].op == "insert" and events[0].values["status"] == "started"
                statuses = [e.values["status"] for e in events]
                for a, b in zip(statuses, statuses[1:], strict=False):
                    assert b in ALLOWED.get(a, set()), (pid, statuses)


def test_intent_status_agrees_with_attempts(plans):
    for plan in plans:
        all_evs = _attempts(plan)
        final = {aid: evs[-1].values["status"] for aid, evs in all_evs.items()}
        rolled_back = any(
            "charged" in [e.values["status"] for e in evs] and evs[-1].values["status"] == "authorized"
            for evs in all_evs.values()
        )
        statuses = _intent_statuses(plan)
        if rolled_back:
            assert statuses[-1] == "requires_capture"
        elif "charged" in final.values():
            assert statuses[-1] == "succeeded"
            captured = [
                e.values["amount_captured"]
                for e in plan.events
                if e.table == "payment_intent"
                and e.key["payment_id"] == plan.payment_id
                and "amount_captured" in e.values
            ]
            assert captured == sorted(captured)
            assert captured[-1] == plan.events[0].values["amount"]
        else:
            assert "succeeded" not in statuses


def test_auto_retry_never_reuses_a_connector(plans):
    for plan in plans:
        seen = []
        for events in _attempts(plan).values():
            insert = events[0].values
            if insert["retry_type"] == "auto_retry":
                assert insert["connector"] not in seen
                assert insert["routing_approach"] == "default_fallback"
            seen.append(insert["connector"])


def test_abandoned_three_ds_stays_pending(plans):
    abandoned = [
        p for p in plans
        if list(_attempts(p).values())[-1][-1].values["status"] == "authentication_pending"
    ]
    assert abandoned
    assert all(_intent_statuses(p)[-1] == "requires_customer_action" for p in abandoned)


def test_same_rng_gives_same_plan(cfg, merchants, card_world):
    arrival = Arrival(0, 0, T0, merchants[0])
    a = simulate_order(cfg, card_world, arrival, np.random.default_rng([SEED, 0]))
    b = simulate_order(cfg, card_world, arrival, np.random.default_rng([SEED, 0]))
    assert a == b


def test_hanging_attempts_resolve_days_later(cfg, merchants, card_world):
    lc = cfg.lifecycle.model_copy(update={"hanging_rate": 1.0, "hanging_resolved_share": 1.0})
    hanging_cfg = cfg.model_copy(update={"lifecycle": lc})
    resolved = 0
    for plan in _make_plans(hanging_cfg, merchants, card_world, n=300):
        for events in _attempts(plan).values():
            statuses = [e.values["status"] for e in events]
            if "pending" in statuses:
                i = statuses.index("pending")
                assert statuses[i + 1] in {"charged", "failure", "authorization_failed"}
                assert events[i + 1].at - events[i].at >= timedelta(days=1)
                resolved += 1
    assert resolved > 100


def test_notes_do_not_change_the_plan(cfg, merchants, card_world):
    for i in range(200):
        arrival = Arrival(0, i, T0 + timedelta(seconds=i), merchants[i % len(merchants)])
        notes = []
        a = simulate_order(cfg, card_world, arrival, np.random.default_rng([SEED, i]))
        b = simulate_order(cfg, card_world, arrival, np.random.default_rng([SEED, i]), notes=notes)
        assert a == b
        assert notes and notes[0][0] == arrival.created_at


def test_zombie_auth_stays_authorized(cfg, merchants, card_world):
    lc = cfg.lifecycle.model_copy(update={
        "manual_capture_share": {}, "manual_capture_share_default": 1.0,
        "manual_outcomes": {"capture": 0.0, "void": 0.0, "capture_failed": 0.0, "zombie": 1.0},
    })
    zombie_cfg = cfg.model_copy(update={"lifecycle": lc})
    zombies = 0
    for plan in _make_plans(zombie_cfg, merchants, card_world, n=300):
        final = {aid: evs[-1].values["status"] for aid, evs in _attempts(plan).items()}
        if "authorized" in final.values():
            zombies += 1
            assert _intent_statuses(plan)[-1] == "requires_capture"
            assert not any("amount_captured" in e.values for e in plan.events)
    assert zombies > 100


def test_rates_are_in_the_expected_range(plans):
    draws = [d for p in plans for d in p.draws]
    assert sum(d.approved for d in draws) / len(draws) == pytest.approx(0.84, abs=0.04)
    retried = sum(len(_attempts(p)) > 1 for p in plans) / len(plans)
    assert 0.05 < retried < 0.25


def test_every_error_carries_all_five_error_columns(plans):
    failed = [e for p in plans for e in p.events if e.table == "payment_attempt"
              and e.values.get("status") in ("failure", "authorization_failed", "authentication_failed")]
    assert failed
    for e in failed:
        assert e.values["unified_code"].startswith("UE_")
        assert e.values["unified_message"]
        assert e.values["error_details"]["connector_details"]["code"] == e.values["error_code"]
