from __future__ import annotations

from dataclasses import replace
from datetime import date, timedelta

import numpy as np

from tests.conftest import SEED
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.lifecycle import OrderPlan, simulate_order
from tohaku_sim.behavior.paths import classify
from tohaku_sim.behavior.post_capture import BlocklistSchedule
from tohaku_sim.clock import vn_datetime
from tohaku_sim.engine import run_backfill
from tohaku_sim.ledger.events import Event
from tohaku_sim.world.customers import CustomerBook
from tohaku_sim.world.merchants import build_merchants

T0 = vn_datetime(date(2025, 10, 14), 12)


class _ListSink:
    def __init__(self) -> None:
        self.events: list[Event] = []

    def write(self, event: Event) -> None:
        self.events.append(event)

    def flush(self) -> None:
        pass


def test_manual_multiple_captures(cfg, merchants, card_world):
    lc = cfg.lifecycle.model_copy(
        update={
            "manual_capture_share": {},
            "manual_capture_share_default": 1.0,
            "manual_multiple_of_manual_share": 1.0,
            "manual_outcomes": {"capture": 1.0, "void": 0.0, "capture_failed": 0.0, "zombie": 0.0},
            "three_ds_drop_rate": 0.0,
        }
    )
    anom = cfg.anomalies.model_copy(
        update={
            "integrity_failure_rate": 0.0,
            "double_charge_rate": 0.0,
            "heron_rollback_rate": 0.0,
        }
    )
    multi_cfg = cfg.model_copy(
        update={
            "lifecycle": lc,
            "anomalies": anom,
            "refunds": cfg.refunds.model_copy(update={"base_rate": 0.0}),
            "disputes": cfg.disputes.model_copy(update={"rate": 0.0}),
        }
    )

    seen_multi = 0
    for i in range(150):
        arrival = Arrival(0, i, T0 + timedelta(seconds=i), merchants[i % len(merchants)])
        plan = simulate_order(multi_cfg, card_world, arrival, np.random.default_rng([SEED, i]))
        attempts = [e for e in plan.events if e.table == "payment_attempt"]
        if not attempts or attempts[-1].values.get("status") != "charged":
            continue
        seen_multi += 1
        assert attempts[0].values["capture_method"] == "manual_multiple"
        statuses = [e.values["status"] for e in attempts]
        assert "partial_charged" not in statuses
        assert "partial_charged_and_chargeable" not in statuses

        cap_inserts = [e for e in plan.events if e.table == "captures" and e.op == "insert"]
        cap_updates = [e for e in plan.events if e.table == "captures" and e.op == "update"]
        assert 2 <= len(cap_inserts) <= 3
        assert [e.values["capture_sequence"] for e in cap_inserts] == list(
            range(1, len(cap_inserts) + 1)
        )
        assert [e.values["status"] for e in cap_updates] == ["charged"] * len(cap_inserts)
        order_amount = plan.events[0].values["amount"]
        assert sum(e.values["amount"] for e in cap_inserts) == order_amount

        intent_updates = [e for e in plan.events if e.table == "payment_intent" and e.op == "update"]
        assert any(u.values.get("status") == "partially_captured" for u in intent_updates)
        assert intent_updates[-1].values["status"] == "succeeded"
        assert intent_updates[-1].values["amount_captured"] == order_amount
        assert classify(plan) in ("manual_capture", "auto_retry_rescued", "manual_retry_rescued")

    assert seen_multi >= 40


def test_refund_lifecycle_and_partial_cap(cfg, merchants, card_world):
    anom = cfg.anomalies.model_copy(
        update={"integrity_failure_rate": 0.0, "double_charge_rate": 0.0, "heron_rollback_rate": 0.0}
    )
    ref_cfg = cfg.model_copy(
        update={
            "anomalies": anom,
            "refunds": cfg.refunds.model_copy(
                update={
                    "base_rate": 1.0,
                    "mcc_multipliers": {},
                    "full_refund_share": 0.5,
                    "second_refund_share": 0.25,
                    "failure_rate": 0.15,
                }
            ),
            "disputes": cfg.disputes.model_copy(update={"rate": 0.0}),
        }
    )

    refund_counts = []
    outcomes: set[str] = set()
    partial_with_second = 0
    for i in range(400):
        arrival = Arrival(0, i, T0 + timedelta(seconds=i), merchants[i % len(merchants)])
        plan = simulate_order(ref_cfg, card_world, arrival, np.random.default_rng([SEED + 1, i]))
        assert all(e.values["modified_at"] == e.at for e in plan.events)
        ref_ins = [e for e in plan.events if e.table == "refund" and e.op == "insert"]
        ref_upd = [e for e in plan.events if e.table == "refund" and e.op == "update"]
        if not ref_ins:
            continue
        refund_counts.append(len(ref_ins))
        if len(ref_ins) == 2:
            partial_with_second += 1
        captured = plan.events[0].values["amount"]
        assert sum(e.values["refund_amount"] for e in ref_ins) <= captured
        for u in ref_upd:
            st = u.values["refund_status"]
            outcomes.add(st)
            if st == "failure":
                assert u.values.get("refund_error_code")

    assert refund_counts
    assert partial_with_second > 0
    assert outcomes == {"success", "failure"}


def test_dispute_lifecycle_and_pre_dispute_escalation(cfg, merchants, card_world):
    anom = cfg.anomalies.model_copy(
        update={"integrity_failure_rate": 0.0, "double_charge_rate": 0.0, "heron_rollback_rate": 0.0}
    )
    dsp_cfg = cfg.model_copy(
        update={
            "anomalies": anom,
            "refunds": cfg.refunds.model_copy(update={"base_rate": 0.0}),
            "disputes": cfg.disputes.model_copy(
                update={
                    "rate": 1.0,
                    "pre_dispute_share": 0.5,
                    "pre_dispute_escalate_share": 0.65,
                }
            ),
        }
    )

    statuses_seen: set[str] = set()
    saw_escalated_pre = False
    for i in range(300):
        arrival = Arrival(0, i, T0 + timedelta(seconds=i), merchants[i % len(merchants)])
        plan = simulate_order(dsp_cfg, card_world, arrival, np.random.default_rng([SEED + 2, i]))
        assert all(e.values["modified_at"] == e.at for e in plan.events)
        d_events = [e for e in plan.events if e.table == "dispute"]
        if not d_events:
            continue
        assert d_events[0].op == "insert"
        dispute_id = d_events[0].key["dispute_id"]
        assert all(e.key["dispute_id"] == dispute_id for e in d_events)
        statuses = [e.values.get("dispute_status") for e in d_events if "dispute_status" in e.values]
        statuses_seen.update(statuses)
        if d_events[0].values["dispute_stage"] == "pre_dispute":
            if any(e.op == "update" and e.values.get("dispute_stage") == "dispute" for e in d_events):
                saw_escalated_pre = True

    assert saw_escalated_pre
    assert {
        "dispute_opened",
        "dispute_cancelled",
        "dispute_accepted",
        "dispute_challenged",
        "dispute_won",
        "dispute_lost",
        "dispute_expired",
    }.issubset(statuses_seen)


def test_blocklist_feedback_race_condition_free(cfg, monkeypatch):
    """Two fraud disputes scheduling the same key before activation emit at most 1 blocklist insert,
    and blocked_keys only contains the key after its scheduled activation timestamp."""
    merchants = build_merchants(cfg, SEED)
    m = merchants[0]
    start = date(2025, 10, 1)
    end = date(2025, 10, 5)
    h0 = vn_datetime(start, 10)
    h1 = vn_datetime(start, 11)
    day2 = vn_datetime(date(2025, 10, 2), 12)
    day4 = vn_datetime(date(2025, 10, 4), 12)
    blk_at_1 = h0 + timedelta(days=2)  # Oct 3 10:00
    blk_at_2 = h1 + timedelta(days=2)  # Oct 3 11:00
    fp = "fp_race_test_card_001"

    observed_blocked_states: list[tuple] = []
    call_counter = 0

    def fake_sample_hour(cfg_arg, merchants_arg, factors_arg, seed_arg, hour_start):
        nonlocal call_counter
        if hour_start in (h0, h1, day2, day4):
            call_counter += 1
            return [Arrival(0, call_counter, hour_start + timedelta(minutes=5), m)], 1.0
        return [], 0.0

    def fake_simulate_order(
        cfg_arg, card_world_arg, arrival, rng, *, customer_book=None, blocked_keys=None, **_kwargs
    ):
        observed_blocked_states.append(
            (arrival.created_at, (m.merchant_id, fp, m.profile_id) in (blocked_keys or set()))
        )
        pid = f"pay_race_{int(arrival.created_at.timestamp())}"
        if arrival.created_at.date() == date(2025, 10, 1):
            at_sched = blk_at_1 if arrival.created_at.hour == 10 else blk_at_2
            return OrderPlan(
                payment_id=pid,
                events=[
                    Event(
                        arrival.created_at,
                        "insert",
                        "payment_intent",
                        {"payment_id": pid, "merchant_id": m.merchant_id},
                        {"status": "succeeded", "modified_at": arrival.created_at},
                    ),
                    Event(
                        arrival.created_at,
                        "insert",
                        "payment_attempt",
                        {"attempt_id": f"{pid}_1", "merchant_id": m.merchant_id},
                        {
                            "status": "charged",
                            "capture_method": "automatic",
                            "authentication_type": "no_three_ds",
                            "modified_at": arrival.created_at,
                        },
                    ),
                ],
                blocklist_schedules=[
                    BlocklistSchedule(
                        at=at_sched,
                        merchant_id=m.merchant_id,
                        fingerprint_id=fp,
                        profile_id=m.profile_id,
                    )
                ],
            )
        return OrderPlan(
            payment_id=pid,
            events=[
                Event(
                    arrival.created_at,
                    "insert",
                    "payment_intent",
                    {"payment_id": pid, "merchant_id": m.merchant_id},
                    {"status": "failed", "modified_at": arrival.created_at},
                ),
                Event(
                    arrival.created_at,
                    "insert",
                    "payment_attempt",
                    {"attempt_id": f"{pid}_1", "merchant_id": m.merchant_id},
                    {"status": "router_declined", "capture_method": "automatic", "modified_at": arrival.created_at},
                ),
            ],
        )

    monkeypatch.setattr("tohaku_sim.engine.sample_hour", fake_sample_hour)
    monkeypatch.setattr("tohaku_sim.engine.sample_test_hour", lambda *a, **kw: [])
    monkeypatch.setattr("tohaku_sim.engine.sample_sandbox_hour", lambda *a, **kw: [])
    monkeypatch.setattr("tohaku_sim.engine.simulate_order", fake_simulate_order)

    sink = _ListSink()
    test_cfg = cfg.model_copy(
        update={
            "window_start": start,
            "window_end_exclusive": end,
            "initial_blocklist_count": 0,
        }
    )
    stats = run_backfill(test_cfg, SEED, start, end, sink)
    blk_inserts = [e for e in sink.events if e.table == "blocklist" and e.op == "insert"]
    assert len(blk_inserts) == 1
    assert blk_inserts[0].at == blk_at_1
    assert blk_inserts[0].values["created_at"] == blk_at_1
    assert stats.blocklist_added == 1
    # Before Oct 3 activation (Oct 2), card is NOT blocked; after Oct 3 (Oct 4), card IS blocked.
    state_by_day = {ts.date(): blocked for ts, blocked in observed_blocked_states}
    assert state_by_day[date(2025, 10, 2)] is False
    assert state_by_day[date(2025, 10, 4)] is True


def test_double_charge_anomaly_and_outcomes(cfg, merchants, card_world):
    anom = cfg.anomalies.model_copy(
        update={
            "integrity_failure_rate": 0.0,
            "double_charge_rate": 1.0,
            "heron_rollback_rate": 0.0,
        }
    )
    dc_cfg = cfg.model_copy(
        update={
            "anomalies": anom,
            "refunds": cfg.refunds.model_copy(update={"base_rate": 0.0}),
            "disputes": cfg.disputes.model_copy(update={"rate": 0.0}),
        }
    )
    book = CustomerBook()
    seen_dc = 0
    n_ref = 0
    n_dsp = 0
    n_undetected = 0
    for i in range(400):
        arrival = Arrival(0, i, T0 + timedelta(seconds=i), merchants[i % len(merchants)])
        plan = simulate_order(
            dc_cfg, card_world, arrival, np.random.default_rng([SEED + 3, i]), customer_book=book
        )
        if plan.double_charge_payment_id is None:
            continue
        seen_dc += 1
        dc_pid = plan.double_charge_payment_id
        intents = [e for e in plan.events if e.table == "payment_intent" and e.op == "insert"]
        assert len(intents) == 2
        assert {e.key["payment_id"] for e in intents} == {plan.payment_id, dc_pid}
        p1, p2 = intents[0], intents[1]
        gap = (p2.at - p1.at).total_seconds()
        assert gap >= dc_cfg.anomalies.double_charge_gap_s[0]
        assert p2.values["amount"] == p1.values["amount"]
        primary_attempts = [
            e
            for e in plan.events
            if e.table == "payment_attempt"
            and e.op == "insert"
            and e.key["attempt_id"].startswith(f"{plan.payment_id}_")
        ]
        if len(primary_attempts) == 1:
            assert p2.values["fingerprint_id"] == p1.values["fingerprint_id"]
        assert p2.values["customer_id"] == p1.values["customer_id"]
        assert not plan.blocklist_schedules  # double-charge duplicate dispute never blocks card

        dc_refs = [
            e for e in plan.events if e.table == "refund" and e.values.get("payment_id") == dc_pid
        ]
        dc_dsps = [
            e for e in plan.events if e.table == "dispute" and e.values.get("payment_id") == dc_pid
        ]
        assert not (dc_refs and dc_dsps)
        if dc_refs:
            n_ref += 1
        elif dc_dsps:
            n_dsp += 1
        else:
            n_undetected += 1

    assert seen_dc > 200
    assert n_ref > 0 and n_dsp > 0 and n_undetected > 0


def test_heron_status_rollback(cfg, merchants, card_world):
    heron_merchant = replace(
        merchants[0],
        connectors={"heron": 1.0},
        mca_ids={"heron": "mca_test_heron_only"},
    )
    lc = cfg.lifecycle.model_copy(
        update={
            "manual_capture_share": {},
            "manual_capture_share_default": 0.0,
            "three_ds_drop_rate": 0.0,
            "hanging_rate": 0.0,
            "manual_retry_share": 0.0,
            "auto_retry_share": 0.0,
        }
    )
    anom = cfg.anomalies.model_copy(
        update={
            "integrity_failure_rate": 0.0,
            "double_charge_rate": 1.0,
            "heron_rollback_rate": 1.0,
        }
    )
    rb_cfg = cfg.model_copy(
        update={
            "lifecycle": lc,
            "anomalies": anom,
            "refunds": cfg.refunds.model_copy(update={"base_rate": 1.0, "mcc_multipliers": {}}),
            "disputes": cfg.disputes.model_copy(update={"rate": 1.0}),
        }
    )

    rollbacks = 0
    for i in range(60):
        arrival = Arrival(0, i, T0 + timedelta(seconds=i), heron_merchant)
        plan = simulate_order(rb_cfg, card_world, arrival, np.random.default_rng([SEED + 4, i]))
        attempts = [e for e in plan.events if e.table == "payment_attempt"]
        statuses = [e.values["status"] for e in attempts]
        if "charged" not in statuses:
            continue
        rollbacks += 1
        assert statuses[-2:] == ["charged", "authorized"]
        intent_ups = [e for e in plan.events if e.table == "payment_intent" and e.op == "update"]
        assert intent_ups[-1].values["status"] == "requires_capture"
        assert "amount_captured" not in intent_ups[-1].values
        assert any(u.values.get("amount_captured") == plan.events[0].values["amount"] for u in intent_ups)
        assert all(e.values["modified_at"] == e.at for e in plan.events)
        assert classify(plan) == "status_rollback"
        assert not any(e.table in ("refund", "dispute") for e in plan.events)
        assert plan.double_charge_payment_id is None

    assert rollbacks >= 20


def test_integrity_failure_and_seed_determinism(cfg, merchants, card_world):
    anom = cfg.anomalies.model_copy(update={"integrity_failure_rate": 1.0})
    if_cfg = cfg.model_copy(update={"anomalies": anom})
    seen_if = 0
    for i in range(60):
        arrival = Arrival(0, i, T0 + timedelta(seconds=i), merchants[i % len(merchants)])
        plan = simulate_order(if_cfg, card_world, arrival, np.random.default_rng([SEED + 5, i]))
        attempts = [e for e in plan.events if e.table == "payment_attempt"]
        if attempts and attempts[-1].values["status"] == "integrity_failure":
            seen_if += 1
            intent_ups = [e for e in plan.events if e.table == "payment_intent" and e.op == "update"]
            assert intent_ups[-1].values["status"] == "failed"
            assert classify(plan) == "integrity_failure"
            assert not any(e.table in ("refund", "dispute", "captures") for e in plan.events)
    assert seen_if >= 20

    s1 = _ListSink()
    s2 = _ListSink()
    run_backfill(cfg, SEED, date(2025, 10, 14), date(2025, 10, 15), s1)
    run_backfill(cfg, SEED, date(2025, 10, 14), date(2025, 10, 15), s2)
    assert s1.events == s2.events
