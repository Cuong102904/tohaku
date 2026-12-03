from datetime import date, timedelta

import numpy as np

from tests.conftest import SEED
from tohaku_sim.behavior.arrivals import Arrival, sample_sandbox_hour, sample_test_hour
from tohaku_sim.behavior.lifecycle import simulate_order
from tohaku_sim.behavior.seasonality import normalized_hour_factors
from tohaku_sim.clock import vn_datetime
from tohaku_sim.world.cards import new_card
from tohaku_sim.world.customers import CustomerBook
from tohaku_sim.world.merchants import build_sandbox_accounts, build_test_merchants

T0 = vn_datetime(date(2025, 10, 14), 20)


def test_customer_book_guest_new_and_returning(cfg, merchants, card_world):
    book = CustomerBook()
    plans = []
    for i in range(250):
        arrival = Arrival(0, i, T0 + timedelta(seconds=i), merchants[0])
        plan = simulate_order(
            cfg,
            card_world,
            arrival,
            np.random.default_rng([SEED, 100 + i]),
            customer_book=book,
        )
        plans.append(plan)

    intents = [next(e for e in p.events if e.table == "payment_intent" and e.op == "insert") for p in plans]
    guests = [e for e in intents if e.values.get("customer_id") is None]
    registered = [e for e in intents if e.values.get("customer_id") is not None]
    assert 20 < len(guests) < 90
    assert all(e.values.get("billing_address_id") is not None for e in intents)

    addr_events = [e for p in plans for e in p.events if e.table == "address"]
    cust_events = [e for p in plans for e in p.events if e.table == "customers"]
    assert len(cust_events) < len(registered)  # returning customers reuse existing customer_id
    assert len(addr_events) == len(guests) + len(cust_events)
    assert all(e.values["modified_at"] == e.at for e in addr_events + cust_events)


def test_blocked_card_triggers_router_declined_without_retry(cfg, merchants, card_world):
    rng = np.random.default_rng([SEED, 7])
    blocked_card = new_card(card_world, cfg.cards, rng, "VND")
    m = merchants[0]
    blocked_keys = {(m.merchant_id, blocked_card.fingerprint_id, m.profile_id)}
    book = CustomerBook()
    arrival = Arrival(0, 0, T0, m)
    plan = simulate_order(
        cfg,
        card_world,
        arrival,
        rng,
        customer_book=book,
        blocked_keys=blocked_keys,
        blocked_pool=[blocked_card],
        blocked_attempt_rate=1.0,
    )
    attempts = [e for e in plan.events if e.table == "payment_attempt"]
    intents = [e for e in plan.events if e.table == "payment_intent"]
    assert [e.values["status"] for e in attempts] == ["started", "router_declined"]
    assert intents[-1].values["status"] == "failed"
    assert plan.draws == []


def test_test_merchant_and_sandbox_arrivals_flagged(cfg, merchants, card_world):
    hour_factors = normalized_hour_factors(cfg.seasonality.hour_factors)
    test_merchants = build_test_merchants(cfg, SEED)
    sandboxes = build_sandbox_accounts(cfg, merchants)
    t_arrivals = []
    s_arrivals = []
    for h in range(24):
        ts = vn_datetime(date(2025, 10, 14), h)
        t_arrivals.extend(sample_test_hour(cfg, test_merchants, hour_factors, SEED, ts))
        s_arrivals.extend(sample_sandbox_hour(cfg, sandboxes, hour_factors, SEED, ts))
    assert len(t_arrivals) > 10
    assert len(s_arrivals) > 20
    assert all(a.merchant.is_test for a in t_arrivals)
    assert all(a.sandbox_mca_id is not None and a.sandbox_connector is not None for a in s_arrivals)

    plan = simulate_order(cfg, card_world, s_arrivals[0], np.random.default_rng([SEED, 999]))
    attempt_ins = next(e for e in plan.events if e.table == "payment_attempt" and e.op == "insert")
    assert attempt_ins.values["merchant_connector_id"] == s_arrivals[0].sandbox_mca_id
    assert attempt_ins.values["connector"] == s_arrivals[0].sandbox_connector
