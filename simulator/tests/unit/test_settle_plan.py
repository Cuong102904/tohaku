from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import numpy as np
import pytest

from tests.conftest import SEED
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.lifecycle import simulate_order
from tohaku_sim.clock import vn_datetime
from tohaku_sim.ledger.money_events import LedgerWriter
from tohaku_sim.settle.plan import (
    LedgerEvent,
    Planned,
    plan_settlement,
    read_ledger_events,
    vn_date,
)
from tohaku_sim.world.connector_cost import cost_for, fee_minor


def _capture(
    *,
    attempt_id: str = "pay_001_1",
    connector_transaction_id: str = "ibis_txn_001",
    merchant_id: str = "mrc_001",
    amount_minor: int = 100_000,
    currency: str = "VND",
    card_network: str = "Visa",
    captured_at_utc: datetime = datetime(2025, 10, 6, 10, 0),
    event_type: str = "settled",
    external_ref: str | None = None,
) -> LedgerEvent:
    """A ledger event; naive ``captured_at_utc`` is UTC. ``attempt_id`` is kept as the merchant tag."""
    return LedgerEvent(
        event_type=event_type,
        connector="ibis",
        external_ref=external_ref or connector_transaction_id,
        parent_ref=connector_transaction_id,
        merchant_id=f"{merchant_id}:{attempt_id}",
        card_network=card_network,
        amount_minor=amount_minor,
        currency=currency,
        event_at_utc=captured_at_utc.replace(tzinfo=UTC),
    )


def test_vn_date_converts_naive_and_aware_utc():
    assert vn_date(datetime(2025, 10, 6, 16, 59)) == date(2025, 10, 6)
    assert vn_date(datetime(2025, 10, 6, 17, 0)) == date(2025, 10, 7)
    assert vn_date(datetime(2025, 10, 6, 20, 30, tzinfo=UTC)) == date(2025, 10, 7)


def test_due_date_uses_vn_day():
    # 2025-10-06 20:30 UTC is 2025-10-07 03:30 VN (Tuesday) -> +3 business days = Friday 2025-10-10.
    cap = _capture(captured_at_utc=datetime(2025, 10, 6, 20, 30))
    [planned] = plan_settlement([cap])
    assert isinstance(planned, Planned)
    assert planned.event == cap
    assert planned.due_date == date(2025, 10, 10)
    assert planned.gross_minor == cap.amount_minor


def test_fee_uses_cost_on_vn_day():
    # 2026-03-31 17:30 UTC is 2026-04-01 00:30 VN -> must use new SCD2 rate effective 2026-04-01.
    after_cutover = _capture(
        attempt_id="pay_after_1",
        amount_minor=200_000,
        currency="VND",
        card_network="Visa",
        captured_at_utc=datetime(2026, 3, 31, 17, 30),
    )
    before_cutover = _capture(
        attempt_id="pay_before_1",
        amount_minor=200_000,
        currency="VND",
        card_network="Visa",
        captured_at_utc=datetime(2026, 3, 31, 16, 59),
    )

    p_after, p_before = plan_settlement([after_cutover, before_cutover])
    expected_new = fee_minor(200_000, cost_for("ibis", "Visa", "VND", date(2026, 4, 1)))
    expected_old = fee_minor(200_000, cost_for("ibis", "Visa", "VND", date(2026, 3, 31)))

    assert expected_new != expected_old
    assert p_after.fee_minor == expected_new
    assert p_before.fee_minor == expected_old


def test_no_attempt_update_after_charged(cfg, merchants, card_world):
    t0 = vn_datetime(date(2025, 10, 14), 20)
    charged_attempts = 0
    for i in range(1000):
        arrival = Arrival(0, i, t0 + timedelta(seconds=i), merchants[i % len(merchants)])
        plan = simulate_order(cfg, card_world, arrival, np.random.default_rng([SEED, i]))
        by_attempt: dict[str, list] = {}
        for event in plan.events:
            if event.table == "payment_attempt":
                by_attempt.setdefault(event.key["attempt_id"], []).append(event)
        for attempt_id, events in by_attempt.items():
            # Settlement only plans for ibis; heron intentionally exercises post-charge rollback
            # (tested in test_post_capture.py).
            if events[0].values["connector"] != "ibis":
                continue
            statuses = [e.values["status"] for e in events]
            if "charged" in statuses:
                charged_attempts += 1
                charged_idx = statuses.index("charged")
                assert charged_idx == len(events) - 1, (
                    f"{attempt_id} had events after charged: {statuses}"
                )
                assert events[charged_idx].values["modified_at"] == events[charged_idx].at
    assert charged_attempts > 100


def test_plan_settlement_deterministic_and_preserves_order():
    captures = [
        _capture(attempt_id="a1", amount_minor=150_000, currency="VND", card_network="Napas"),
        _capture(
            attempt_id="a2",
            amount_minor=2500,
            currency="USD",
            card_network="JCB",
            captured_at_utc=datetime(2026, 2, 13, 10, 0),
        ),
    ]
    first = plan_settlement(captures)
    second = plan_settlement(captures)
    assert first == second
    assert [p.event.merchant_id.split(":")[1] for p in first] == ["a1", "a2"]
    assert first[1].due_date == date(2026, 2, 25)  # skips Tet break
    assert plan_settlement([]) == []


def test_fees_and_due_dates_per_event_type():
    """Refund fee 0 (decisions/012), chargeback fee from the tariff, dispute money on T+1."""
    at = datetime(2026, 3, 2, 3, 0)  # Monday 10:00 VN
    events = [
        _capture(captured_at_utc=at),
        _capture(captured_at_utc=at, event_type="refund", external_ref="r1", amount_minor=-40_000),
        _capture(captured_at_utc=at, event_type="chargeback", external_ref="d1", amount_minor=-100_000),
        _capture(captured_at_utc=at, event_type="chargeback_fee", external_ref="d1", amount_minor=0),
        _capture(captured_at_utc=at, event_type="chargeback_reversal", external_ref="d1", amount_minor=100_000),
    ]
    settled, refund, chargeback, cb_fee, reversal = plan_settlement(events)
    cost = cost_for("ibis", "Visa", "VND", date(2026, 3, 2))
    assert settled.fee_minor == fee_minor(100_000, cost) and settled.due_date == date(2026, 3, 5)
    assert (refund.gross_minor, refund.fee_minor, refund.due_date) == (40_000, 0, date(2026, 3, 5))
    assert (chargeback.gross_minor, chargeback.fee_minor, chargeback.due_date) == (100_000, 0, date(2026, 3, 3))
    assert (cb_fee.gross_minor, cb_fee.fee_minor) == (0, cost.chargeback_fee_minor)
    assert (reversal.gross_minor, reversal.fee_minor, reversal.due_date) == (100_000, 0, date(2026, 3, 3))


def test_read_ledger_events_keeps_one_connector_and_money_events_only(tmp_path):
    from tests.unit.test_money_events import T0, _attempt, _dispute, _set

    writer = LedgerWriter(tmp_path, ())
    for ev in (
        _attempt("a1"),
        _set("a1", T0, "charged", connector_transaction_id="txn_1"),
        _attempt("a2", connector="heron", pid="pay_2"),
        _set("a2", T0, "charged", connector_transaction_id="txn_2"),
        _dispute(T0 + timedelta(hours=1), "pre_dispute"),
    ):
        writer.on_event(ev)
    writer.on_day_done(T0.date())
    events = read_ledger_events(tmp_path, "ibis")
    assert [(e.event_type, e.external_ref) for e in events] == [("settled", "txn_1")]


def test_assert_no_test_merchant_ibis(cfg):
    from tohaku_sim.settle.plan import assert_no_test_merchant_ibis

    assert_no_test_merchant_ibis(cfg)
    bad_test = cfg.test_merchants[0].model_copy(
        update={"connectors": {**cfg.test_merchants[0].connectors, "ibis": 0.1}}
    )
    bad_cfg = cfg.model_copy(update={"test_merchants": [bad_test]})
    with pytest.raises(ValueError, match="ibis"):
        assert_no_test_merchant_ibis(bad_cfg)


def test_heron_fee_uses_the_international_row_for_a_foreign_card():
    # Heron prices by region (spec 2026-12-10 §4): base 1.70 domestic / 2.40 international + markup.
    from dataclasses import replace

    from tohaku_sim.world.connector_cost import match_cost

    day = datetime(2026, 4, 2, 3, 0)
    base = replace(_capture(captured_at_utc=day), connector="heron")
    dom, intl, unknown = plan_settlement(
        [replace(base, issuer_country="VN"), replace(base, issuer_country="US"), base]
    )
    on = date(2026, 4, 2)
    wildcard = match_cost("heron", "Visa", "VND", on)
    international = match_cost("heron", "Visa", "VND", on, region_type="INTERNATIONAL")
    assert international.expected_fee_pct - wildcard.expected_fee_pct == Decimal("0.70")
    assert dom.fee_minor == unknown.fee_minor == fee_minor(100_000, wildcard)
    assert intl.fee_minor == fee_minor(100_000, international)
