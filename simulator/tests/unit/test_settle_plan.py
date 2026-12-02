from datetime import date, datetime, timedelta, timezone

import numpy as np
import pytest

from tests.conftest import SEED
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.lifecycle import simulate_order
from tohaku_sim.clock import vn_datetime
from tohaku_sim.settle.plan import Capture, Planned, plan_settlement, read_ibis_captures, vn_date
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
) -> Capture:
    return Capture(
        attempt_id=attempt_id,
        connector_transaction_id=connector_transaction_id,
        merchant_id=merchant_id,
        amount_minor=amount_minor,
        currency=currency,
        card_network=card_network,
        captured_at_utc=captured_at_utc,
    )


def test_vn_date_converts_naive_and_aware_utc():
    assert vn_date(datetime(2025, 10, 6, 16, 59)) == date(2025, 10, 6)
    assert vn_date(datetime(2025, 10, 6, 17, 0)) == date(2025, 10, 7)
    assert vn_date(datetime(2025, 10, 6, 20, 30, tzinfo=timezone.utc)) == date(2025, 10, 7)


def test_due_date_uses_vn_day():
    # 2025-10-06 20:30 UTC is 2025-10-07 03:30 VN (Tuesday) -> +3 business days = Friday 2025-10-10.
    cap = _capture(captured_at_utc=datetime(2025, 10, 6, 20, 30))
    [planned] = plan_settlement([cap])
    assert isinstance(planned, Planned)
    assert planned.capture == cap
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
    assert [p.capture.attempt_id for p in first] == ["a1", "a2"]
    assert first[1].due_date == date(2026, 2, 25)  # skips Tet break
    assert plan_settlement([]) == []


def test_read_ibis_captures_executes_expected_query():
    captured: list[tuple[str, tuple]] = []

    class FakeResult:
        def fetchall(self):
            return [
                (
                    "pay_1_1",
                    "ibis_txn_1",
                    "mrc_1",
                    50_000,
                    "VND",
                    "Visa",
                    datetime(2025, 10, 14, 13, 0),
                ),
            ]

    class FakeConn:
        def execute(self, query, params=None):
            captured.append((query, params))
            return FakeResult()

    rows = read_ibis_captures(FakeConn())
    assert len(captured) == 1
    sql_text = captured[0][0]
    assert "p.connector = 'ibis'" in sql_text
    assert "p.status = 'charged'" in sql_text
    assert "LEFT JOIN merchant_connector_account mca" in sql_text
    assert "COALESCE(mca.test_mode, false) = false" in sql_text
    assert "ORDER BY p.modified_at, p.attempt_id" in sql_text
    assert rows == [
        Capture(
            attempt_id="pay_1_1",
            connector_transaction_id="ibis_txn_1",
            merchant_id="mrc_1",
            amount_minor=50_000,
            currency="VND",
            card_network="Visa",
            captured_at_utc=datetime(2025, 10, 14, 13, 0),
        )
    ]


def test_assert_no_test_merchant_ibis(cfg):
    from tohaku_sim.settle.plan import assert_no_test_merchant_ibis

    assert_no_test_merchant_ibis(cfg)
    bad_test = cfg.test_merchants[0].model_copy(
        update={"connectors": {**cfg.test_merchants[0].connectors, "ibis": 0.1}}
    )
    bad_cfg = cfg.model_copy(update={"test_merchants": [bad_test]})
    with pytest.raises(ValueError, match="ibis"):
        assert_no_test_merchant_ibis(bad_cfg)
