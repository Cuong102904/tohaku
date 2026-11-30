from dataclasses import replace
from datetime import date
from decimal import Decimal

import pytest

from tohaku_sim.world.cards import NETWORK_LABELS
from tohaku_sim.world.connector_cost import IBIS_COST, CostRow, cost_for, fee_minor


def test_cost_for_switches_on_effective_from():
    before = cost_for("ibis", "Visa", "VND", date(2026, 3, 31))
    after = cost_for("ibis", "Visa", "VND", date(2026, 4, 1))
    assert before.effective_to == date(2026, 4, 1)
    assert after.effective_from == date(2026, 4, 1)
    assert after.effective_to is None
    assert before != after


def test_scd2_rows_do_not_overlap():
    grouped: dict[tuple[str, str, str], list[CostRow]] = {}
    for row in IBIS_COST:
        grouped.setdefault((row.connector, row.card_scheme, row.currency), []).append(row)

    assert len(grouped) == len(NETWORK_LABELS) * 2
    for key, rows in grouped.items():
        ordered = sorted(rows, key=lambda r: r.effective_from)
        assert len(ordered) == 2, key
        assert ordered[0].effective_from == date(2025, 10, 1)
        assert ordered[0].effective_to == ordered[1].effective_from
        assert ordered[1].effective_from == date(2026, 4, 1)
        assert ordered[1].effective_to is None
        assert all(r.settlement_delay_days == 3 for r in ordered)


def test_every_network_label_has_cost():
    for label in NETWORK_LABELS.values():
        for currency in ("VND", "USD"):
            row_v1 = cost_for("ibis", label, currency, date(2025, 10, 1))
            row_v2 = cost_for("ibis", label, currency, date(2026, 4, 1))
            assert isinstance(row_v1, CostRow)
            assert isinstance(row_v2, CostRow)
            assert Decimal("1.40") <= row_v1.expected_fee_pct <= Decimal("2.80")
            assert Decimal("1.40") <= row_v2.expected_fee_pct <= Decimal("2.80")


def test_cost_for_raises_key_error_for_unknown_or_out_of_range():
    with pytest.raises(KeyError):
        cost_for("kestrel", "Visa", "VND", date(2025, 10, 1))
    with pytest.raises(KeyError):
        cost_for("ibis", "Visa", "VND", date(2025, 9, 30))


def test_fee_minor_rounds_half_up():
    row = replace(IBIS_COST[0], expected_fee_pct=Decimal("2.5"), expected_fixed_fee_minor=0)
    assert fee_minor(1, row) == 0    # 0.025 -> 0
    assert fee_minor(20, row) == 1   # 0.5 -> 1
    assert fee_minor(60, row) == 2   # 1.5 -> 2 (half-up, not banker's round-half-to-even)


def test_fee_minor_adds_fixed_fee():
    row = replace(IBIS_COST[0], expected_fee_pct=Decimal("2.0"), expected_fixed_fee_minor=25)
    assert fee_minor(1000, row) == 45
    assert fee_minor(0, row) == 25


def test_fee_minor_rejects_negative_gross():
    with pytest.raises(ValueError, match="non-negative"):
        fee_minor(-1, IBIS_COST[0])
