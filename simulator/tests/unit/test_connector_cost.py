from dataclasses import replace
from datetime import date
from decimal import Decimal
from itertools import product

import pytest

from tohaku_sim.world.cards import NETWORK_LABELS
from tohaku_sim.world.connector_cost import CONNECTOR_COST, IBIS_COST, CostRow, cost_for, fee_minor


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


# ---- v2 tariff matching (spec 2026-12-10 Lát A §3.3) ---------------------------------------

from tohaku_sim.world.connector_cost import TariffMatchError, match_cost  # noqa: E402

_BASE = CostRow(
    connector="kestrel", card_scheme="Visa", expected_fee_pct=Decimal("2.00"), expected_fixed_fee_minor=0,
    currency="VND", settlement_delay_days=1, effective_from=date(2026, 1, 1), effective_to=None,
)


def test_specific_row_beats_wildcard():
    wildcard = _BASE
    domestic = replace(_BASE, region_type="DOMESTIC", expected_fee_pct=Decimal("1.50"))
    rows = (wildcard, domestic)
    on = date(2026, 2, 1)
    assert match_cost("kestrel", "Visa", "VND", on, region_type="DOMESTIC", rows=rows) is domestic
    assert match_cost("kestrel", "Visa", "VND", on, region_type="INTERNATIONAL", rows=rows) is wildcard
    assert match_cost("kestrel", "Visa", "VND", on, rows=rows) is wildcard


def test_equally_specific_rows_are_an_error():
    rows = (replace(_BASE, region_type="DOMESTIC"), replace(_BASE, card_funding="credit"))
    with pytest.raises(TariffMatchError, match="equally specific"):
        match_cost("kestrel", "Visa", "VND", date(2026, 2, 1), region_type="DOMESTIC", card_funding="credit",
                   rows=rows)


def test_no_active_row_is_an_error():
    with pytest.raises(TariffMatchError):
        match_cost("kestrel", "Visa", "VND", date(2025, 12, 31), rows=(_BASE,))


def test_ibis_rows_are_blended_wildcards_with_a_chargeback_fee():
    for row in IBIS_COST:
        assert row.pricing_model == "BLENDED"
        assert row.region_type is None and row.card_funding is None
        assert row.day_cutoff_tz == "Asia/Ho_Chi_Minh"
        assert row.chargeback_fee_minor == (1200 if row.currency == "USD" else 300_000)


def test_ic_plus_plus_components_sum_to_the_total_when_present():
    for row in IBIS_COST:
        if row.pricing_model == "IC_PLUS_PLUS":
            assert row.interchange_pct + row.scheme_fee_pct + row.markup_pct == row.expected_fee_pct


_REGIONS = (None, "DOMESTIC", "INTERNATIONAL")
_FUNDINGS = ("CREDIT", "DEBIT")  # simulator card_type, upper-cased as in payment_method_data


@pytest.mark.parametrize("connector", ["kestrel", "heron"])
@pytest.mark.parametrize("on", [date(2025, 10, 1), date(2026, 2, 28), date(2026, 3, 1), date(2027, 12, 31)])
def test_every_generated_combination_matches_exactly_one_row(connector, on):
    for network, region, funding, currency in product(NETWORK_LABELS.values(), _REGIONS, _FUNDINGS, ("VND", "USD")):
        row = match_cost(connector, network, currency, on, region_type=region, card_funding=funding)
        assert row.connector == connector


def test_international_is_more_expensive_than_domestic_and_null_region_prices_as_domestic():
    for connector in ("kestrel", "heron"):
        kw = {"card_funding": "CREDIT"}
        dom = match_cost(connector, "Visa", "VND", date(2026, 6, 1), region_type="DOMESTIC", **kw)
        null = match_cost(connector, "Visa", "VND", date(2026, 6, 1), region_type=None, **kw)
        intl = match_cost(connector, "Visa", "VND", date(2026, 6, 1), region_type="INTERNATIONAL", **kw)
        assert dom == null
        assert intl.expected_fee_pct > dom.expected_fee_pct


def test_heron_markup_rises_by_ten_basis_points_from_2026_03_01():
    for network, region, currency in product(NETWORK_LABELS.values(), _REGIONS, ("VND", "USD")):
        kw = {"region_type": region}
        before = match_cost("heron", network, currency, date(2026, 2, 28), **kw)
        after = match_cost("heron", network, currency, date(2026, 3, 1), **kw)
        assert after.markup_pct - before.markup_pct == Decimal("0.10")
        assert after.expected_fee_pct - before.expected_fee_pct == Decimal("0.10")
        assert before.pricing_model == after.pricing_model == "BLENDED"


def test_kestrel_ic_plus_plus_components_sum_to_total():
    rows = [r for r in CONNECTOR_COST if r.connector == "kestrel"]
    assert rows
    for r in rows:
        assert r.pricing_model == "IC_PLUS_PLUS"
        assert r.interchange_pct + r.scheme_fee_pct + r.markup_pct == r.expected_fee_pct
        assert Decimal("1.35") <= r.interchange_pct <= Decimal("2.00")
        assert Decimal("0.10") <= r.markup_pct <= Decimal("0.60")


def test_contract_fields_per_connector():
    spec = {"ibis": ("Asia/Ho_Chi_Minh", 3, 12), "kestrel": ("Asia/Ho_Chi_Minh", 1, 10), "heron": ("UTC", 2, 15)}
    for r in CONNECTOR_COST:
        tz, delay, cb_usd = spec[r.connector]
        assert (r.day_cutoff_tz, r.settlement_delay_days, r.new_merchant_delay_days) == (tz, delay, 7)
        assert r.chargeback_fee_minor == (cb_usd * 100 if r.currency == "USD" else cb_usd * 25_000)
