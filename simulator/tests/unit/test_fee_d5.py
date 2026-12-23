"""D5 (large merchant loses margin after 2026-01-01): sign of per-scheme margin, derived from the generators."""
from datetime import date
from decimal import Decimal

import pytest

from tohaku_sim.config import DEFAULT_CONFIG_PATH, load_config
from tohaku_sim.world.cards import NETWORK_LABELS
from tohaku_sim.world.connector_cost import cost_for, match_cost
from tohaku_sim.world.merchant_ref import build_merchant_pricing

D5 = "merchant_1720000002"
GROSS_VND = 1_000_000


def _margin(rows, scheme, region, on):
    """Margin in VND minor units for one 1,000,000 VND Ibis capture (revenue MDR - Ibis cost)."""
    (p,) = [
        r for r in rows
        if r.merchant_id == D5 and r.card_scheme == scheme and r.region_type == region
        and r.currency == "VND" and r.effective_from <= on and (r.effective_to is None or on < r.effective_to)
    ]
    cost = cost_for("ibis", scheme, "VND", on)
    revenue = Decimal(GROSS_VND) * p.blended_pct / 100 + p.fixed_fee_minor
    cost_fee = Decimal(GROSS_VND) * cost.expected_fee_pct / 100 + cost.expected_fixed_fee_minor
    return revenue - cost_fee


@pytest.fixture(scope="module")
def cfg():
    return load_config(DEFAULT_CONFIG_PATH)


@pytest.fixture(scope="module")
def rows(cfg):
    return build_merchant_pricing(cfg)


def _pricing_row(rows, scheme: str, region: str, on: date):
    (p,) = [
        r
        for r in rows
        if r.merchant_id == D5
        and r.card_scheme == scheme
        and r.region_type == region
        and r.currency == "VND"
        and r.effective_from <= on
        and (r.effective_to is None or on < r.effective_to)
    ]
    return p


def _card_mix_margin(cfg, rows, connector: str, on: date) -> tuple[Decimal, Decimal, Decimal]:
    """Return (domestic_margin, international_margin, total_margin) at 1,000,000 VND for D5."""
    intl_share = Decimal(str(cfg.cards.international_share["VND"]))
    dom_share = Decimal("1") - intl_share
    credit_dom = Decimal(str(cfg.cards.credit_share_domestic))
    credit_intl = Decimal(str(cfg.cards.credit_share_international))

    def margin_for(scheme: str, region: str, funding: str) -> Decimal:
        p = _pricing_row(rows, scheme, region, on)
        cost = match_cost(connector, scheme, "VND", on, region_type=region, card_funding=funding)
        revenue = Decimal(GROSS_VND) * p.blended_pct / Decimal(100) + Decimal(p.fixed_fee_minor)
        cost_fee = (
            Decimal(GROSS_VND) * cost.expected_fee_pct / Decimal(100)
            + Decimal(cost.expected_fixed_fee_minor)
        )
        return revenue - cost_fee

    dom_margin = Decimal("0")
    for net_key, w in cfg.cards.domestic_networks.items():
        scheme = NETWORK_LABELS[net_key]
        if net_key == "napas":
            # Napas cards are always debit (world/cards.py).
            m = margin_for(scheme, "DOMESTIC", "debit")
        else:
            m = credit_dom * margin_for(scheme, "DOMESTIC", "credit") + (
                Decimal("1") - credit_dom
            ) * margin_for(scheme, "DOMESTIC", "debit")
        dom_margin += Decimal(str(w)) * m

    intl_margin = Decimal("0")
    for net_key, w in cfg.cards.international_networks.items():
        scheme = NETWORK_LABELS[net_key]
        m = credit_intl * margin_for(scheme, "INTERNATIONAL", "credit") + (
            Decimal("1") - credit_intl
        ) * margin_for(scheme, "INTERNATIONAL", "debit")
        intl_margin += Decimal(str(w)) * m

    total = dom_share * dom_margin + intl_share * intl_margin
    return dom_margin, intl_margin, total


def _combined_margin(cfg, rows, on: date) -> Decimal:
    (d5_cfg,) = [m for m in cfg.merchants if m.merchant_id == D5]
    return sum(
        Decimal(str(weight)) * _card_mix_margin(cfg, rows, connector, on)[2]
        for connector, weight in d5_cfg.connectors.items()
    )


@pytest.mark.parametrize("scheme", ["Visa", "Mastercard"])
def test_domestic_visa_mastercard_flip_to_loss_on_2026_01_01(rows, scheme):
    assert _margin(rows, scheme, "DOMESTIC", date(2025, 12, 31)) > 0
    assert _margin(rows, scheme, "DOMESTIC", date(2026, 1, 1)) < 0


def test_domestic_jcb_loses_before_and_after(rows):
    # Large-segment MDR (2.25%) is already below Ibis JCB cost (2.45%) before the D5 cut.
    assert _margin(rows, "JCB", "DOMESTIC", date(2025, 12, 31)) < 0
    assert _margin(rows, "JCB", "DOMESTIC", date(2026, 1, 1)) < 0


def test_napas_domestic_stays_positive(rows):
    assert _margin(rows, "Napas", "DOMESTIC", date(2026, 1, 1)) > 0


@pytest.mark.parametrize("scheme", ["Visa", "Mastercard", "JCB"])
def test_international_stays_non_negative_while_ibis_cost_ignores_region(rows, scheme):
    # JCB international after 2026-04-01 breaks even (2.60% vs 2.60%, same fixed fee).
    assert _margin(rows, scheme, "INTERNATIONAL", date(2026, 1, 1)) > 0
    assert _margin(rows, scheme, "INTERNATIONAL", date(2026, 4, 1)) >= 0


@pytest.mark.parametrize(
    ("connector", "on", "expected_dom", "expected_intl", "expected_total"),
    [
        ("ibis", date(2025, 12, 31), Decimal("2525.00"), Decimal("8900.00"), Decimal("3481.25")),
        ("ibis", date(2026, 1, 1), Decimal("25.00"), Decimal("4400.00"), Decimal("681.25")),
        ("ibis", date(2026, 4, 1), Decimal("-1381.25"), Decimal("2900.00"), Decimal("-739.0625")),
        ("heron", date(2025, 12, 31), Decimal("0.00"), Decimal("1000.00"), Decimal("150.00")),
        ("heron", date(2026, 1, 1), Decimal("-2500.00"), Decimal("-3500.00"), Decimal("-2650.00")),
        ("heron", date(2026, 3, 1), Decimal("-3500.00"), Decimal("-4500.00"), Decimal("-3650.00")),
        ("kestrel", date(2025, 12, 31), Decimal("4958.75"), Decimal("3640.00"), Decimal("4760.9375")),
        ("kestrel", date(2026, 1, 1), Decimal("2458.75"), Decimal("-860.00"), Decimal("1960.9375")),
    ],
)
def test_card_mix_weighted_margin_by_connector(
    cfg, rows, connector, on, expected_dom, expected_intl, expected_total
):
    dom, intl, total = _card_mix_margin(cfg, rows, connector, on)
    assert dom == expected_dom
    assert intl == expected_intl
    assert total == expected_total


def test_combined_connector_weighted_margin_trajectory(cfg, rows):
    # Pre-D5 positive; D5 cut compresses near break-even; Heron 2026-03-01 hike flips negative;
    # Ibis 2026-04-01 hike deepens the loss.
    assert _combined_margin(cfg, rows, date(2025, 12, 31)) == Decimal("2911.6875")
    assert _combined_margin(cfg, rows, date(2026, 1, 1)) == Decimal("111.6875")
    assert _combined_margin(cfg, rows, date(2026, 3, 1)) == Decimal("-228.3125")
    assert _combined_margin(cfg, rows, date(2026, 4, 1)) == Decimal("-540.78125")
