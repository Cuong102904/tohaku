"""D5 (large merchant loses margin after 2026-01-01): sign of per-scheme margin, derived from the generators."""
from datetime import date
from decimal import Decimal

import pytest

from tohaku_sim.config import DEFAULT_CONFIG_PATH, load_config
from tohaku_sim.world.connector_cost import cost_for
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
def rows():
    return build_merchant_pricing(load_config(DEFAULT_CONFIG_PATH))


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
