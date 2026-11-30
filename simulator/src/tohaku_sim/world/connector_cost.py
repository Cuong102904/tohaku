"""Ibis connector cost schedule (SCD2) and fee calculation (docs/03 §4.3).

Rates are blended expected acquirer costs (interchange + scheme fee + markup)
within docs/03 §4.3 ranges, using half-open [effective_from, effective_to) intervals.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal

_EFFECTIVE_START = date(2025, 10, 1)
_RATE_CHANGE_DATE = date(2026, 4, 1)
_IBIS_SETTLEMENT_DELAY_DAYS = 3

# (card_scheme, pct_v1, pct_v2, fixed_vnd_minor, fixed_usd_cents)
_IBIS_RATE_SPECS: tuple[tuple[str, str, str, int, int], ...] = (
    ("Napas", "1.55", "1.65", 500, 10),
    ("Visa", "2.10", "2.25", 1000, 25),
    ("Mastercard", "2.20", "2.35", 1000, 25),
    ("JCB", "2.45", "2.60", 1500, 30),
)


@dataclass(frozen=True)
class CostRow:
    connector: str
    card_scheme: str
    expected_fee_pct: Decimal
    expected_fixed_fee_minor: int
    currency: str
    settlement_delay_days: int
    effective_from: date
    effective_to: date | None


def _build_ibis_cost() -> tuple[CostRow, ...]:
    rows: list[CostRow] = []
    for scheme, pct_v1, pct_v2, fixed_vnd, fixed_usd in _IBIS_RATE_SPECS:
        for currency, fixed_minor in (("VND", fixed_vnd), ("USD", fixed_usd)):
            rows.append(
                CostRow(
                    connector="ibis",
                    card_scheme=scheme,
                    expected_fee_pct=Decimal(pct_v1),
                    expected_fixed_fee_minor=fixed_minor,
                    currency=currency,
                    settlement_delay_days=_IBIS_SETTLEMENT_DELAY_DAYS,
                    effective_from=_EFFECTIVE_START,
                    effective_to=_RATE_CHANGE_DATE,
                )
            )
            rows.append(
                CostRow(
                    connector="ibis",
                    card_scheme=scheme,
                    expected_fee_pct=Decimal(pct_v2),
                    expected_fixed_fee_minor=fixed_minor,
                    currency=currency,
                    settlement_delay_days=_IBIS_SETTLEMENT_DELAY_DAYS,
                    effective_from=_RATE_CHANGE_DATE,
                    effective_to=None,
                )
            )
    return tuple(rows)


IBIS_COST: tuple[CostRow, ...] = _build_ibis_cost()


def cost_for(connector: str, card_scheme: str, currency: str, on: date) -> CostRow:
    """Return the active CostRow for `(connector, card_scheme, currency)` on date `on`."""
    for row in IBIS_COST:
        if (
            row.connector == connector
            and row.card_scheme == card_scheme
            and row.currency == currency
            and row.effective_from <= on
            and (row.effective_to is None or on < row.effective_to)
        ):
            return row
    raise KeyError((connector, card_scheme, currency, on))


def fee_minor(gross_minor: int, row: CostRow) -> int:
    """Compute expected fee in minor units: half-up(gross * pct / 100) + fixed fee."""
    if gross_minor < 0:
        raise ValueError(f"gross_minor must be non-negative, got {gross_minor}")
    pct_fee = (Decimal(gross_minor) * row.expected_fee_pct / Decimal(100)).quantize(
        Decimal("1"), rounding=ROUND_HALF_UP
    )
    return int(pct_fee) + row.expected_fixed_fee_minor
