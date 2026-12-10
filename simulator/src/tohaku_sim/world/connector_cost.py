"""Connector cost schedule v2 (SCD2) and fee calculation (docs/03 §4.3, decisions/012).

Rates are expected acquirer costs within docs/03 §4.3 ranges, using half-open
[effective_from, effective_to) intervals. The v2 contract (spec 2026-12-10 Lát A §3.3) carries
the pricing model, the IC++ components, the chargeback fee, the new-merchant delay and the
connector's day cut-off time zone for all three connectors; Lát A fills it for Ibis only.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal

_EFFECTIVE_START = date(2025, 10, 1)
_RATE_CHANGE_DATE = date(2026, 4, 1)
_IBIS_SETTLEMENT_DELAY_DAYS = 3
_NEW_MERCHANT_DELAY_DAYS = 7
# Contract conversion for VND chargeback fees, as merchant_pricing (S8): 25,000 VND per USD.
_CONTRACT_VND_PER_USD = 25_000
_IBIS_CHARGEBACK_USD = 12  # simulated, inside the docs/03 §4.3 range of 10-15 USD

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
    region_type: str | None = None  # None = any (wildcard)
    card_funding: str | None = None  # None = any (wildcard)
    pricing_model: str = "BLENDED"  # BLENDED | IC_PLUS_PLUS
    interchange_pct: Decimal | None = None  # IC_PLUS_PLUS only
    scheme_fee_pct: Decimal | None = None
    markup_pct: Decimal | None = None
    fx_fee_pct: Decimal = Decimal("0")
    chargeback_fee_minor: int = 0
    new_merchant_delay_days: int = _NEW_MERCHANT_DELAY_DAYS
    day_cutoff_tz: str = "Asia/Ho_Chi_Minh"

    def active_on(self, on: date) -> bool:
        return self.effective_from <= on and (self.effective_to is None or on < self.effective_to)


class TariffMatchError(LookupError):
    """No row, or more than one equally specific row, matches an event (reference data error)."""


def _chargeback_fee(currency: str, usd: int) -> int:
    return usd * 100 if currency == "USD" else usd * _CONTRACT_VND_PER_USD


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
                    chargeback_fee_minor=_chargeback_fee(currency, _IBIS_CHARGEBACK_USD),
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
                    chargeback_fee_minor=_chargeback_fee(currency, _IBIS_CHARGEBACK_USD),
                )
            )
    return tuple(rows)


IBIS_COST: tuple[CostRow, ...] = _build_ibis_cost()
CONNECTOR_COST: tuple[CostRow, ...] = IBIS_COST


def match_cost(
    connector: str,
    card_scheme: str,
    currency: str,
    on: date,
    *,
    region_type: str | None = None,
    card_funding: str | None = None,
    rows: tuple[CostRow, ...] = CONNECTOR_COST,
) -> CostRow:
    """The tariff row of one event (spec Lát A §3.3; the same rule runs in dbt).

    A row matches when it is active on ``on``, has the event's connector, scheme and currency,
    and each of ``region_type``, ``card_funding`` is either equal to the event's value or NULL
    (wildcard). The row with the most specific columns wins; a tie is a reference data error.
    """
    candidates = [
        r
        for r in rows
        if r.connector == connector
        and r.card_scheme == card_scheme
        and r.currency == currency
        and r.active_on(on)
        and (r.region_type is None or r.region_type == region_type)
        and (r.card_funding is None or r.card_funding == card_funding)
    ]
    if not candidates:
        raise TariffMatchError((connector, card_scheme, currency, region_type, card_funding, on))
    best = max(_specificity(r) for r in candidates)
    top = [r for r in candidates if _specificity(r) == best]
    if len(top) > 1:
        raise TariffMatchError(f"{len(top)} equally specific rows for {(connector, card_scheme, currency, on)}")
    return top[0]


def _specificity(row: CostRow) -> int:
    return (row.region_type is not None) + (row.card_funding is not None)


def cost_for(connector: str, card_scheme: str, currency: str, on: date) -> CostRow:
    """Return the active CostRow for `(connector, card_scheme, currency)` on date `on` (wildcard event)."""
    try:
        return match_cost(connector, card_scheme, currency, on)
    except TariffMatchError as exc:
        raise KeyError((connector, card_scheme, currency, on)) from exc


def fee_minor(gross_minor: int, row: CostRow) -> int:
    """Compute expected fee in minor units: half-up(gross * pct / 100) + fixed fee."""
    if gross_minor < 0:
        raise ValueError(f"gross_minor must be non-negative, got {gross_minor}")
    pct_fee = (Decimal(gross_minor) * row.expected_fee_pct / Decimal(100)).quantize(
        Decimal("1"), rounding=ROUND_HALF_UP
    )
    return int(pct_fee) + row.expected_fixed_fee_minor
