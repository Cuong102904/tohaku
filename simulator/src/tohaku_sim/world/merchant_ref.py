"""SCD2 reference generators for ``merchant_profile`` and ``merchant_pricing``."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

from tohaku_sim.config import MerchantCfg, SimConfig

_VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
_INITIAL_EFFECTIVE_FROM = date(2025, 9, 30)
# Pre-existing merchants onboarded well before window_start so 90d/180d new-merchant rules do not apply.
_PRE_WINDOW_ONBOARDED_DAYS = 365
_D5_MERCHANT_ID = "merchant_1720000002"
_D5_CHANGE_DATE = date(2026, 1, 1)
_APR_ADJUST_MERCHANTS = frozenset(
    {"merchant_1720000004", "merchant_1720000005", "merchant_1720000006"}
)
_APR_CHANGE_DATE = date(2026, 4, 1)
_SEGMENT_UPGRADE_MERCHANT = "merchant_1720000014"
_SEGMENT_UPGRADE_DATE = date(2026, 6, 1)

# Contract fixed conversion rate for VND chargeback fee (15 USD * 25,000 = 375,000 VND).
_CONTRACT_VND_PER_USD = 25_000
_CHARGEBACK_USD_CENTS = 1500
_CHARGEBACK_VND_MINOR = 15 * _CONTRACT_VND_PER_USD

_SEGMENT_RATES: dict[str, tuple[Decimal, Decimal]] = {
    "large": (Decimal("2.2500"), Decimal("3.0500")),
    "medium": (Decimal("2.6000"), Decimal("3.2500")),
    "small": (Decimal("2.9000"), Decimal("3.4500")),
}


@dataclass(frozen=True)
class MerchantProfileRow:
    """SCD2 row for ``merchant_profile``."""

    merchant_id: str
    display_name: str
    mcc: str
    segment: str
    onboarded_on: date
    is_test: bool
    effective_from: date
    effective_to: date | None
    data_origin: str = "simulated"


@dataclass(frozen=True)
class MerchantPricingRow:
    """SCD2 row for ``merchant_pricing`` (BLENDED model)."""

    merchant_id: str
    card_scheme: str
    region_type: str
    card_funding: str | None
    pricing_model: str
    blended_pct: Decimal
    fixed_fee_minor: int
    currency: str
    fx_surcharge_pct: Decimal
    chargeback_fee_minor: int
    refund_mdr_returned: bool
    effective_from: date
    effective_to: date | None
    data_origin: str = "reference_pattern"


def _all_merchants(cfg: SimConfig) -> list[MerchantCfg]:
    return [*cfg.merchants, *cfg.test_merchants]


def _display_name(m: MerchantCfg) -> str:
    if m.is_test:
        return f"Test Merchant {m.merchant_id[-2:]}"
    label = m.industry.replace("_", " ").title()
    return f"Tohaku {label} {m.merchant_id[-3:]}"


def build_merchant_profiles(cfg: SimConfig) -> list[MerchantProfileRow]:
    """Generate SCD2 ``merchant_profile`` rows aligned with OLTP merchants."""
    rows: list[MerchantProfileRow] = []
    for m in _all_merchants(cfg):
        onboarded = m.onboarded_on or (
            cfg.window_start - timedelta(days=_PRE_WINDOW_ONBOARDED_DAYS)
        )
        name = _display_name(m)
        if m.merchant_id == _SEGMENT_UPGRADE_MERCHANT:
            rows.append(
                MerchantProfileRow(
                    merchant_id=m.merchant_id,
                    display_name=name,
                    mcc=m.mcc,
                    segment="small",
                    onboarded_on=onboarded,
                    is_test=m.is_test,
                    effective_from=_INITIAL_EFFECTIVE_FROM,
                    effective_to=_SEGMENT_UPGRADE_DATE,
                )
            )
            rows.append(
                MerchantProfileRow(
                    merchant_id=m.merchant_id,
                    display_name=name,
                    mcc=m.mcc,
                    segment="medium",
                    onboarded_on=onboarded,
                    is_test=m.is_test,
                    effective_from=_SEGMENT_UPGRADE_DATE,
                    effective_to=None,
                )
            )
        else:
            rows.append(
                MerchantProfileRow(
                    merchant_id=m.merchant_id,
                    display_name=name,
                    mcc=m.mcc,
                    segment=m.segment,
                    onboarded_on=onboarded,
                    is_test=m.is_test,
                    effective_from=_INITIAL_EFFECTIVE_FROM,
                    effective_to=None,
                )
            )
    return rows


def _pricing_combos() -> tuple[tuple[str, str, str], ...]:
    combos: list[tuple[str, str, str]] = [
        ("Napas", "DOMESTIC", "VND"),
        ("Napas", "DOMESTIC", "USD"),
    ]
    for scheme in ("Visa", "Mastercard", "JCB"):
        for region in ("DOMESTIC", "INTERNATIONAL"):
            for currency in ("VND", "USD"):
                combos.append((scheme, region, currency))
    return tuple(combos)


def build_merchant_pricing(cfg: SimConfig) -> list[MerchantPricingRow]:
    """Generate SCD2 ``merchant_pricing`` rows for all 32 merchants."""
    rows: list[MerchantPricingRow] = []
    combos = _pricing_combos()
    for m in _all_merchants(cfg):
        dom_rate, intl_rate = _SEGMENT_RATES[m.segment]
        for scheme, region, currency in combos:
            base_rate = dom_rate if region == "DOMESTIC" else intl_rate
            fixed_fee = 1500 if currency == "VND" else 30
            cb_fee = _CHARGEBACK_VND_MINOR if currency == "VND" else _CHARGEBACK_USD_CENTS

            if m.merchant_id == _D5_MERCHANT_ID:
                new_rate = Decimal("2.0000") if region == "DOMESTIC" else Decimal("2.6000")
                versions = [
                    (_INITIAL_EFFECTIVE_FROM, _D5_CHANGE_DATE, base_rate),
                    (_D5_CHANGE_DATE, None, new_rate),
                ]
            elif m.merchant_id in _APR_ADJUST_MERCHANTS:
                versions = [
                    (_INITIAL_EFFECTIVE_FROM, _APR_CHANGE_DATE, base_rate),
                    (_APR_CHANGE_DATE, None, base_rate - Decimal("0.1500")),
                ]
            else:
                versions = [(_INITIAL_EFFECTIVE_FROM, None, base_rate)]

            for eff_from, eff_to, pct in versions:
                rows.append(
                    MerchantPricingRow(
                        merchant_id=m.merchant_id,
                        card_scheme=scheme,
                        region_type=region,
                        card_funding=None,
                        pricing_model="BLENDED",
                        blended_pct=pct,
                        fixed_fee_minor=fixed_fee,
                        currency=currency,
                        fx_surcharge_pct=Decimal("1.0000"),
                        chargeback_fee_minor=cb_fee,
                        refund_mdr_returned=False,
                        effective_from=eff_from,
                        effective_to=eff_to,
                    )
                )
    return rows


def validate_pricing_for_transactions(
    profiles: list[MerchantProfileRow],
    pricing: list[MerchantPricingRow],
    samples: Iterable[tuple[str, str, str, str, datetime]],
) -> None:
    """Assert each `(merchant_id, card_scheme, region_type, currency, at)` matches 1 profile and 1 pricing row."""
    for merchant_id, card_scheme, region_type, currency, at in samples:
        if card_scheme == "Napas" and region_type != "DOMESTIC":
            raise AssertionError(f"Napas transaction cannot have {region_type}")
        vn_day = at.astimezone(_VN_TZ).date()
        prof_matches = [
            p
            for p in profiles
            if p.merchant_id == merchant_id
            and p.effective_from <= vn_day
            and (p.effective_to is None or vn_day < p.effective_to)
        ]
        if len(prof_matches) != 1:
            raise AssertionError(
                f"expected 1 profile for {merchant_id} at {vn_day}, got {len(prof_matches)}"
            )

        price_matches = [
            r
            for r in pricing
            if r.merchant_id == merchant_id
            and r.card_scheme == card_scheme
            and r.region_type == region_type
            and r.currency == currency
            and r.effective_from <= vn_day
            and (r.effective_to is None or vn_day < r.effective_to)
        ]
        if len(price_matches) != 1:
            raise AssertionError(
                f"expected 1 pricing row for {(merchant_id, card_scheme, region_type, currency, vn_day)}, "
                f"got {len(price_matches)}"
            )
