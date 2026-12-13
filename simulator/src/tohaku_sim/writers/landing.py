"""Atomic landing-zone writer and reference snapshot exporter."""
from __future__ import annotations

import csv
import io
import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from tohaku_sim.clock import days, vn_datetime
from tohaku_sim.config import SimConfig
from tohaku_sim.world.calendar import HOLIDAYS, is_business_day
from tohaku_sim.world.connector_cost import CONNECTOR_COST
from tohaku_sim.world.fx_rate import FxRateRow
from tohaku_sim.world.mcc import MccRow
from tohaku_sim.world.merchant_ref import build_merchant_pricing, build_merchant_profiles

_CALENDAR_START = date(2025, 10, 1)
_CALENDAR_END_INCLUSIVE = date(2027, 12, 31)

# Per docs/03-data-sources.md §1.1 & §4.3: Visa/Mastercard follow reference fee patterns
# (Visa APAC / Adyen / Stripe), whereas Napas and JCB have no public source and are simulated.
_CONNECTOR_COST_ORIGIN: dict[str, str] = {
    "Visa": "reference_pattern",
    "Mastercard": "reference_pattern",
    "Napas": "simulated",
    "JCB": "simulated",
}

# v2 contract (spec 2026-12-10 Lát A §3.3), one header for all three connectors.
CONNECTOR_COST_COLUMNS = (
    "connector",
    "card_scheme",
    "region_type",
    "card_funding",
    "pricing_model",
    "expected_fee_pct",
    "interchange_pct",
    "scheme_fee_pct",
    "markup_pct",
    "expected_fixed_fee_minor",
    "fx_fee_pct",
    "chargeback_fee_minor",
    "currency",
    "settlement_delay_days",
    "new_merchant_delay_days",
    "day_cutoff_tz",
    "effective_from",
    "effective_to",
    "data_origin",
)

_BUSINESS_CALENDAR_COLUMNS = (
    "date",
    "is_business_day",
    "holiday_name",
    "data_origin",
)


def write_atomic(path: Path, data: bytes, delivered_at: datetime) -> None:
    """Write `data` to `path` via a sibling `.tmp` file and set mtime to UTC `delivered_at`."""
    if delivered_at.tzinfo is None or delivered_at.utcoffset() is None:
        raise ValueError("delivered_at must be timezone-aware UTC")

    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(".tmp")
    try:
        with open(tmp_path, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise

    ts = delivered_at.astimezone(UTC).timestamp()
    os.utime(path, (ts, ts))


def _render_connector_cost_csv() -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(CONNECTOR_COST_COLUMNS)

    def opt(value: object) -> str:
        return "" if value is None else str(value)

    for row in CONNECTOR_COST:
        writer.writerow(
            [
                row.connector,
                row.card_scheme,
                opt(row.region_type),
                opt(row.card_funding),
                row.pricing_model,
                str(row.expected_fee_pct),
                opt(row.interchange_pct),
                opt(row.scheme_fee_pct),
                opt(row.markup_pct),
                str(row.expected_fixed_fee_minor),
                str(row.fx_fee_pct),
                str(row.chargeback_fee_minor),
                row.currency,
                str(row.settlement_delay_days),
                str(row.new_merchant_delay_days),
                row.day_cutoff_tz,
                row.effective_from.isoformat(),
                opt(row.effective_to),
                _CONNECTOR_COST_ORIGIN[row.card_scheme],
            ]
        )
    return buf.getvalue().encode("utf-8")


def _render_business_calendar_csv() -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(_BUSINESS_CALENDAR_COLUMNS)
    for day in days(_CALENDAR_START, _CALENDAR_END_INCLUSIVE + timedelta(days=1)):
        writer.writerow(
            [
                day.isoformat(),
                "true" if is_business_day(day) else "false",
                HOLIDAYS.get(day, ""),
                "simulated",
            ]
        )
    return buf.getvalue().encode("utf-8")


def export_reference(landing: Path, as_of: date) -> list[Path]:
    """Export full snapshots of `connector_cost` and `business_calendar` into `landing/reference/`."""
    delivered_at = vn_datetime(as_of, 6).astimezone(UTC)
    stamp = as_of.strftime("%Y%m%d")

    cost_path = landing / "reference" / "connector_cost" / f"connector_cost_{stamp}.csv"
    cal_path = landing / "reference" / "business_calendar" / f"business_calendar_{stamp}.csv"

    write_atomic(cost_path, _render_connector_cost_csv(), delivered_at)
    write_atomic(cal_path, _render_business_calendar_csv(), delivered_at)
    return [cost_path, cal_path]


def _render_fx_rate_csv(rows: list[FxRateRow]) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(("rate_date", "base_currency", "quote_currency", "rate", "source", "data_origin"))
    for r in rows:
        writer.writerow([r.rate_date.isoformat(), r.base_currency, r.quote_currency, str(r.rate), r.source, r.data_origin])
    return buf.getvalue().encode("utf-8")


def _render_mcc_csv(rows: list[MccRow]) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(("mcc", "description", "mcc_group", "data_origin"))
    for r in rows:
        writer.writerow([r.mcc, r.description, r.mcc_group, r.data_origin])
    return buf.getvalue().encode("utf-8")


def _render_merchant_profile_csv(cfg: SimConfig) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(("merchant_id", "display_name", "mcc", "segment", "onboarded_on", "is_test", "effective_from", "effective_to", "data_origin"))
    for r in build_merchant_profiles(cfg):
        writer.writerow([
            r.merchant_id,
            r.display_name,
            r.mcc,
            r.segment,
            r.onboarded_on.isoformat(),
            "true" if r.is_test else "false",
            r.effective_from.isoformat(),
            r.effective_to.isoformat() if r.effective_to is not None else "",
            r.data_origin,
        ])
    return buf.getvalue().encode("utf-8")


def _render_merchant_pricing_csv(cfg: SimConfig) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow((
        "merchant_id", "card_scheme", "region_type", "card_funding", "pricing_model",
        "blended_pct", "fixed_fee_minor", "currency", "fx_surcharge_pct",
        "chargeback_fee_minor", "refund_mdr_returned", "effective_from", "effective_to", "data_origin",
    ))
    for r in build_merchant_pricing(cfg):
        writer.writerow([
            r.merchant_id,
            r.card_scheme,
            r.region_type,
            r.card_funding or "",
            r.pricing_model,
            str(r.blended_pct),
            str(r.fixed_fee_minor),
            r.currency,
            str(r.fx_surcharge_pct),
            str(r.chargeback_fee_minor),
            "true" if r.refund_mdr_returned else "false",
            r.effective_from.isoformat(),
            r.effective_to.isoformat() if r.effective_to is not None else "",
            r.data_origin,
        ])
    return buf.getvalue().encode("utf-8")


def export_source3_reference(
    landing: Path,
    cfg: SimConfig,
    as_of: date,
    fx_rows: list[FxRateRow],
    mcc_rows: list[MccRow],
) -> list[Path]:
    """Export Source 3 reference CSVs (``fx_rate``, ``mcc``, ``merchant_profile``, ``merchant_pricing``)."""
    delivered_at = vn_datetime(as_of, 6).astimezone(UTC)
    stamp = as_of.strftime("%Y%m%d")
    outputs = [
        (landing / "reference" / "fx_rate" / f"fx_rate_{stamp}.csv", _render_fx_rate_csv(fx_rows)),
        (landing / "reference" / "mcc" / f"mcc_{stamp}.csv", _render_mcc_csv(mcc_rows)),
        (landing / "reference" / "merchant_profile" / f"merchant_profile_{stamp}.csv", _render_merchant_profile_csv(cfg)),
        (landing / "reference" / "merchant_pricing" / f"merchant_pricing_{stamp}.csv", _render_merchant_pricing_csv(cfg)),
    ]
    for path, payload in outputs:
        write_atomic(path, payload, delivered_at)
    return [p for p, _ in outputs]
