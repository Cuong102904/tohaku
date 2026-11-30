"""Atomic landing-zone writer and reference snapshot exporter."""
from __future__ import annotations

import csv
import io
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from tohaku_sim.clock import days, vn_datetime
from tohaku_sim.world.calendar import HOLIDAYS, is_business_day
from tohaku_sim.world.connector_cost import IBIS_COST

_CALENDAR_START = date(2025, 10, 1)
_CALENDAR_END_INCLUSIVE = date(2026, 12, 31)

# Per docs/03-data-sources.md §1.1 & §4.3: Visa/Mastercard follow reference fee patterns
# (Visa APAC / Adyen / Stripe), whereas Napas and JCB have no public source and are simulated.
_CONNECTOR_COST_ORIGIN: dict[str, str] = {
    "Visa": "reference_pattern",
    "Mastercard": "reference_pattern",
    "Napas": "simulated",
    "JCB": "simulated",
}

_CONNECTOR_COST_COLUMNS = (
    "connector",
    "card_scheme",
    "region_type",
    "card_funding",
    "expected_fee_pct",
    "expected_fixed_fee_minor",
    "currency",
    "settlement_delay_days",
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

    ts = delivered_at.astimezone(timezone.utc).timestamp()
    os.utime(path, (ts, ts))


def _render_connector_cost_csv() -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(_CONNECTOR_COST_COLUMNS)
    for row in IBIS_COST:
        writer.writerow(
            [
                row.connector,
                row.card_scheme,
                "",
                "",
                str(row.expected_fee_pct),
                str(row.expected_fixed_fee_minor),
                row.currency,
                str(row.settlement_delay_days),
                row.effective_from.isoformat(),
                row.effective_to.isoformat() if row.effective_to is not None else "",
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
    delivered_at = vn_datetime(as_of, 6).astimezone(timezone.utc)
    stamp = as_of.strftime("%Y%m%d")

    cost_path = landing / "reference" / "connector_cost" / f"connector_cost_{stamp}.csv"
    cal_path = landing / "reference" / "business_calendar" / f"business_calendar_{stamp}.csv"

    write_atomic(cost_path, _render_connector_cost_csv(), delivered_at)
    write_atomic(cal_path, _render_business_calendar_csv(), delivered_at)
    return [cost_path, cal_path]
