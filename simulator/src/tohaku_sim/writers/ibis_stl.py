"""Render Ibis Card Services settlement files (PayPal STL-style CSV format).

Event codes in `EVENT_CODES` are synthetic simulated T-codes (docs/03 §3.2, OQ-03-04).
"""
from __future__ import annotations

import csv
import io
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Literal

SB_FIELDS: tuple[str, ...] = (
    "transaction_id",
    "invoice_id",
    "paypal_reference_id",
    "paypal_reference_id_type",
    "transaction_event_code",
    "transaction_initiation_date",
    "transaction_completion_date",
    "transaction_debit_or_credit",
    "gross_transaction_amount",
    "gross_transaction_currency",
    "fee_debit_or_credit",
    "fee_amount",
    "fee_currency",
    "custom_field",
    "consumer_id",
    "payment_tracking_id",
    "store_id",
    "bank_reference_id",
    "credit_transactional_fee",
    "credit_promotional_fee",
    "credit_term",
)

# Synthetic simulated T-codes (docs/03 §3.2, OQ-03-04).
EVENT_CODES: dict[str, str] = {"payment": "I0001", "payout": "I0400"}


@dataclass(frozen=True)
class StlLine:
    """One settlement body (`SB`) line in an Ibis STL file."""

    transaction_id: str
    event: str
    initiated_at: datetime
    completed_at: datetime
    direction: Literal["CR", "DR"]
    gross_minor: int
    currency: str
    fee_minor: int
    raw_override: str | None = None


def stl_file_name(settlement_date: date, part: int) -> str:
    """Return canonical Ibis STL filename `STL-<yyyymmdd>.<NN>.002.CSV`."""
    if not 1 <= part <= 99:
        raise ValueError(f"part must be in 1..99, got {part}")
    return f"STL-{settlement_date.strftime('%Y%m%d')}.{part:02d}.002.CSV"


def _format_utc_iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        raise ValueError("timestamps must be timezone-aware")
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _format_sb_row(line: StlLine) -> list[str | int]:
    if line.event not in EVENT_CODES:
        raise ValueError(f"unknown event {line.event!r}; expected one of {sorted(EVENT_CODES)}")
    if line.direction not in ("CR", "DR"):
        raise ValueError(f"direction must be 'CR' or 'DR', got {line.direction!r}")
    if line.gross_minor < 0 or line.fee_minor < 0:
        raise ValueError(
            f"amounts must be unsigned minor units, got gross={line.gross_minor}, fee={line.fee_minor}"
        )

    return [
        "SB",
        line.transaction_id,
        "",
        "",
        "",
        EVENT_CODES[line.event],
        _format_utc_iso(line.initiated_at),
        _format_utc_iso(line.completed_at),
        line.direction,
        line.gross_minor,
        line.currency,
        "DR",
        line.fee_minor,
        line.currency,
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
    ]


def render_stl(
    settlement_date: date,
    part: int,
    lines: Sequence[StlLine],
    *,
    truncate_after: int | None = None,
) -> bytes:
    """Render an Ibis STL CSV file as UTF-8 bytes with `\\n` line endings.

    Record order: RH -> FH -> SH -> CH -> SB... -> SF -> SC -> RF -> RC -> FF.
    `raw_override` lines are written verbatim and included in record counts (`SC`/`RC`/`FF`),
    but excluded from amount totals (`SF`/`RF`). When `truncate_after` is set, only the
    first N `SB` lines are written while footers retain the untruncated totals and counts.
    """
    if truncate_after is not None and truncate_after < 0:
        raise ValueError(f"truncate_after must be >= 0, got {truncate_after}")

    file_name = stl_file_name(settlement_date, part)
    date_str = settlement_date.isoformat()
    part_str = f"{part:02d}"

    out = io.StringIO()
    writer = csv.writer(out, quoting=csv.QUOTE_NONNUMERIC, lineterminator="\n")
    writer.writerow(["RH", date_str, "ibis", "STL", "002"])
    writer.writerow(["FH", file_name, part_str, date_str])
    writer.writerow(["SH", date_str, part_str])
    writer.writerow(["CH", *SB_FIELDS])

    cr_total = 0
    dr_total = 0
    fee_total = 0

    for idx, line in enumerate(lines):
        emit = truncate_after is None or idx < truncate_after
        if line.raw_override is not None:
            raw = line.raw_override.rstrip("\r\n")
            if not raw or "\n" in raw or "\r" in raw:
                raise ValueError("raw_override must be a single non-empty line")
            if emit:
                out.write(raw + "\n")
            continue

        row = _format_sb_row(line)
        if emit:
            writer.writerow(row)
        if line.direction == "CR":
            cr_total += line.gross_minor
        else:
            dr_total += line.gross_minor
        fee_total += line.fee_minor

    sb_count = len(lines)
    writer.writerow(["SF", cr_total, dr_total, fee_total])
    writer.writerow(["SC", sb_count])
    writer.writerow(["RF", cr_total, dr_total, fee_total])
    writer.writerow(["RC", sb_count])
    writer.writerow(["FF", sb_count])
    return out.getvalue().encode("utf-8")
