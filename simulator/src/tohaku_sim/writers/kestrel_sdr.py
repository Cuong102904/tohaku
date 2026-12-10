"""Render Kestrel Acquiring settlement detail files (Adyen SDR-style CSV, docs/03 §3.2).

Contract (spec 2026-12-10 Lát B §5.1): one comma-separated file per business day,
``settlement_detail_report_<YYYY-MM-DD>.csv`` (``_part<N>`` suffix when the day is split), a header of
``SDR_COLUMNS``, no footer. Amounts are integers in the minor unit of their own column currency
(GUESS: the docs fix no unit for Kestrel; minor keeps the file free of decimal-place rules).
Net columns are always VND. ``Gross Debit``/``Gross Credit`` hold the unsigned gross on one side only.
"""
from __future__ import annotations

import csv
import io
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal

SDR_COLUMNS: tuple[str, ...] = (
    "Company Account",
    "Merchant Account",
    "Psp Reference",
    "Merchant Reference",
    "Payment Method",
    "Creation Date",
    "Type",
    "Modification Reference",
    "Gross Currency",
    "Gross Debit (GC)",
    "Gross Credit (GC)",
    "Exchange Rate",
    "Net Currency",
    "Net Debit (NC)",
    "Net Credit (NC)",
    "Commission (NC)",
    "Markup (NC)",
    "Scheme Fees (NC)",
    "Interchange (NC)",
    "Payment Method Variant",
    "Modification Merchant Reference",
    "Batch Number",
    *(f"Reserved{i}" for i in range(4, 11)),
)

COMPANY_ACCOUNT = "KestrelPSP"  # simulated acquirer-side company account of the PSP
NET_CURRENCY = "VND"

# Money event type -> Kestrel `Type` (docs/05 §7.1); reserve and payout rows exist only in the file.
TYPES: dict[str, str] = {
    "settled": "Settled",
    "refund": "Refunded",
    "chargeback": "Chargeback",
    "chargeback_fee": "Fee",
    "chargeback_reversal": "ChargebackReversed",
    "reserve_adjustment": "ReserveAdjustment",
    "payout": "MerchantPayout",
}


@dataclass(frozen=True)
class KestrelLine:
    """One ledger row of an SDR file. ``net_minor`` is signed (credit positive), in VND."""

    event: str
    transaction_id: str  # Modification Reference
    created_at: datetime
    direction: str  # side of the gross amount: CR | DR
    gross_minor: int  # unsigned
    currency: str  # Gross Currency
    net_minor: int
    merchant_account: str = ""
    psp_reference: str = ""
    merchant_reference: str = ""
    payment_method: str = ""
    payment_method_variant: str = ""
    exchange_rate: Decimal | None = None
    fee_interchange: int | None = None
    fee_scheme: int | None = None
    fee_markup: int | None = None
    commission: int | None = None  # always empty for valid rows; set only to plant a bad row
    batch_number: int = 0
    raw_override: str | None = None


def kestrel_file_name(settlement_date: date, part: int | None = None) -> str:
    """``settlement_detail_report_<date>.csv``; ``part`` (1..) adds the ``_part<N>`` suffix."""
    if part is not None and part < 1:
        raise ValueError(f"part must be >= 1, got {part}")
    suffix = "" if part is None else f"_part{part}"
    return f"settlement_detail_report_{settlement_date.isoformat()}{suffix}.csv"


def _opt(value: int | None) -> str | int:
    return "" if value is None else value


def format_row(line: KestrelLine) -> list[str | int]:
    if line.event not in TYPES:
        raise ValueError(f"unknown event {line.event!r}; expected one of {sorted(TYPES)}")
    if line.direction not in ("CR", "DR"):
        raise ValueError(f"direction must be 'CR' or 'DR', got {line.direction!r}")
    if line.gross_minor < 0:
        raise ValueError(f"gross must be unsigned, got {line.gross_minor}")
    gross_debit, gross_credit = (line.gross_minor, "") if line.direction == "DR" else ("", line.gross_minor)
    net_debit, net_credit = (-line.net_minor, "") if line.net_minor < 0 else ("", line.net_minor)
    created = line.created_at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    rate = "" if line.exchange_rate is None else format(line.exchange_rate, "f")
    return [
        COMPANY_ACCOUNT,
        line.merchant_account,
        line.psp_reference,
        line.merchant_reference,
        line.payment_method,
        created,
        TYPES[line.event],
        line.transaction_id,
        line.currency,
        gross_debit,
        gross_credit,
        rate,
        NET_CURRENCY,
        net_debit,
        net_credit,
        _opt(line.commission),
        _opt(line.fee_markup),
        _opt(line.fee_scheme),
        _opt(line.fee_interchange),
        line.payment_method_variant,
        "",
        line.batch_number,
        *([""] * 7),
    ]


def render_sdr(lines: Sequence[KestrelLine], *, truncate_after: int | None = None) -> bytes:
    """Render one SDR file as UTF-8 with ``\\n`` line endings.

    ``raw_override`` lines are written verbatim. With ``truncate_after`` only the first N body lines
    are written (the file simply ends, as a cut transfer does: there is no footer to betray it).
    """
    if truncate_after is not None and truncate_after < 0:
        raise ValueError(f"truncate_after must be >= 0, got {truncate_after}")
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(SDR_COLUMNS)
    for idx, line in enumerate(lines):
        if truncate_after is not None and idx >= truncate_after:
            break
        if line.raw_override is not None:
            raw = line.raw_override.rstrip("\r\n")
            if not raw or "\n" in raw or "\r" in raw:
                raise ValueError("raw_override must be a single non-empty line")
            out.write(raw + "\n")
        else:
            writer.writerow(format_row(line))
    return out.getvalue().encode("utf-8")
