"""Render Heron Payments itemized payout reconciliation files (Stripe-style CSV).

Amounts are written in major units with the ISO 4217 number of decimals (VND 0, USD 2). The
sign convention is ours (docs/03 §3.2, OQ-03-03): refund and dispute rows carry a negative gross.
Spec 2026-12-10 Lát B §5.2.
"""
from __future__ import annotations

import csv
import io
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal

HERON_FIELDS: tuple[str, ...] = (
    "automatic_payout_id",
    "automatic_payout_effective_at",
    "balance_transaction_id",
    "charge_id",
    "source_id",
    "payment_intent_id",
    "reporting_category",
    "description",
    "gross",
    "fee",
    "net",
    "currency",
    "created",
    "available_on",
    "card_brand",
    "card_country",
    "card_funding",
)

# money event type (ledger) -> reporting_category (docs/05 §7.1).
REPORTING_CATEGORIES: dict[str, str] = {
    "settled": "charge",
    "refund": "refund",
    "chargeback": "dispute",
    "chargeback_fee": "fee",
    "chargeback_reversal": "dispute_reversal",
}
# Sign of the gross as written in the file (a `fee` row has a zero gross).
_GROSS_SIGN = {"charge": 1, "refund": -1, "dispute": -1, "dispute_reversal": 1, "fee": 0}

CURRENCY_DECIMALS: dict[str, int] = {"VND": 0, "USD": 2}


@dataclass(frozen=True)
class HeronLine:
    """One balance transaction row; amounts are signed minor units as written in the file."""

    balance_transaction_id: str
    payout_id: str
    source_id: str  # external_ref of the money event
    charge_id: str  # parent_ref (connector_transaction_id)
    category: str  # a value of REPORTING_CATEGORIES
    gross_minor: int
    fee_minor: int  # unsigned
    currency: str
    created: datetime  # aware
    available_on: date
    card_brand: str = ""
    raw_override: str | None = None  # verbatim row, used for malformed lines

    @property
    def net_minor(self) -> int:
        return self.gross_minor - self.fee_minor


def signed_gross(category: str, gross_minor: int) -> int:
    """Gross as written for ``category`` given the unsigned gross."""
    return _GROSS_SIGN[category] * abs(gross_minor)


def payout_id(settlement_date: date, currency: str) -> str:
    """One automatic payout per settlement day and currency, paid to the PSP account."""
    return f"po_{settlement_date:%Y%m%d}_{currency}"


def heron_file_name(settlement_date: date, part: int = 1, parts: int = 1) -> str:
    suffix = f"_part{part}" if parts > 1 else ""
    return f"payout_reconciliation_itemized_{settlement_date.isoformat()}{suffix}.csv"


def format_amount(minor: int, currency: str) -> str:
    """Major units with exactly the ISO 4217 decimals of ``currency``."""
    places = CURRENCY_DECIMALS[currency]
    return f"{Decimal(minor).scaleb(-places):.{places}f}"


def _ts(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")


def line_to_row(line: HeronLine) -> list[str]:
    cur = line.currency
    return [
        line.payout_id,
        f"{line.available_on.isoformat()} 00:00:00",
        line.balance_transaction_id,
        line.charge_id,
        line.source_id,
        "",
        line.category,
        f"{line.category} {line.source_id}",
        format_amount(line.gross_minor, cur),
        format_amount(line.fee_minor, cur),
        format_amount(line.net_minor, cur),
        cur,
        _ts(line.created),
        line.available_on.isoformat(),
        line.card_brand,
        "",
        "",
    ]


def render_heron(lines: Sequence[HeronLine]) -> str:
    """Header then one row per line; ``raw_override`` lines are written verbatim."""
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(HERON_FIELDS)
    for line in lines:
        if line.raw_override is not None:
            buf.write(line.raw_override + "\n")
        else:
            writer.writerow(line_to_row(line))
    return buf.getvalue()
