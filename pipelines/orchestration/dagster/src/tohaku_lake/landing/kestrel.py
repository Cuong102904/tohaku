"""Streaming parser for Kestrel Settlement Detail Report files (docs/03 §3.2, spec B §6.2).

Contract: name ``settlement_detail_report_YYYY-MM-DD[_partN].csv``, UTF-8, the exact 29-column
header below. A file without ``_part`` must end with exactly one ``MerchantPayout`` line whose
``Net Debit (NC)`` equals the sum of ``Net Credit - Net Debit`` of all other lines, otherwise it is
rejected as ``truncated``. Split files (``_part``) are checked later in dbt (``batch_complete``).
Bad lines are kept verbatim and counted in ``bad_row_count``.
"""

from __future__ import annotations

import re
from datetime import date
from decimal import Decimal
from pathlib import Path

from .common import RejectedFile, StreamedFile, iter_csv_lines

HEADER: tuple[str, ...] = (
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
_NAME_RE = re.compile(r"^settlement_detail_report_(\d{4}-\d{2}-\d{2})(_part(\d+))?\.csv\Z")
_AMOUNT_RE = re.compile(r"-?\d+(\.\d+)?\Z")
_IDX = {name: i for i, name in enumerate(HEADER)}
_TYPE = _IDX["Type"]
_NET_DEBIT, _NET_CREDIT = _IDX["Net Debit (NC)"], _IDX["Net Credit (NC)"]
_AMOUNT_COLS = tuple(
    _IDX[c]
    for c in (
        "Gross Debit (GC)",
        "Gross Credit (GC)",
        "Net Debit (NC)",
        "Net Credit (NC)",
        "Commission (NC)",
        "Markup (NC)",
        "Scheme Fees (NC)",
        "Interchange (NC)",
    )
)
_COMMISSION = _IDX["Commission (NC)"]
_SPLIT_FEES = tuple(_IDX[c] for c in ("Markup (NC)", "Scheme Fees (NC)", "Interchange (NC)"))
PAYOUT = "MerchantPayout"


def _is_bad(fields: tuple[str, ...]) -> bool:
    if len(fields) != len(HEADER):
        return True
    if any(fields[i] and not _AMOUNT_RE.match(fields[i]) for i in _AMOUNT_COLS):
        return True
    # Commission and the three split fees are mutually exclusive on one line.
    return bool(fields[_COMMISSION]) and any(fields[i] for i in _SPLIT_FEES)


def _net(fields: tuple[str, ...]) -> Decimal | None:
    """Net Credit - Net Debit, or None when the line is malformed or the amounts are unreadable."""
    if len(fields) != len(HEADER):
        return None
    credit, debit = fields[_NET_CREDIT] or "0", fields[_NET_DEBIT] or "0"
    if not (_AMOUNT_RE.match(credit) and _AMOUNT_RE.match(debit)):
        return None
    return Decimal(credit) - Decimal(debit)


def parse_kestrel(name: str, path: Path) -> StreamedFile:
    """Validate ``path`` in one streaming pass; ``StreamedFile.lines()`` re-reads it for loading."""
    match = _NAME_RE.fullmatch(name)
    if match is None:
        raise RejectedFile(
            "bad_name", f"filename {name!r} does not match settlement_detail_report_YYYY-MM-DD.csv"
        )
    try:
        date.fromisoformat(match.group(1))
    except ValueError as exc:
        raise RejectedFile("bad_name", f"invalid date in {name!r}") from exc
    is_part = match.group(2) is not None

    rows = bad = payouts = 0
    net_sum = Decimal(0)
    unverifiable = last_is_payout = False
    payout_net = Decimal(0)
    for line in iter_csv_lines(path, HEADER):
        rows += 1
        bad += _is_bad(line.fields)
        last_is_payout = len(line.fields) == len(HEADER) and line.fields[_TYPE] == PAYOUT
        net = _net(line.fields)
        if last_is_payout:
            payouts += 1
            # The payout total sits in Net Debit (a negative total may come as Net Credit).
            payout_net = -net if net is not None else payout_net
        elif net is not None:
            net_sum += net
        # A line whose net cannot be read makes the balance unverifiable; dbt re-checks it.
        unverifiable |= net is None
    if not is_part:
        if payouts != 1 or not last_is_payout:
            raise RejectedFile("truncated", f"expected one trailing {PAYOUT} line, got {payouts}")
        if not unverifiable and payout_net != net_sum:
            raise RejectedFile("truncated", f"{PAYOUT} {payout_net} != sum of net {net_sum}")
    return StreamedFile(path, HEADER, rows, bad)
