"""Streaming parser for Heron itemized payout reconciliation files (docs/03 §3.2, spec B §5.2, §6.2).

Contract: name ``payout_reconciliation_itemized_YYYY-MM-DD[_partN].csv``, UTF-8, the exact header
below. Amounts are major units with the ISO 4217 number of decimals (VND 0, USD 2): a value with
another number of decimals is a bad line, kept verbatim and counted in ``bad_row_count``.
Heron has no footer, so no whole-file integrity check exists beyond name and header.
"""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path

from .common import RejectedFile, StreamedFile, iter_csv_lines

HEADER: tuple[str, ...] = (
    "automatic_payout_id",
    "automatic_payout_effective_at",
    "balance_transaction_id",
    "charge_id",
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
    "source_id",
)
CATEGORIES = frozenset({"charge", "refund", "dispute", "dispute_reversal", "fee"})
_ZERO_DECIMAL = frozenset({"VND", "JPY", "KRW"})
_THREE_DECIMAL = frozenset({"KWD", "BHD"})
_NAME_RE = re.compile(r"^payout_reconciliation_itemized_(\d{4}-\d{2}-\d{2})(_part(\d+))?\.csv\Z")
_CURRENCY_RE = re.compile(r"[A-Z]{3}\Z")
_IDX = {name: i for i, name in enumerate(HEADER)}
_AMOUNT_COLS = tuple(_IDX[c] for c in ("gross", "fee", "net"))


def _amount_re(currency: str) -> re.Pattern[str]:
    places = 0 if currency in _ZERO_DECIMAL else 3 if currency in _THREE_DECIMAL else 2
    return re.compile(rf"-?\d+\.\d{{{places}}}\Z" if places else r"-?\d+\Z")


def _is_bad(fields: tuple[str, ...]) -> bool:
    if len(fields) != len(HEADER):
        return True
    currency = fields[_IDX["currency"]]
    if not _CURRENCY_RE.match(currency) or fields[_IDX["reporting_category"]] not in CATEGORIES:
        return True
    pattern = _amount_re(currency)
    return not all(pattern.match(fields[i]) for i in _AMOUNT_COLS)


def parse_heron(name: str, path: Path) -> StreamedFile:
    match = _NAME_RE.fullmatch(name)
    if match is None:
        raise RejectedFile(
            "bad_name",
            f"filename {name!r} does not match payout_reconciliation_itemized_YYYY-MM-DD.csv",
        )
    try:
        date.fromisoformat(match.group(1))
    except ValueError as exc:
        raise RejectedFile("bad_name", f"invalid date in {name!r}") from exc
    rows = bad = 0
    for line in iter_csv_lines(path, HEADER):
        rows += 1
        bad += _is_bad(line.fields)
    return StreamedFile(path, HEADER, rows, bad)
