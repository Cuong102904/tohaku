"""Streaming parser for bank statement files (docs/05 §7.4, spec B §5.3, §6.2).

Contract: name ``bank_statement_YYYY-MM-DD.csv``, UTF-8, the exact header below. ``amount`` is a
major-unit decimal; a line with the wrong field count or an unreadable amount is kept verbatim and
counted in ``bad_row_count``.
"""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path

from .common import RejectedFile, StreamedFile, iter_csv_lines

HEADER: tuple[str, ...] = (
    "statement_date",
    "value_date",
    "amount",
    "currency",
    "counterparty",
    "description",
)
_AMOUNT = HEADER.index("amount")
_NAME_RE = re.compile(r"^bank_statement_(\d{4}-\d{2}-\d{2})\.csv\Z")
_AMOUNT_RE = re.compile(r"-?\d+(\.\d+)?\Z")


def parse_bank_statement(name: str, path: Path) -> StreamedFile:
    match = _NAME_RE.fullmatch(name)
    if match is None:
        raise RejectedFile(
            "bad_name", f"filename {name!r} does not match bank_statement_YYYY-MM-DD.csv"
        )
    try:
        date.fromisoformat(match.group(1))
    except ValueError as exc:
        raise RejectedFile("bad_name", f"invalid date in {name!r}") from exc
    rows = bad = 0
    for line in iter_csv_lines(path, HEADER):
        rows += 1
        bad += len(line.fields) != len(HEADER) or not _AMOUNT_RE.match(line.fields[_AMOUNT])
    return StreamedFile(path, HEADER, rows, bad)
