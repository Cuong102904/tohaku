"""Pure parser for daily fraud report files (docs/05 §7.4, spec 2026-12-10 Lát A §4.2).

The file contract: name ``fraud_report_YYYY-MM-DD.csv``, UTF-8, the exact header below. A row with
the wrong field count or a non-integer ``amount`` is still kept verbatim and counted as bad (same
rule as Ibis ``SB`` rows), so nothing is dropped silently.
"""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from datetime import date

from .common import RejectedFile, decode_utf8_text
from .ibis import SbRow

HEADER: tuple[str, ...] = (
    "report_id",
    "connector",
    "connector_transaction_id",
    "card_network",
    "report_date",
    "transaction_date",
    "fraud_type",
    "amount",
    "currency",
)
_AMOUNT = HEADER.index("amount")
_NAME_RE = re.compile(r"^fraud_report_(\d{4}-\d{2}-\d{2})\.csv\Z")


@dataclass(frozen=True)
class FraudReportFile:
    report_date: date
    lines: tuple[SbRow, ...]  # data lines; fields are the CSV values
    bad_row_count: int


def _valid(fields: tuple[str, ...]) -> bool:
    amount = fields[_AMOUNT] if len(fields) == len(HEADER) else ""
    return bool(amount) and amount.isascii() and amount.isdigit()


def parse_fraud_report(name: str, data: bytes) -> FraudReportFile:
    match = _NAME_RE.fullmatch(name)
    if match is None:
        raise RejectedFile(
            "bad_name", f"filename {name!r} does not match fraud_report_YYYY-MM-DD.csv"
        )
    try:
        report_date = date.fromisoformat(match.group(1))
    except ValueError as exc:
        raise RejectedFile("bad_name", f"invalid date in {name!r}") from exc
    raw_lines = decode_utf8_text(data).splitlines()
    if not raw_lines:
        raise RejectedFile("bad_structure", "empty file")
    header = next(csv.reader(raw_lines[:1]), [])
    if tuple(header) != HEADER:
        raise RejectedFile("schema_mismatch", f"header {header!r} != {list(HEADER)!r}")
    lines: list[SbRow] = []
    bad = 0
    for line_no, raw in enumerate(raw_lines[1:], start=2):
        if not raw:
            continue
        try:
            fields = tuple(next(csv.reader([raw], strict=True)))
        except csv.Error:
            fields = ()
        if not _valid(fields):
            bad += 1
        lines.append(SbRow(line_no=line_no, raw_line=raw, fields=fields))
    return FraudReportFile(report_date, tuple(lines), bad)
