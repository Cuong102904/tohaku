"""Pure parser and integrity validator for Ibis Card Services STL settlement files."""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from datetime import datetime

from .common import RejectedFile, decode_utf8_text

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
SB_FIELD_COUNT = len(SB_FIELDS)

_FILENAME_RE = re.compile(r"^STL-(\d{8})\.(\d{2})\.002\.CSV\Z")
_HEADER_TAGS = ("RH", "FH", "SH", "CH")
_FOOTER_COUNT_TAGS = ("SC", "RC", "FF")

_IDX_DIRECTION = 7
_IDX_GROSS_AMOUNT = 8
_IDX_FEE_AMOUNT = 11


@dataclass(frozen=True)
class SbRow:
    """One raw `SB` body line extracted from an Ibis STL file."""

    line_no: int
    raw_line: str
    fields: tuple[str, ...]


@dataclass(frozen=True)
class ParsedFile:
    """Validated Ibis STL file payload ready for `raw` ingestion."""

    connector: str
    batch_id: str
    part: int
    sb_rows: tuple[SbRow, ...]
    bad_row_count: int


def _parse_filename(name: str) -> tuple[str, int]:
    match = _FILENAME_RE.fullmatch(name)
    if match is None:
        raise RejectedFile("bad_name", f"filename {name!r} does not match STL-YYYYMMDD.NN.002.CSV")
    batch_id, part_str = match.group(1), match.group(2)
    part = int(part_str)
    if not 1 <= part <= 99:
        raise RejectedFile("bad_name", f"part must be in 01..99, got {part_str!r}")
    try:
        datetime.strptime(batch_id, "%Y%m%d")
    except ValueError as exc:
        raise RejectedFile("bad_name", f"invalid batch date {batch_id!r}") from exc
    return batch_id, part


def _split_physical_lines(text: str) -> list[str]:
    if not text:
        return []
    if text.endswith("\r\n"):
        text = text[:-2]
    elif text.endswith("\n"):
        text = text[:-1]
    return [line[:-1] if line.endswith("\r") else line for line in text.split("\n")]


def _parse_csv_line(raw_line: str) -> list[str]:
    # Single-line CSV records must have balanced quotes; Python's csv.reader closes EOF quotes
    # silently even in strict mode, so check quote parity explicitly.
    if raw_line.count('"') % 2 != 0:
        raise csv.Error("unbalanced quotes")
    rows = list(csv.reader([raw_line], strict=True))
    if len(rows) != 1 or not rows[0]:
        raise csv.Error("expected a non-empty CSV record")
    return rows[0]


def _looks_like_sb(raw_line: str) -> bool:
    return raw_line in ("SB", '"SB"') or raw_line.startswith(("SB,", '"SB"'))


def _is_unsigned_ascii_int(value: str) -> bool:
    return bool(value) and value.isascii() and value.isdigit()


def _parse_footer_uint(value: str, tag: str, field_name: str) -> int:
    if not _is_unsigned_ascii_int(value):
        raise RejectedFile("footer_mismatch", f"{tag} {field_name} is not an integer: {value!r}")
    return int(value)


def _validate_sb_fields(fields: tuple[str, ...]) -> tuple[str, int, int] | None:
    if len(fields) != SB_FIELD_COUNT:
        return None
    direction = fields[_IDX_DIRECTION]
    gross_raw = fields[_IDX_GROSS_AMOUNT]
    fee_raw = fields[_IDX_FEE_AMOUNT]
    if direction not in ("CR", "DR"):
        return None
    if not (_is_unsigned_ascii_int(gross_raw) and _is_unsigned_ascii_int(fee_raw)):
        return None
    return direction, int(gross_raw), int(fee_raw)


def _validate_totals_footer(
    row: list[str], tag: str, cr_total: int, dr_total: int, fee_total: int
) -> None:
    if len(row) != 4:
        raise RejectedFile("footer_mismatch", f"{tag} expected 4 columns, got {len(row)}")
    actual = (
        _parse_footer_uint(row[1], tag, "cr_total"),
        _parse_footer_uint(row[2], tag, "dr_total"),
        _parse_footer_uint(row[3], tag, "fee_total"),
    )
    expected = (cr_total, dr_total, fee_total)
    if actual != expected:
        raise RejectedFile("footer_mismatch", f"{tag} totals {actual} != expected {expected}")


def _validate_count_footer(row: list[str], tag: str, expected_count: int) -> None:
    if len(row) != 2:
        raise RejectedFile("footer_mismatch", f"{tag} expected 2 columns, got {len(row)}")
    actual = _parse_footer_uint(row[1], tag, "sb_count")
    if actual != expected_count:
        raise RejectedFile("footer_mismatch", f"{tag} count {actual} != expected {expected_count}")


def parse_ibis(name: str, data: bytes) -> ParsedFile:
    """Validate and parse an Ibis STL settlement file into `ParsedFile`.

    Every `SB` line (including malformed `SB` lines) is preserved in `ParsedFile.sb_rows` and
    counted in `SC`/`RC`/`FF`, while `SF`/`RF` totals sum only valid `SB` rows.
    """
    batch_id, part = _parse_filename(name)
    text = decode_utf8_text(data)
    raw_lines = _split_physical_lines(text)
    if not raw_lines:
        raise RejectedFile("bad_structure", "empty file")

    pos = 0
    for expected_tag in _HEADER_TAGS:
        if pos >= len(raw_lines):
            raise RejectedFile("bad_structure", f"missing {expected_tag} record")
        line_no = pos + 1
        try:
            row = _parse_csv_line(raw_lines[pos])
        except csv.Error as exc:
            raise RejectedFile("bad_structure", f"invalid CSV at line {line_no}") from exc
        if row[0] != expected_tag:
            raise RejectedFile(
                "bad_structure", f"expected {expected_tag} at line {line_no}, got {row[0]!r}"
            )
        pos += 1

    sb_rows: list[SbRow] = []
    bad_row_count = 0
    cr_total = 0
    dr_total = 0
    fee_total = 0
    sf_row: list[str] | None = None

    while pos < len(raw_lines):
        line_no = pos + 1
        raw_line = raw_lines[pos]
        pos += 1
        try:
            row = _parse_csv_line(raw_line)
        except csv.Error as exc:
            if _looks_like_sb(raw_line):
                sb_rows.append(SbRow(line_no=line_no, raw_line=raw_line, fields=()))
                bad_row_count += 1
                continue
            raise RejectedFile("bad_structure", f"invalid CSV at line {line_no}") from exc

        tag = row[0]
        if tag == "SB":
            fields = tuple(row[1:])
            sb_rows.append(SbRow(line_no=line_no, raw_line=raw_line, fields=fields))
            parsed_amounts = _validate_sb_fields(fields)
            if parsed_amounts is None:
                bad_row_count += 1
            else:
                direction, gross, fee = parsed_amounts
                if direction == "CR":
                    cr_total += gross
                else:
                    dr_total += gross
                fee_total += fee
        elif tag == "SF":
            sf_row = row
            break
        else:
            raise RejectedFile(
                "bad_structure", f"unexpected record {tag!r} in SB section at line {line_no}"
            )

    if sf_row is None:
        raise RejectedFile("bad_structure", "missing SF record")

    remaining = len(raw_lines) - pos
    if remaining < len(_FOOTER_COUNT_TAGS) + 1:
        raise RejectedFile("bad_structure", "missing footer records after SF")
    if remaining > len(_FOOTER_COUNT_TAGS) + 1:
        raise RejectedFile("bad_structure", "trailing records after FF")

    footer_rows: dict[str, list[str]] = {"SF": sf_row}
    for expected_tag in ("SC", "RF", "RC", "FF"):
        line_no = pos + 1
        try:
            row = _parse_csv_line(raw_lines[pos])
        except csv.Error as exc:
            raise RejectedFile("bad_structure", f"invalid CSV at line {line_no}") from exc
        if row[0] != expected_tag:
            raise RejectedFile(
                "bad_structure", f"expected {expected_tag} at line {line_no}, got {row[0]!r}"
            )
        footer_rows[expected_tag] = row
        pos += 1

    _validate_totals_footer(footer_rows["SF"], "SF", cr_total, dr_total, fee_total)
    _validate_count_footer(footer_rows["SC"], "SC", len(sb_rows))
    _validate_totals_footer(footer_rows["RF"], "RF", cr_total, dr_total, fee_total)
    _validate_count_footer(footer_rows["RC"], "RC", len(sb_rows))
    _validate_count_footer(footer_rows["FF"], "FF", len(sb_rows))

    return ParsedFile(
        connector="ibis",
        batch_id=batch_id,
        part=part,
        sb_rows=tuple(sb_rows),
        bad_row_count=bad_row_count,
    )
