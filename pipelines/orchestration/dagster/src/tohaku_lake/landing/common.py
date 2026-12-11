"""Shared exceptions and text-decoding helpers for landing file parsers."""

from __future__ import annotations

import csv
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path


class RejectedFile(Exception):
    """Raised when a landing file fails contract, encoding, structure, or integrity checks."""

    def __init__(self, reason: str, detail: str = "") -> None:
        self.reason = reason
        self.detail = detail
        super().__init__(f"{reason}: {detail}" if detail else reason)


def decode_utf8_text(data: bytes) -> str:
    """Decode UTF-8 bytes and strip a single leading UTF-8 BOM if present."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise RejectedFile("bad_encoding", f"invalid UTF-8 at byte {exc.start}") from exc
    if text.startswith("\ufeff"):
        return text[1:]
    return text


@dataclass(frozen=True)
class CsvLine:
    """One verbatim data line of a landing CSV file; ``fields`` is empty when unparsable."""

    line_no: int
    raw_line: str
    fields: tuple[str, ...]


@dataclass(frozen=True)
class StreamedFile:
    """Validated landing file read lazily: counts come from pass 1, ``lines()`` re-reads the file."""

    path: Path
    header: tuple[str, ...]
    row_count: int
    bad_row_count: int

    def lines(self) -> Iterator[CsvLine]:
        yield from iter_csv_lines(self.path, self.header)


def iter_csv_lines(path: Path, header: tuple[str, ...]) -> Iterator[CsvLine]:
    """Stream the data lines of a UTF-8 CSV file after checking its header exactly.

    Memory is O(1): one physical line at a time. Blank lines are skipped (line numbers keep
    counting them). A line that is not valid single-line CSV yields ``fields=()``.
    Raises ``RejectedFile`` for bad encoding, an empty file or a header mismatch.
    """
    try:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            first = handle.readline()
            if not first:
                raise RejectedFile("bad_structure", "empty file")
            head = _split_csv(first.rstrip("\r\n"))
            if tuple(head or ()) != header:
                raise RejectedFile("schema_mismatch", f"header {head!r} != {list(header)!r}")
            for line_no, raw in enumerate(handle, start=2):
                raw = raw.rstrip("\r\n")
                if raw:
                    yield CsvLine(line_no, raw, tuple(_split_csv(raw) or ()))
    except UnicodeDecodeError as exc:
        raise RejectedFile("bad_encoding", f"invalid UTF-8 at byte {exc.start}") from exc


def _split_csv(raw: str) -> list[str] | None:
    # csv.reader closes an open quote at EOF silently even when strict, so check parity first.
    if raw.count('"') % 2:
        return None
    try:
        return next(csv.reader([raw], strict=True), None)
    except csv.Error:
        return None
