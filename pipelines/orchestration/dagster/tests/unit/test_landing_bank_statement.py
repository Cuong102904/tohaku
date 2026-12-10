"""Bank statement parser: name, header, bad rows."""

from __future__ import annotations

from pathlib import Path

import pytest

from tohaku_lake.landing.bank_statement import HEADER, parse_bank_statement
from tohaku_lake.landing.common import RejectedFile

NAME = "bank_statement_2026-04-03.csv"
H = ",".join(HEADER)


def _write(tmp_path: Path, text: str, name: str = NAME) -> Path:
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


def test_good_and_bad_rows(tmp_path: Path) -> None:
    body = (
        "2026-04-03,2026-04-04,1250000,VND,KESTREL,KESTREL 7\n"
        "2026-04-03,2026-04-03,12.50,USD,HERON,HERON po_1\n"
        "2026-04-03,2026-04-03,abc,VND,HERON,HERON po_2\n"
        "2026-04-03,2026-04-03,5\n"
    )
    parsed = parse_bank_statement(NAME, _write(tmp_path, H + "\n" + body))
    lines = list(parsed.lines())
    assert (parsed.row_count, parsed.bad_row_count) == (4, 2)
    assert lines[3].raw_line == "2026-04-03,2026-04-03,5" and lines[0].line_no == 2


def test_header_only_is_valid(tmp_path: Path) -> None:
    assert parse_bank_statement(NAME, _write(tmp_path, H + "\n")).row_count == 0


def test_header_mismatch_empty_and_name(tmp_path: Path) -> None:
    for text, reason in (("a,b\n1,2\n", "schema_mismatch"), ("", "bad_structure")):
        with pytest.raises(RejectedFile) as exc:
            parse_bank_statement(NAME, _write(tmp_path, text))
        assert exc.value.reason == reason
    with pytest.raises(RejectedFile) as exc:
        parse_bank_statement("statement_2026-04-03.csv", _write(tmp_path, H + "\n"))
    assert exc.value.reason == "bad_name"
