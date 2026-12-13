"""Heron itemized parser: name, header, decimals per currency, categories."""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from tohaku_lake.landing.common import RejectedFile
from tohaku_lake.landing.heron import HEADER, parse_heron

NAME = "payout_reconciliation_itemized_2026-04-03.csv"
_I = {n: i for i, n in enumerate(HEADER)}


def _line(**over: str) -> list[str]:
    row = {
        "automatic_payout_id": "po_1",
        "balance_transaction_id": "txn_1",
        "charge_id": "ch_1",
        "reporting_category": "charge",
        "gross": "1000",
        "fee": "20",
        "net": "980",
        "currency": "VND",
        "source_id": "cap_1",
    } | over
    return [row.get(h, "") for h in HEADER]


def _write(tmp_path: Path, rows: list[list[str]], header=HEADER, name: str = NAME) -> Path:
    path = tmp_path / name
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)
    return path


def test_good_file(tmp_path: Path) -> None:
    rows = [
        _line(),
        _line(currency="USD", gross="12.50", fee="0.30", net="12.20"),
        _line(reporting_category="refund", gross="-5.00", fee="0.00", net="-5.00", currency="USD"),
    ]
    parsed = parse_heron(NAME, _write(tmp_path, rows))
    assert (parsed.row_count, parsed.bad_row_count) == (3, 0)


@pytest.mark.parametrize(
    "bad",
    [
        _line(gross="1000.00"),  # VND has no decimals
        _line(currency="USD", gross="12.5"),  # USD needs two
        _line(currency="USD", gross="12", fee="0.30", net="12"),
        _line(reporting_category="payout"),
        _line(net="x"),
        _line(currency="vnd"),
        ["short", "row"],
    ],
)
def test_bad_rows_kept_and_counted(tmp_path: Path, bad: list[str]) -> None:
    parsed = parse_heron(NAME, _write(tmp_path, [_line(), bad]))
    assert parsed.bad_row_count == 1
    lines = list(parsed.lines())
    assert len(lines) == 2 and lines[1].raw_line == ",".join(bad)


def test_header_mismatch_and_part_name(tmp_path: Path) -> None:
    with pytest.raises(RejectedFile) as exc:
        parse_heron(NAME, _write(tmp_path, [_line()], header=HEADER[:-1]))
    assert exc.value.reason == "schema_mismatch"
    part = "payout_reconciliation_itemized_2026-04-03_part2.csv"
    assert parse_heron(part, _write(tmp_path, [_line()], name=part)).row_count == 1


def test_bad_name(tmp_path: Path) -> None:
    with pytest.raises(RejectedFile) as exc:
        parse_heron("payout_2026-04-03.csv", _write(tmp_path, [_line()]))
    assert exc.value.reason == "bad_name"
