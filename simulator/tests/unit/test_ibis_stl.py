"""Unit tests for the Ibis STL settlement file renderer."""
from __future__ import annotations

import csv
import io
from datetime import date, datetime, timedelta, timezone

import pytest

from tohaku_sim.clock import VN_TZ
from tohaku_sim.writers.ibis_stl import (
    EVENT_CODES,
    SB_FIELDS,
    StlLine,
    render_stl,
    stl_file_name,
)


def _line(
    transaction_id: str = "ibis_txn_001",
    *,
    event: str = "payment",
    initiated_at: datetime = datetime(2026, 1, 2, 10, 0, tzinfo=VN_TZ),
    completed_at: datetime = datetime(2026, 1, 2, 10, 1, tzinfo=VN_TZ),
    direction: str = "CR",
    gross_minor: int = 100_000,
    currency: str = "VND",
    fee_minor: int = 2_500,
    raw_override: str | None = None,
) -> StlLine:
    return StlLine(
        transaction_id=transaction_id,
        event=event,
        initiated_at=initiated_at,
        completed_at=completed_at,
        direction=direction,  # type: ignore[arg-type]
        gross_minor=gross_minor,
        currency=currency,
        fee_minor=fee_minor,
        raw_override=raw_override,
    )


def _parse_rows(data: bytes) -> list[list[str]]:
    text = data.decode("utf-8")
    return list(csv.reader(io.StringIO(text)))


def test_sb_has_21_fields() -> None:
    assert len(SB_FIELDS) == 21
    assert SB_FIELDS[0] == "transaction_id"
    assert SB_FIELDS[-1] == "credit_term"

    rows = _parse_rows(render_stl(date(2026, 1, 5), 1, [_line()]))
    ch_rows = [r for r in rows if r[0] == "CH"]
    sb_rows = [r for r in rows if r[0] == "SB"]
    assert len(ch_rows) == 1
    assert tuple(ch_rows[0][1:]) == SB_FIELDS
    assert len(sb_rows) == 1
    assert len(sb_rows[0][1:]) == 21


def test_record_order() -> None:
    lines = [
        _line("txn_1", gross_minor=50_000, fee_minor=1_500),
        _line("txn_2", gross_minor=75_000, fee_minor=2_000),
    ]
    rows = _parse_rows(render_stl(date(2026, 1, 5), 1, lines))
    record_types = [r[0] for r in rows]
    assert record_types == ["RH", "FH", "SH", "CH", "SB", "SB", "SF", "SC", "RF", "RC", "FF"]


def test_footer_totals_match_body() -> None:
    lines = [
        _line("txn_cr_1", event="payment", direction="CR", gross_minor=100_000, fee_minor=2_100),
        _line("txn_cr_2", event="payment", direction="CR", gross_minor=250_000, fee_minor=5_250),
        _line("txn_dr_payout", event="payout", direction="DR", gross_minor=342_650, fee_minor=0),
    ]
    rows = _parse_rows(render_stl(date(2026, 1, 5), 1, lines))
    by_type = {r[0]: r for r in rows if r[0] in {"SF", "SC", "RF", "RC", "FF"}}
    assert by_type["SF"] == ["SF", "350000", "342650", "7350"]
    assert by_type["RF"] == ["RF", "350000", "342650", "7350"]
    assert by_type["SC"] == ["SC", "3"]
    assert by_type["RC"] == ["RC", "3"]
    assert by_type["FF"] == ["FF", "3"]


def test_amounts_are_unsigned_minor() -> None:
    lines = [
        _line("txn_cr", event="payment", direction="CR", gross_minor=125_000, fee_minor=3_000),
        _line("txn_dr", event="payout", direction="DR", gross_minor=122_000, fee_minor=0),
    ]
    rows = _parse_rows(render_stl(date(2026, 1, 5), 1, lines))
    sb_rows = [r for r in rows if r[0] == "SB"]
    idx_dir = 1 + SB_FIELDS.index("transaction_debit_or_credit")
    idx_gross = 1 + SB_FIELDS.index("gross_transaction_amount")
    idx_fee = 1 + SB_FIELDS.index("fee_amount")
    idx_code = 1 + SB_FIELDS.index("transaction_event_code")

    assert sb_rows[0][idx_dir] == "CR"
    assert sb_rows[0][idx_gross] == "125000"
    assert sb_rows[0][idx_fee] == "3000"
    assert sb_rows[0][idx_code] == EVENT_CODES["payment"]

    assert sb_rows[1][idx_dir] == "DR"
    assert sb_rows[1][idx_gross] == "122000"
    assert sb_rows[1][idx_fee] == "0"
    assert sb_rows[1][idx_code] == EVENT_CODES["payout"]

    for row in sb_rows:
        assert not row[idx_gross].startswith("-")
        assert not row[idx_fee].startswith("-")


def test_truncated_file_footer_disagrees_with_body() -> None:
    lines = [
        _line("txn_1", direction="CR", gross_minor=10_000, fee_minor=200),
        _line("txn_2", direction="CR", gross_minor=20_000, fee_minor=400),
        _line("txn_3", direction="CR", gross_minor=30_000, fee_minor=600),
    ]
    rows = _parse_rows(render_stl(date(2026, 1, 5), 1, lines, truncate_after=1))
    sb_rows = [r for r in rows if r[0] == "SB"]
    assert len(sb_rows) == 1
    assert sb_rows[0][1] == "txn_1"

    by_type = {r[0]: r for r in rows if r[0] in {"SF", "SC", "RF", "RC", "FF"}}
    assert by_type["SF"] == ["SF", "60000", "0", "1200"]
    assert by_type["RF"] == ["RF", "60000", "0", "1200"]
    assert by_type["SC"] == ["SC", "3"]
    assert by_type["RC"] == ["RC", "3"]
    assert by_type["FF"] == ["FF", "3"]


def test_malformed_line_counts_but_not_summed() -> None:
    bad_raw = '"SB","txn_bad","only","five","fields"'
    lines = [
        _line("txn_ok_1", direction="CR", gross_minor=40_000, fee_minor=1_000),
        _line("txn_bad", direction="CR", gross_minor=999_999, fee_minor=9_999, raw_override=bad_raw),
        _line("txn_ok_2", event="payout", direction="DR", gross_minor=39_000, fee_minor=0),
    ]
    raw_bytes = render_stl(date(2026, 1, 5), 1, lines)
    text_lines = raw_bytes.decode("utf-8").splitlines()
    assert bad_raw in text_lines

    rows = _parse_rows(raw_bytes)
    sb_rows = [r for r in rows if r[0] == "SB"]
    assert len(sb_rows) == 3

    by_type = {r[0]: r for r in rows if r[0] in {"SF", "SC", "RF", "RC", "FF"}}
    assert by_type["SF"] == ["SF", "40000", "39000", "1000"]
    assert by_type["RF"] == ["RF", "40000", "39000", "1000"]
    assert by_type["SC"] == ["SC", "3"]
    assert by_type["RC"] == ["RC", "3"]
    assert by_type["FF"] == ["FF", "3"]


def test_file_name_part_two() -> None:
    assert stl_file_name(date(2026, 1, 5), 2) == "STL-20260105.02.002.CSV"
    assert stl_file_name(date(2026, 1, 5), 1) == "STL-20260105.01.002.CSV"


def test_same_input_same_bytes() -> None:
    lines = [
        _line("txn_a", gross_minor=15_000, fee_minor=350),
        _line("txn_b", event="payout", direction="DR", gross_minor=14_650, fee_minor=0),
    ]
    first = render_stl(date(2026, 1, 5), 1, lines)
    second = render_stl(date(2026, 1, 5), 1, lines)
    assert first == second


def test_text_fields_quoted_and_lf_line_endings() -> None:
    data = render_stl(date(2026, 1, 5), 1, [_line("txn_utf8_é", gross_minor=50_000, fee_minor=1_200)])
    assert b"\r\n" not in data
    text = data.decode("utf-8")
    assert text.endswith("\n")
    lines = text.splitlines()
    # Header records start with quoted text code
    assert lines[0].startswith('"RH",')
    assert lines[3].startswith('"CH","transaction_id",')
    # SB text fields quoted, integer amounts unquoted
    sb_line = lines[4]
    assert sb_line.startswith('"SB","txn_utf8_é",')
    assert ',50000,"VND",' in sb_line
    assert ',1200,"VND",' in sb_line
    # Footer totals and counts are unquoted integers
    assert lines[5] == '"SF",50000,0,1200'
    assert lines[6] == '"SC",1'
    assert lines[9] == '"FF",1'


def test_timestamps_converted_to_iso8601_utc() -> None:
    vn_dt = datetime(2026, 1, 5, 1, 30, tzinfo=VN_TZ)
    utc_dt = vn_dt + timedelta(minutes=5)
    rows = _parse_rows(render_stl(date(2026, 1, 5), 1, [_line(initiated_at=vn_dt, completed_at=utc_dt)]))
    sb = next(r for r in rows if r[0] == "SB")
    idx_init = 1 + SB_FIELDS.index("transaction_initiation_date")
    idx_comp = 1 + SB_FIELDS.index("transaction_completion_date")
    assert datetime.fromisoformat(sb[idx_init]) == vn_dt.astimezone(timezone.utc)
    assert datetime.fromisoformat(sb[idx_comp]) == utc_dt.astimezone(timezone.utc)
    assert sb[idx_init].endswith("Z") or sb[idx_init].endswith("+00:00")


def test_empty_lines_renders_zero_footers() -> None:
    rows = _parse_rows(render_stl(date(2026, 1, 5), 1, []))
    assert [r[0] for r in rows] == ["RH", "FH", "SH", "CH", "SF", "SC", "RF", "RC", "FF"]
    by_type = {r[0]: r for r in rows}
    assert by_type["SF"] == ["SF", "0", "0", "0"]
    assert by_type["SC"] == ["SC", "0"]
    assert by_type["FF"] == ["FF", "0"]


def test_invalid_inputs_rejected() -> None:
    with pytest.raises(ValueError):
        stl_file_name(date(2026, 1, 5), 0)
    with pytest.raises(ValueError):
        stl_file_name(date(2026, 1, 5), 100)
    with pytest.raises(ValueError):
        render_stl(date(2026, 1, 5), 1, [_line(gross_minor=-1)])
    with pytest.raises(ValueError):
        render_stl(date(2026, 1, 5), 1, [_line(fee_minor=-1)])
    with pytest.raises(ValueError):
        render_stl(date(2026, 1, 5), 1, [_line(initiated_at=datetime(2026, 1, 5, 1, 0))])
    with pytest.raises(ValueError):
        render_stl(date(2026, 1, 5), 1, [_line(event="unknown")])
    with pytest.raises(ValueError):
        render_stl(date(2026, 1, 5), 1, [_line()], truncate_after=-1)
    with pytest.raises(ValueError):
        render_stl(date(2026, 1, 5), 1, [_line(raw_override='"SB","a"\n"SB","b"')])
