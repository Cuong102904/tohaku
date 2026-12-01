from __future__ import annotations

import csv
import io
from pathlib import Path

import pytest

from tohaku_lake.landing import ParsedFile, RejectedFile, SbRow, parse_ibis

FIXTURES_DIR = Path(__file__).parent / "fixtures" / "landing"


def _make_stl(
    sb_raw_lines: list[str],
    *,
    sf: tuple[int | str, int | str, int | str] = (0, 0, 0),
    sc: int | str = 0,
    rf: tuple[int | str, int | str, int | str] = (0, 0, 0),
    rc: int | str = 0,
    ff: int | str = 0,
    include_ff: bool = True,
    newline: str = "\n",
    bom: bool = False,
) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_NONNUMERIC, lineterminator=newline)
    writer.writerow(["RH", "2026-04-01", "ibis", "STL", "002"])
    writer.writerow(["FH", "STL-20260401.01.002.CSV", "01", "2026-04-01"])
    writer.writerow(["SH", "2026-04-01", "01"])
    writer.writerow(
        [
            "CH",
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
        ]
    )
    for raw in sb_raw_lines:
        buf.write(raw + newline)
    writer.writerow(["SF", *sf])
    writer.writerow(["SC", sc])
    writer.writerow(["RF", *rf])
    writer.writerow(["RC", rc])
    if include_ff:
        writer.writerow(["FF", ff])
    text = ("\ufeff" if bom else "") + buf.getvalue()
    return text.encode("utf-8")


def _valid_sb_line(
    tx_id: str = "tx_1",
    *,
    direction: str = "CR",
    gross: str = "10000",
    fee: str = "200",
) -> str:
    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_NONNUMERIC, lineterminator="")
    writer.writerow(
        [
            "SB",
            tx_id,
            "",
            "",
            "",
            "I0001",
            "2026-03-29T03:00:00Z",
            "2026-03-29T03:00:00Z",
            direction,
            gross,
            "VND",
            "DR",
            fee,
            "VND",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
        ]
    )
    return buf.getvalue()


def test_valid_file() -> None:
    path = FIXTURES_DIR / "STL-20260401.01.002.CSV"
    parsed = parse_ibis(path.name, path.read_bytes())

    assert isinstance(parsed, ParsedFile)
    assert parsed.connector == "ibis"
    assert parsed.batch_id == "20260401"
    assert parsed.part == 1
    assert parsed.bad_row_count == 0
    assert len(parsed.sb_rows) == 3
    first = parsed.sb_rows[0]
    assert isinstance(first, SbRow)
    assert first.line_no == 5
    assert len(first.fields) == 21
    assert first.fields[0] == "ibis_tx_001"
    assert first.fields[7] == "CR"
    assert first.fields[8] == "150000"
    assert first.fields[11] == "2700"
    assert parsed.sb_rows[2].line_no == 7
    assert parsed.sb_rows[2].fields[7] == "DR"


@pytest.mark.parametrize(
    ("sc", "rc", "ff"),
    [
        (2, 1, 1),
        (1, 2, 1),
        (1, 1, 2),
        ("abc", 1, 1),
    ],
)
def test_footer_count_mismatch_rejected(sc: int | str, rc: int | str, ff: int | str) -> None:
    data = _make_stl(
        [_valid_sb_line()],
        sf=(10000, 0, 200),
        rf=(10000, 0, 200),
        sc=sc,
        rc=rc,
        ff=ff,
    )
    with pytest.raises(RejectedFile) as exc_info:
        parse_ibis("STL-20260401.01.002.CSV", data)
    assert exc_info.value.reason == "footer_mismatch"


@pytest.mark.parametrize(
    ("sf", "rf"),
    [
        ((9999, 0, 200), (10000, 0, 200)),
        ((10000, 1, 200), (10000, 0, 200)),
        ((10000, 0, 201), (10000, 0, 200)),
        ((10000, 0, 200), (9999, 0, 200)),
        ((10000, 0, 200), (10000, 1, 200)),
        ((10000, 0, 200), (10000, 0, 201)),
        (("bad", 0, 200), (10000, 0, 200)),
    ],
)
def test_footer_total_mismatch_rejected(
    sf: tuple[int | str, int | str, int | str],
    rf: tuple[int | str, int | str, int | str],
) -> None:
    data = _make_stl(
        [_valid_sb_line()],
        sf=sf,
        rf=rf,
        sc=1,
        rc=1,
        ff=1,
    )
    with pytest.raises(RejectedFile) as exc_info:
        parse_ibis("STL-20260401.01.002.CSV", data)
    assert exc_info.value.reason == "footer_mismatch"


def test_missing_ff_rejected() -> None:
    data = _make_stl(
        [_valid_sb_line()],
        sf=(10000, 0, 200),
        rf=(10000, 0, 200),
        sc=1,
        rc=1,
        ff=1,
        include_ff=False,
    )
    with pytest.raises(RejectedFile) as exc_info:
        parse_ibis("STL-20260401.01.002.CSV", data)
    assert exc_info.value.reason == "bad_structure"


def test_trailing_record_after_ff_rejected() -> None:
    data = (
        _make_stl(
            [_valid_sb_line()],
            sf=(10000, 0, 200),
            rf=(10000, 0, 200),
            sc=1,
            rc=1,
            ff=1,
        )
        + b'"SB","extra"\n'
    )
    with pytest.raises(RejectedFile) as exc_info:
        parse_ibis("STL-20260401.01.002.CSV", data)
    assert exc_info.value.reason == "bad_structure"


def test_wrong_record_order_rejected() -> None:
    bad = (
        b'"RH","2026-04-01","ibis","STL","002"\n'
        b'"SH","2026-04-01","01"\n'
        b'"FH","STL-20260401.01.002.CSV","01","2026-04-01"\n'
        b'"CH","transaction_id"\n'
        b'"SF",0,0,0\n"SC",0\n"RF",0,0,0\n"RC",0\n"FF",0\n'
    )
    with pytest.raises(RejectedFile) as exc_info:
        parse_ibis("STL-20260401.01.002.CSV", bad)
    assert exc_info.value.reason == "bad_structure"


def test_21_fields_ok_20_kept_as_bad_row() -> None:
    good = _valid_sb_line("tx_good", gross="50000", fee="900")
    short_20 = '"SB","tx_20"' + ',""' * 19
    long_22 = good + ',"extra"'
    data = _make_stl(
        [good, short_20, long_22],
        sf=(50000, 0, 900),
        rf=(50000, 0, 900),
        sc=3,
        rc=3,
        ff=3,
    )
    parsed = parse_ibis("STL-20260401.01.002.CSV", data)
    assert parsed.bad_row_count == 2
    assert len(parsed.sb_rows) == 3
    assert len(parsed.sb_rows[0].fields) == 21
    assert len(parsed.sb_rows[1].fields) == 20
    assert len(parsed.sb_rows[2].fields) == 22


@pytest.mark.parametrize(
    ("direction", "gross", "fee"),
    [
        ("CR", "NOT_A_NUMBER", "100"),
        ("CR", "-500", "100"),
        ("CR", "+500", "100"),
        ("CR", "12.34", "100"),
        ("CR", " 500", "100"),
        ("CR", "1000", "-10"),
        ("CR", "1000", "bad_fee"),
        ("XX", "1000", "100"),
        ("CR", "²", "100"),
    ],
)
def test_non_numeric_amount_kept_as_bad_row_rest_loaded(
    direction: str, gross: str, fee: str
) -> None:
    good = _valid_sb_line("tx_good", gross="25000", fee="400")
    bad = _valid_sb_line("tx_bad", direction=direction, gross=gross, fee=fee)
    data = _make_stl(
        [good, bad],
        sf=(25000, 0, 400),
        rf=(25000, 0, 400),
        sc=2,
        rc=2,
        ff=2,
    )
    parsed = parse_ibis("STL-20260401.01.002.CSV", data)
    assert parsed.bad_row_count == 1
    assert len(parsed.sb_rows) == 2
    assert parsed.sb_rows[0].fields[0] == "tx_good"
    assert parsed.sb_rows[1].fields[0] == "tx_bad"


def test_bad_row_kept_verbatim() -> None:
    path = FIXTURES_DIR / "STL-20260403.01.002.CSV"
    parsed = parse_ibis(path.name, path.read_bytes())

    assert parsed.bad_row_count == 2
    assert len(parsed.sb_rows) == 4
    assert parsed.sb_rows[1].line_no == 6
    assert parsed.sb_rows[1].raw_line == '"SB","malformed_short","only_three_fields"'
    assert parsed.sb_rows[1].fields == ("malformed_short", "only_three_fields")
    assert parsed.sb_rows[2].line_no == 7
    assert '"NOT_A_NUMBER"' in parsed.sb_rows[2].raw_line

    # Also verify malformed CSV SB lines (unclosed quote / mid-field quote) are captured verbatim
    malformed_csv_unclosed = '"SB","tx_broken_quote'
    malformed_csv_midquote = '"SB","tx_"bad","field2"'
    good = _valid_sb_line("tx_ok", gross="1000", fee="20")
    data = _make_stl(
        [malformed_csv_unclosed, malformed_csv_midquote, good],
        sf=(1000, 0, 20),
        rf=(1000, 0, 20),
        sc=3,
        rc=3,
        ff=3,
    )
    parsed_csv = parse_ibis("STL-20260401.01.002.CSV", data)
    assert parsed_csv.bad_row_count == 2
    assert len(parsed_csv.sb_rows) == 3
    assert parsed_csv.sb_rows[0] == SbRow(line_no=5, raw_line=malformed_csv_unclosed, fields=())
    assert parsed_csv.sb_rows[1] == SbRow(line_no=6, raw_line=malformed_csv_midquote, fields=())
    assert parsed_csv.sb_rows[2].fields[0] == "tx_ok"


@pytest.mark.parametrize("payload", [b"", b"\xef\xbb\xbf", b"\n", b"\r\n", b"\n\n"])
def test_empty_file_rejected(payload: bytes) -> None:
    with pytest.raises(RejectedFile) as exc_info:
        parse_ibis("STL-20260401.01.002.CSV", payload)
    assert exc_info.value.reason == "bad_structure"


@pytest.mark.parametrize("section", ["header", "body", "footer", "footer_replace"])
def test_embedded_blank_line_rejected(section: str) -> None:
    base = _make_stl(
        [_valid_sb_line()],
        sf=(10000, 0, 200),
        rf=(10000, 0, 200),
        sc=1,
        rc=1,
        ff=1,
    ).decode("utf-8")
    lines = base.splitlines(keepends=True)
    if section == "footer_replace":
        lines[6] = "\n"
    else:
        insert_at = {"header": 2, "body": 4, "footer": 7}[section]
        lines.insert(insert_at, "\n")
    with pytest.raises(RejectedFile) as exc_info:
        parse_ibis("STL-20260401.01.002.CSV", "".join(lines).encode("utf-8"))
    assert exc_info.value.reason == "bad_structure"


def test_binary_garbage_rejected_bad_encoding() -> None:
    with pytest.raises(RejectedFile) as exc_info:
        parse_ibis("STL-20260401.01.002.CSV", b"\xff\xfe\x80\x81\x00\x99")
    assert exc_info.value.reason == "bad_encoding"


def test_header_only_file_loaded_with_zero_rows() -> None:
    path = FIXTURES_DIR / "STL-20260402.01.002.CSV"
    parsed = parse_ibis(path.name, path.read_bytes())

    assert parsed.connector == "ibis"
    assert parsed.batch_id == "20260402"
    assert parsed.part == 1
    assert parsed.sb_rows == ()
    assert parsed.bad_row_count == 0


def test_bom_and_crlf_accepted() -> None:
    sb = _valid_sb_line("tx_crlf", gross="5000", fee="100")
    data = _make_stl(
        [sb],
        sf=(5000, 0, 100),
        rf=(5000, 0, 100),
        sc=1,
        rc=1,
        ff=1,
        newline="\r\n",
        bom=True,
    )
    parsed = parse_ibis("STL-20260401.01.002.CSV", data)
    assert parsed.bad_row_count == 0
    assert len(parsed.sb_rows) == 1
    assert parsed.sb_rows[0].raw_line == sb
    assert "\r" not in parsed.sb_rows[0].raw_line
    assert "\n" not in parsed.sb_rows[0].raw_line


def test_part_two_same_batch() -> None:
    path = FIXTURES_DIR / "STL-20260401.02.002.CSV"
    parsed = parse_ibis(path.name, path.read_bytes())

    assert parsed.connector == "ibis"
    assert parsed.batch_id == "20260401"
    assert parsed.part == 2
    assert parsed.bad_row_count == 0
    assert len(parsed.sb_rows) == 2
    assert parsed.sb_rows[0].fields[0] == "ibis_tx_003"


@pytest.mark.parametrize(
    "bad_name",
    [
        "STL-20260401.00.002.CSV",
        "STL-20260401.01.001.CSV",
        "STL-20260401.01.002.csv",
        "stl-20260401.01.002.CSV",
        "STL-20260230.01.002.CSV",
        "STL-20260401.1.002.CSV",
        "STL-20260401.01.002.CSV\n",
        "other.csv",
    ],
)
def test_bad_filename_rejected(bad_name: str) -> None:
    with pytest.raises(RejectedFile) as exc_info:
        parse_ibis(bad_name, b"")
    assert exc_info.value.reason == "bad_name"
