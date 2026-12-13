from __future__ import annotations

from pathlib import Path

import pytest

from tohaku_lake.landing import RejectedFile, parse_reference

FIXTURES_DIR = Path(__file__).parent / "fixtures" / "landing"


def test_reference_connector_cost_valid() -> None:
    data = (FIXTURES_DIR / "connector_cost_20260401.csv").read_bytes()
    rows = parse_reference("connector_cost", data)

    assert len(rows) == 2
    assert rows[0] == {
        "connector": "ibis",
        "card_scheme": "Visa",
        "region_type": "",
        "card_funding": "",
        "pricing_model": "BLENDED",
        "expected_fee_pct": "1.8500",
        "interchange_pct": "",
        "scheme_fee_pct": "",
        "markup_pct": "",
        "expected_fixed_fee_minor": "0",
        "fx_fee_pct": "0",
        "chargeback_fee_minor": "0",
        "currency": "VND",
        "settlement_delay_days": "3",
        "new_merchant_delay_days": "7",
        "day_cutoff_tz": "Asia/Ho_Chi_Minh",
        "effective_from": "2026-01-01",
        "effective_to": "2026-04-01",
        "data_origin": "reference_pattern",
    }
    assert rows[1]["effective_to"] == ""


def test_reference_business_calendar_valid() -> None:
    data = (FIXTURES_DIR / "business_calendar_20260401.csv").read_bytes()
    rows = parse_reference("business_calendar", data)

    assert rows == [
        {
            "date": "2026-04-29",
            "is_business_day": "true",
            "holiday_name": "",
            "data_origin": "simulated",
        },
        {
            "date": "2026-04-30",
            "is_business_day": "false",
            "holiday_name": "Reunification Day",
            "data_origin": "simulated",
        },
    ]


@pytest.mark.parametrize(
    ("kind", "payload"),
    [
        ("connector_cost", b""),
        ("connector_cost", b"\xef\xbb\xbf"),
        ("business_calendar", b""),
        ("business_calendar", b"date,is_business_day,holiday_name\n"),
        ("business_calendar", b"date,is_business_day,holiday_name,origin\n"),
        (
            "connector_cost",
            b"connector,card_scheme,region_type,card_funding,expected_fee_pct,expected_fixed_fee_minor,currency,settlement_delay_days,effective_from,effective_to\n",
        ),
        (
            "connector_cost",
            b"connector,card_scheme,region_type,card_funding,expected_fee_pct,expected_fixed_fee_minor,currency,settlement_delay_days,effective_from,effective_to,extra_col,data_origin\n",
        ),
        # v1 header (spec 2026-12-10 Lát A §3.3): rejected once v2 is the contract.
        (
            "connector_cost",
            b"connector,card_scheme,region_type,card_funding,expected_fee_pct,expected_fixed_fee_minor,currency,settlement_delay_days,effective_from,effective_to,data_origin\n",
        ),
    ],
)
def test_reference_bad_header_rejected(kind: str, payload: bytes) -> None:
    with pytest.raises(RejectedFile) as exc_info:
        parse_reference(kind, payload)  # type: ignore[arg-type]
    assert exc_info.value.reason == "bad_header"


def test_reference_bad_encoding_rejected() -> None:
    with pytest.raises(RejectedFile) as exc_info:
        parse_reference("business_calendar", b"\xff\xfe\x80\x81")
    assert exc_info.value.reason == "bad_encoding"


def test_reference_source3_kinds_valid() -> None:
    fx = parse_reference(
        "fx_rate",
        b"rate_date,base_currency,quote_currency,rate,source,data_origin\n"
        b"2025-10-01,USD,VND,26226.0000,vcb_transfer,real\n",
    )
    assert fx[0]["rate"] == "26226.0000"

    mcc = parse_reference(
        "mcc",
        b"mcc,description,mcc_group,data_origin\n0742,Veterinary Services,other,real\n",
    )
    assert mcc[0]["mcc"] == "0742"

    prof = parse_reference(
        "merchant_profile",
        b"merchant_id,display_name,mcc,segment,onboarded_on,is_test,effective_from,effective_to,data_origin\n"
        b"merchant_1,Tohaku 1,5399,large,2025-10-01,false,2025-09-30,,simulated\n",
    )
    assert prof[0]["effective_to"] == ""

    pricing = parse_reference(
        "merchant_pricing",
        b"merchant_id,card_scheme,region_type,card_funding,pricing_model,blended_pct,fixed_fee_minor,currency,fx_surcharge_pct,chargeback_fee_minor,refund_mdr_returned,effective_from,effective_to,data_origin\n"
        b"merchant_1,Visa,DOMESTIC,,BLENDED,2.2500,1500,VND,1.0000,375000,false,2025-09-30,,reference_pattern\n",
    )
    assert pricing[0]["blended_pct"] == "2.2500"


def test_reference_bom_and_crlf_accepted() -> None:
    raw = (
        "\ufeffdate,is_business_day,holiday_name,data_origin\r\n"
        "2026-05-01,false,Labor Day,simulated\r\n"
    ).encode()
    rows = parse_reference("business_calendar", raw)
    assert rows == [
        {
            "date": "2026-05-01",
            "is_business_day": "false",
            "holiday_name": "Labor Day",
            "data_origin": "simulated",
        }
    ]


def test_reference_header_only_returns_empty() -> None:
    raw = b"date,is_business_day,holiday_name,data_origin\n"
    assert parse_reference("business_calendar", raw) == []


def test_reference_row_column_count_mismatch_rejected() -> None:
    raw = b"date,is_business_day,holiday_name,data_origin\n2026-05-01,false\n"
    with pytest.raises(RejectedFile) as exc_info:
        parse_reference("business_calendar", raw)
    assert exc_info.value.reason == "bad_structure"


def test_reference_unclosed_trailing_quote_rejected() -> None:
    raw = b'date,is_business_day,holiday_name,data_origin\n2026-05-01,false,"Labor Day,simulated\n'
    with pytest.raises(RejectedFile) as exc_info:
        parse_reference("business_calendar", raw)
    assert exc_info.value.reason == "bad_structure"
