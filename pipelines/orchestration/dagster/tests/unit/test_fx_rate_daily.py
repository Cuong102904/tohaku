from __future__ import annotations

import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from tohaku_lake.landing.fx_rate_daily import fetch_daily_fx_rate, write_daily_fx_csv


def test_vcb_success_and_stale_detection(tmp_path: Path) -> None:
    def ok_vcb(day: date) -> bytes:
        return json.dumps(
            {
                "Date": f"{day.isoformat()}T00:00:00",
                "Data": [{"currencyCode": "USD", "transfer": "26226.00"}],
            }
        ).encode("utf-8")

    res = fetch_daily_fx_rate(
        date(2026, 12, 3),
        tmp_path,
        vcb_fetch=ok_vcb,
        er_api_fetch=lambda: b"{}",
    )
    assert res.source == "vcb_transfer"
    assert res.data_origin == "real"
    assert res.rate == Decimal("26226.0000")
    assert not res.stale

    def stale_vcb(_day: date) -> bytes:
        return json.dumps(
            {
                "Date": "2026-11-30T00:00:00",
                "Data": [{"currencyCode": "USD", "transfer": "26100.00"}],
            }
        ).encode("utf-8")

    res_stale = fetch_daily_fx_rate(
        date(2026, 12, 3),
        tmp_path,
        vcb_fetch=stale_vcb,
        er_api_fetch=lambda: b"{}",
    )
    assert res_stale.source == "vcb_transfer"
    assert res_stale.stale


def test_er_api_fallback_checks_date_match_and_falls_back_to_carry_forward(tmp_path: Path) -> None:
    target = date(2026, 12, 3)
    # 2026-12-03 00:02:31 UTC = 2026-12-03 07:02:31 VN
    matching_ts = int(datetime(2026, 12, 3, 0, 2, 31, tzinfo=UTC).timestamp())

    def fail_vcb(_day: date) -> bytes:
        raise TimeoutError("vcb timeout")

    def ok_er() -> bytes:
        return json.dumps(
            {
                "result": "success",
                "time_last_update_unix": matching_ts,
                "rates": {"VND": 26350.5},
            }
        ).encode("utf-8")

    res = fetch_daily_fx_rate(target, tmp_path, vcb_fetch=fail_vcb, er_api_fetch=ok_er)
    assert res.source == "open_er_api_fallback"
    assert res.data_origin == "real_midmarket"
    assert res.rate == Decimal("26350.5000")

    # Mismatched date in er_api -> rejected -> carry_forward from valid CSV (skipping corrupt file)
    stale_ts = int(datetime(2026, 12, 1, 0, 2, 31, tzinfo=UTC).timestamp())
    (tmp_path / "fx_rate_corrupt.csv").write_bytes(b"bad,header\n1,2\n")
    (tmp_path / "fx_rate_20261202.csv").write_bytes(
        b"rate_date,base_currency,quote_currency,rate,source,data_origin\n"
        b"2026-12-02,USD,VND,26210.0000,vcb_transfer,real\n"
        b"2026-12-05,USD,VND,26999.0000,vcb_transfer,real\n"
    )

    res_cf = fetch_daily_fx_rate(
        target,
        tmp_path,
        vcb_fetch=fail_vcb,
        er_api_fetch=lambda: json.dumps(
            {
                "result": "success",
                "time_last_update_unix": stale_ts,
                "rates": {"VND": 26350.5},
            }
        ).encode("utf-8"),
    )
    assert res_cf.source == "carry_forward"
    assert res_cf.data_origin == "carried_forward"
    assert res_cf.rate == Decimal("26210.0000")

    out = write_daily_fx_csv(tmp_path, res_cf, datetime(2026, 12, 3, 10, 30, tzinfo=UTC))
    assert out.name == "fx_rate_20261203.csv"
    assert out.is_file()


def test_cold_start_without_any_rate_raises(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="no prior valid fx_rate"):
        fetch_daily_fx_rate(
            date(2026, 12, 3),
            tmp_path,
            vcb_fetch=lambda _: (_ for _ in ()).throw(RuntimeError("down")),
            er_api_fetch=lambda: (_ for _ in ()).throw(RuntimeError("down")),
        )
