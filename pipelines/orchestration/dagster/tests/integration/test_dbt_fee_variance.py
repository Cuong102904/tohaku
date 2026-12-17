"""Integration tests for ``marts.fee_variance`` (D4 ``double_fee``, ``downgrade``, ``other``,
``gross_mismatch``, threshold) and D5 pre/post ``2026-01-01`` margin behavior.

Follows the ``recon_env`` Lake fixture conventions (``test_dbt_recon.py``, ``test_dbt_fee.py``) so
it runs cleanly inside ``lake-integration.yml``.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from test_dbt_fee import (
    _COST_HEADER,
    _build,
    _fx_row,
    _insert_attempt_ext,
    _pricing_row,
    _real,
    _rows,
    _seed_fx,
    _seed_pricing,
    _seed_profiles,
)
from test_dbt_recon import (  # noqa: F401  (recon_env is a pytest fixture)
    _KESTREL_HEADER,
    SETTINGS,
    _dbt,
    _default_calendar_csv,
    _ingest_stl,
    _sb_line,
    _write_file,
    recon_env,
)

from tohaku_lake.landing.ingest import ingest_file

pytestmark = pytest.mark.lake

_T0 = datetime(2025, 12, 15, 0, 0, tzinfo=UTC)
_D5 = "merchant_1720000002"

_VARIANCE_COLS = (
    "connector, connector_transaction_id, currency, fee_currency, expected_cost_minor, "
    "file_cost_minor, variance_minor, variance_reason, gross_mismatch, diff_type, include_in_total"
)


def _seed_calendar_and_cost(
    catalog,
    lake,
    root: Path,
    cost_rows: list[str],
    *,
    delivered_at: datetime = _T0,
    cal_start: date = date(2025, 12, 15),
    cal_end: date = date(2026, 7, 15),
) -> None:
    ing_at = delivered_at + timedelta(minutes=1)
    cost_path = _write_file(
        root / "reference" / "connector_cost" / "connector_cost_20251215.csv",
        (_COST_HEADER + "\n".join(cost_rows) + "\n").encode("utf-8"),
        delivered_at,
    )
    cal_path = _write_file(
        root / "reference" / "business_calendar" / "business_calendar_20251215.csv",
        _default_calendar_csv(start=cal_start, end=cal_end),
        delivered_at,
    )
    assert ingest_file(catalog, lake.raw_namespace, root, cost_path, ing_at).status == "loaded"
    assert ingest_file(catalog, lake.raw_namespace, root, cal_path, ing_at).status == "loaded"


def _kestrel_line(
    typ: str,
    ref: str,
    *,
    gross: str,
    cur: str = "VND",
    rate: str = "",
    ic: str = "",
    sch: str = "",
    mk: str = "",
    created_at: str = "2026-06-18T03:00:00Z",
    merchant_id: str = "m_1",
) -> str:
    fields = [
        "KestrelPSP",
        merchant_id,
        f"psp_{ref}",
        "",
        "visa",
        created_at,
        typ,
        ref,
        cur,
        "",
        gross,
        rate,
        "VND",
        "",
        "0",
        "",
        mk,
        sch,
        ic,
        "",
        "",
        "7",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
    ]
    return ",".join(fields)


def _ingest_kestrel_file(
    catalog,
    lake,
    root: Path,
    rows: list[str],
    *,
    settlement_date: date,
    delivered_at: datetime,
    part: int = 1,
) -> None:
    name = f"settlement_detail_report_{settlement_date.isoformat()}_part{part}.csv"
    path = _write_file(
        root / "kestrel" / name,
        ("\n".join([_KESTREL_HEADER, *rows]) + "\n").encode("utf-8"),
        delivered_at,
    )
    res = ingest_file(catalog, lake.raw_namespace, root, path, delivered_at + timedelta(minutes=1))
    assert res.status == "loaded", res


def _kestrel_icpp_costs() -> list[str]:
    return [
        "kestrel,Visa,,,IC_PLUS_PLUS,2.0200,1.5500,0.1200,0.3500,0,0,0,VND,1,7,"
        "Asia/Ho_Chi_Minh,2025-10-01,,simulated",
        "kestrel,Visa,,,IC_PLUS_PLUS,2.9200,1.5500,0.9700,0.4000,0,0.5000,1000,USD,1,7,"
        "Asia/Ho_Chi_Minh,2025-10-01,,simulated",
    ]


def test_double_fee_kestrel_vnd_and_usd_and_non_2x_other(recon_env) -> None:  # noqa: F811
    """D4: 2x file fee on Kestrel VND and Kestrel USD (fee_currency=VND) -> double_fee; non-2x -> other."""
    lake, catalog, root, target = recon_env
    _seed_calendar_and_cost(catalog, lake, root, _kestrel_icpp_costs())
    _seed_profiles(catalog, lake, root, _T0, [_real("m_1")])
    _seed_pricing(
        catalog,
        lake,
        root,
        _T0,
        [
            _pricing_row("m_1", region="DOMESTIC", currency="VND", pct="2.6000", fixed=1500),
            _pricing_row(
                "m_1",
                region="INTERNATIONAL",
                currency="USD",
                pct="3.2500",
                fixed=30,
                fx_surcharge="1.0000",
            ),
        ],
    )
    # VCB rate 25252.5253 * (1 - 0.01) = 25000.0000 (the Kestrel file rate without fx_diff)
    _seed_fx(catalog, lake, root, _T0, [_fx_row("2026-06-18", "25252.5253")])

    at = datetime(2026, 6, 18, 3, 0, tzinfo=UTC)
    for lsn, (ref, amt, ccy, country) in enumerate(
        [
            ("d4_vnd", 1_000_000, "VND", "VN"),
            ("d4_usd", 10_000, "USD", "US"),
            ("k_non2x", 1_000_000, "VND", "VN"),
            ("k_fx_only", 10_000, "USD", "US"),
        ],
        start=1,
    ):
        _insert_attempt_ext(
            lake,
            attempt_id=f"att_{ref}",
            connector_transaction_id=ref,
            amount=amt,
            currency=ccy,
            connector="kestrel",
            payment_method_data=country,
            modified_at_utc=at,
            source_lsn=lsn,
        )

    _ingest_kestrel_file(
        catalog,
        lake,
        root,
        [
            # VND expected: 20,200 = 15,500 + 1,200 + 3,500 -> D4 2x = 40,400
            _kestrel_line("Settled", "d4_vnd", gross="1000000", ic="31000", sch="2400", mk="7000"),
            # USD expected at rate 25000: 85,500 VND = 38,750 + 24,250 + 22,500 -> D4 2x = 171,000 VND
            _kestrel_line(
                "Settled",
                "d4_usd",
                gross="10000",
                cur="USD",
                rate="25000.0000",
                ic="77500",
                sch="48500",
                mk="45000",
            ),
            # Non-2x fee_diff (expected 20,200, file 30,200) -> 'other'
            _kestrel_line(
                "Settled", "k_non2x", gross="1000000", ic="15500", sch="1200", mk="13500"
            ),
            # Pure fx_diff (rate 24000, self-consistent fee 82,080 = 37,200 + 23,280 + 21,600) -> excluded
            _kestrel_line(
                "Settled",
                "k_fx_only",
                gross="10000",
                cur="USD",
                rate="24000.0000",
                ic="37200",
                sch="23280",
                mk="21600",
            ),
        ],
        settlement_date=date(2026, 6, 19),
        delivered_at=datetime(2026, 6, 18, 23, 0, tzinfo=UTC),
    )

    state = _build(lake, target, "2026-06-20")
    first = _rows(lake, _VARIANCE_COLS, "fee_variance")
    assert first == [
        ("kestrel", "d4_usd", "USD", "VND", 85500, 171000, 85500, "double_fee", False, "fee", True),
        (
            "kestrel",
            "d4_vnd",
            "VND",
            "VND",
            20200,
            40400,
            20200,
            "double_fee",
            False,
            "fee",
            True,
        ),
        ("kestrel", "k_non2x", "VND", "VND", 20200, 30200, 10000, "other", False, "fee", True),
    ]

    # AGENTS.md rule 7: second consecutive run without new input produces zero changes.
    first_all = _rows(lake, "*", "fee_variance")
    _build(lake, target, "2026-06-20", prev=state)
    assert _rows(lake, "*", "fee_variance") == first_all

    _dbt(
        lake,
        target,
        "test",
        "--select",
        "tag:fee",
        variables={"as_of": "2026-06-20", "ci_guards": True},
    )


def test_downgrade_cdc_history_and_negative_controls(recon_env) -> None:  # noqa: F811
    """downgrade requires fee_downgrade in recon_internal (authorized + >48h charged + 1.5x IC)."""
    lake, catalog, root, target = recon_env
    _seed_calendar_and_cost(catalog, lake, root, _kestrel_icpp_costs())
    _seed_profiles(catalog, lake, root, _T0, [_real("m_1")])
    _seed_pricing(
        catalog,
        lake,
        root,
        _T0,
        [_pricing_row("m_1", region="DOMESTIC", currency="VND", pct="2.6000", fixed=1500)],
    )

    auth = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)
    lsn = 1
    for ref, hours in (("dg_ok", 50), ("dg_early", 10), ("dg_wrong_ic", 50)):
        _insert_attempt_ext(
            lake,
            attempt_id=f"att_{ref}",
            connector_transaction_id=ref,
            amount=1_000_000,
            status="authorized",
            connector="kestrel",
            modified_at_utc=auth,
            source_lsn=lsn,
        )
        _insert_attempt_ext(
            lake,
            attempt_id=f"att_{ref}",
            connector_transaction_id=ref,
            amount=1_000_000,
            status="charged",
            connector="kestrel",
            modified_at_utc=auth + timedelta(hours=hours),
            source_lsn=lsn + 1,
        )
        lsn += 2

    _ingest_kestrel_file(
        catalog,
        lake,
        root,
        [
            # Expected IC = 15,500; 1.5x IC = 23,250 -> total 27,950 (variance +7,750)
            _kestrel_line(
                "Settled",
                "dg_ok",
                created_at="2026-04-03T05:00:00Z",
                gross="1000000",
                ic="23250",
                sch="1200",
                mk="3500",
            ),
            # Capture within 48h -> recon_internal.diff_type = 'fee' -> variance_reason = 'other'
            _kestrel_line(
                "Settled",
                "dg_early",
                created_at="2026-04-01T13:00:00Z",
                gross="1000000",
                ic="23250",
                sch="1200",
                mk="3500",
            ),
            # Interchange != 1.5x -> recon_internal.diff_type = 'fee' -> variance_reason = 'other'
            _kestrel_line(
                "Settled",
                "dg_wrong_ic",
                created_at="2026-04-03T05:00:00Z",
                gross="1000000",
                ic="18000",
                sch="1200",
                mk="6750",
            ),
        ],
        settlement_date=date(2026, 4, 4),
        delivered_at=datetime(2026, 4, 3, 23, 0, tzinfo=UTC),
    )

    _build(lake, target, "2026-04-06")
    assert _rows(lake, _VARIANCE_COLS, "fee_variance") == [
        ("kestrel", "dg_early", "VND", "VND", 20200, 27950, 7750, "other", False, "fee", True),
        (
            "kestrel",
            "dg_ok",
            "VND",
            "VND",
            20200,
            27950,
            7750,
            "downgrade",
            False,
            "fee_downgrade",
            True,
        ),
        ("kestrel", "dg_wrong_ic", "VND", "VND", 20200, 25950, 5750, "other", False, "fee", True),
    ]


def test_other_gross_mismatch_and_threshold(recon_env) -> None:  # noqa: F811
    """Verify gross_mismatch (diff_type=both, include_in_total=false) and |variance| <= 1 threshold."""
    lake, catalog, root, target = recon_env
    _seed_calendar_and_cost(
        catalog,
        lake,
        root,
        [
            "ibis,Visa,,,BLENDED,2.2500,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,simulated",
        ],
    )
    _seed_profiles(catalog, lake, root, _T0, [_real("m_1")])
    _seed_pricing(
        catalog,
        lake,
        root,
        _T0,
        [_pricing_row("m_1", region="DOMESTIC", currency="VND", pct="2.6000", fixed=1500)],
    )

    at = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)
    # Expected Visa cost on 100,000 VND = 3,250.
    cases = [
        (
            "tx_both_2x",
            "105000",
            "6500",
        ),  # both gross diff + 2x fee -> 'other', include_in_total=False
        ("tx_other", "100000", "3750"),
        ("tx_pos1", "100000", "3251"),  # |variance| = 1 -> excluded
        ("tx_neg1", "100000", "3249"),  # |variance| = 1 -> excluded
        ("tx_pos2", "100000", "3252"),  # |variance| = 2 -> included
    ]
    sb_lines = []
    tot_gross = 0
    tot_fee = 0
    for lsn, (ref, file_gross, file_fee) in enumerate(cases, start=1):
        _insert_attempt_ext(
            lake,
            attempt_id=f"att_{ref}",
            connector_transaction_id=ref,
            amount=100000,
            modified_at_utc=at,
            source_lsn=lsn,
        )
        sb_lines.append(_sb_line(ref, gross=file_gross, fee=file_fee))
        tot_gross += int(file_gross)
        tot_fee += int(file_fee)
    sb_lines.append(
        _sb_line(
            "payout_1", event_code="I0400", direction="DR", gross=str(tot_gross - tot_fee), fee="0"
        )
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260403",
        part=1,
        sb_raw_lines=sb_lines,
        sf=(tot_gross, tot_gross - tot_fee, tot_fee),
        delivered_at=datetime(2026, 4, 2, 23, 0, tzinfo=UTC),
    )

    state = _build(lake, target, "2026-04-03")
    got = _rows(lake, _VARIANCE_COLS, "fee_variance")
    assert got == [
        ("ibis", "tx_both_2x", "VND", "VND", 3250, 6500, 3250, "other", True, "both", False),
        ("ibis", "tx_other", "VND", "VND", 3250, 3750, 500, "other", False, "fee", True),
        ("ibis", "tx_pos2", "VND", "VND", 3250, 3252, 2, "other", False, "fee", True),
    ]

    # Idempotency check on fee_variance
    snap = _rows(lake, "*", "fee_variance")
    _build(lake, target, "2026-04-03", prev=state)
    assert _rows(lake, "*", "fee_variance") == snap


def test_d5_pre_post_2026_01_01_margin_flip_across_connectors(recon_env) -> None:  # noqa: F811
    """D5 (merchant_1720000002): 100% coverage across ibis/heron/kestrel and margin flip on 2026-01-01."""
    lake, catalog, root, target = recon_env
    cost_rows = [
        # Ibis Visa VND (2025-10-01..2026-04-01: 2.10% + 1000)
        "ibis,Visa,,,BLENDED,2.1000,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2025-10-01,2026-04-01,simulated",
        # Heron Visa VND (2025-10-01..2026-03-01: 2.30%/3.00% + 1000; 2026-03-01+: 2.40%/3.10% + 1000)
        "heron,Visa,,,BLENDED,2.3000,,,0.6000,1000,0,375000,VND,2,7,UTC,2025-10-01,2026-03-01,simulated",
        "heron,Visa,INTERNATIONAL,,BLENDED,3.0000,,,0.6000,1000,0,375000,VND,2,7,UTC,2025-10-01,2026-03-01,simulated",
        "heron,Visa,,,BLENDED,2.4000,,,0.7000,1000,0,375000,VND,2,7,UTC,2026-03-01,,simulated",
        "heron,Visa,INTERNATIONAL,,BLENDED,3.1000,,,0.7000,1000,0,375000,VND,2,7,UTC,2026-03-01,,simulated",
        # Kestrel Visa credit VND (domestic wildcard 1.97% + 500; international 2.82% + 500)
        "kestrel,Visa,,credit,IC_PLUS_PLUS,1.9700,1.5500,0.1200,0.3000,500,0,250000,VND,1,7,"
        "Asia/Ho_Chi_Minh,2025-10-01,,simulated",
        "kestrel,Visa,INTERNATIONAL,credit,IC_PLUS_PLUS,2.8200,1.5500,0.9700,0.3000,500,0,250000,VND,1,7,"
        "Asia/Ho_Chi_Minh,2025-10-01,,simulated",
    ]
    _seed_calendar_and_cost(catalog, lake, root, cost_rows)
    _seed_profiles(catalog, lake, root, _T0, [_real(_D5)])
    _seed_pricing(
        catalog,
        lake,
        root,
        _T0,
        [
            # Pre-2026-01-01 (large segment): 2.25% domestic, 3.05% international + 1500
            _pricing_row(
                _D5,
                region="DOMESTIC",
                pct="2.2500",
                fixed=1500,
                eff_from="2025-09-30",
                eff_to="2026-01-01",
            ),
            _pricing_row(
                _D5,
                region="INTERNATIONAL",
                pct="3.0500",
                fixed=1500,
                eff_from="2025-09-30",
                eff_to="2026-01-01",
            ),
            # Post-2026-01-01 (D5 cut): 2.00% domestic, 2.60% international + 1500
            _pricing_row(
                _D5,
                region="DOMESTIC",
                pct="2.0000",
                fixed=1500,
                eff_from="2026-01-01",
                eff_to="",
            ),
            _pricing_row(
                _D5,
                region="INTERNATIONAL",
                pct="2.6000",
                fixed=1500,
                eff_from="2026-01-01",
                eff_to="",
            ),
        ],
    )

    # 1,000,000 VND Visa credit captures before (2025-12-31), on (2026-01-01), and after (2026-03-01).
    dates_and_cases = [
        (date(2025, 12, 31), "ibis", "VN", "d5_dec_ibis_dom"),
        (date(2025, 12, 31), "heron", "US", "d5_dec_heron_intl"),
        (date(2025, 12, 31), "kestrel", "US", "d5_dec_kes_intl"),
        (date(2026, 1, 1), "ibis", "VN", "d5_jan_ibis_dom"),
        (date(2026, 1, 1), "heron", "US", "d5_jan_heron_intl"),
        (date(2026, 1, 1), "kestrel", "US", "d5_jan_kes_intl"),
        (date(2026, 3, 1), "heron", "VN", "d5_mar_heron_dom"),
    ]
    for lsn, (day, conn, country, ref) in enumerate(dates_and_cases, start=1):
        _insert_attempt_ext(
            lake,
            attempt_id=f"att_{ref}",
            connector_transaction_id=ref,
            amount=1_000_000,
            currency="VND",
            connector=conn,
            payment_method_data=country,
            merchant_id=_D5,
            modified_at_utc=datetime(day.year, day.month, day.day, 3, 0, tzinfo=UTC),
            source_lsn=lsn,
        )

    _build(lake, target, "2026-03-05")
    margins = {
        (r[0], r[1]): (r[2], r[3], r[4], r[5])
        for r in _rows(
            lake,
            "event_date_vn, connector, revenue_vnd, cost_vnd, margin_vnd, margin_coverage_pct",
            "fee_margin_daily",
            f"WHERE merchant_id = '{_D5}'",
        )
    }
    assert all(v[3] == 100.0 for v in margins.values()), margins
    assert margins[(date(2025, 12, 31), "ibis")] == (24000, 22000, 2000, 100.0)
    assert margins[(date(2026, 1, 1), "ibis")] == (21500, 22000, -500, 100.0)
    assert margins[(date(2025, 12, 31), "heron")] == (32000, 31000, 1000, 100.0)
    assert margins[(date(2026, 1, 1), "heron")] == (27500, 31000, -3500, 100.0)
    assert margins[(date(2026, 3, 1), "heron")] == (21500, 25000, -3500, 100.0)
    assert margins[(date(2025, 12, 31), "kestrel")] == (32000, 28700, 3300, 100.0)
    assert margins[(date(2026, 1, 1), "kestrel")] == (27500, 28700, -1200, 100.0)

    # Confirm the default.yaml connector-weighted blend (0.44 kestrel + 0.34 heron + 0.22 ibis)
    # on a 1,000,000 VND domestic/international flip compresses cleanly on 2026-01-01.
    assert (
        Decimal("0.44") * margins[(date(2026, 1, 1), "kestrel")][2]
        + Decimal("0.34") * margins[(date(2026, 1, 1), "heron")][2]
        + Decimal("0.22") * margins[(date(2026, 1, 1), "ibis")][2]
        < 0
    )

    _dbt(
        lake,
        target,
        "test",
        "--select",
        "tag:fee",
        variables={"as_of": "2026-03-05", "ci_guards": True},
    )
