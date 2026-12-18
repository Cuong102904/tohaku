"""Integration tests for the S9 fee marts ``fee_cost``, ``fee_revenue``, ``fee_margin_daily``,
and ``fee_variance``.

The marts are rebuilt in full with the run's ``as_of`` (specs 2026-12-08-fee-margin and
2026-12-17-s9b-fee-margin). Recon is the source of truth for the file side, so each test first
builds ``tag:recon`` and then ``tag:fee``. Expected costs, revenues, and VND conversions are
computed here with ``Decimal`` from the tariff CSVs, independent of the dbt macros.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import pytest
import yaml
from support.lake import LakeFixture

# Helpers and the recon fixture are shared with the recon tests (same stack, same seeding).
from test_dbt_recon import (  # noqa: F401  (recon_env is a pytest fixture)
    DBT_PROJECT,
    SETTINGS,
    _dbt,
    _ingest_stl,
    _insert_attempt,
    _kfile,
    _kline,
    _run_recon_build,
    _sb_line,
    _seed_refs,
    _sql_literal,
    _trino_ts_utc_literal,
    _write_file,
    recon_env,
)

from tohaku_lake import trino
from tohaku_lake.landing.ingest import ingest_file
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

_PROFILE_HEADER = (
    "merchant_id,display_name,mcc,segment,onboarded_on,is_test,effective_from,effective_to,"
    "data_origin\n"
)
_PRICING_HEADER = (
    "merchant_id,card_scheme,region_type,card_funding,pricing_model,blended_pct,"
    "fixed_fee_minor,currency,fx_surcharge_pct,chargeback_fee_minor,refund_mdr_returned,"
    "effective_from,effective_to,data_origin\n"
)
_FX_HEADER = "rate_date,base_currency,quote_currency,rate,source,data_origin\n"
_COST_HEADER = (
    "connector,card_scheme,region_type,card_funding,pricing_model,expected_fee_pct,"
    "interchange_pct,scheme_fee_pct,markup_pct,expected_fixed_fee_minor,fx_fee_pct,"
    "chargeback_fee_minor,currency,settlement_delay_days,new_merchant_delay_days,"
    "day_cutoff_tz,effective_from,effective_to,data_origin\n"
)
_T0 = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)

# Visa from 2026-04-01 in the default test tariff: 2.25 % + 1000 (VND).
_VISA_PCT = Decimal("2.25")
_VISA_FIXED = 1000

_META_COLUMNS = (
    ("op", "varchar"),
    ("is_deleted", "boolean"),
    ("source_lsn", "bigint"),
    ("source_ts", "timestamp(6)"),
    ("source_txid", "bigint"),
    ("source_snapshot", "varchar"),
    ("kafka_offset", "bigint"),
    ("kafka_ts", "timestamp(6) with time zone"),
    ("raw_snapshot_id", "bigint"),
    ("raw_committed_at", "timestamp(6) with time zone"),
    ("events_loaded_at", "timestamp(6) with time zone"),
)


def _round_half_up(value: Decimal) -> int:
    return int(value.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _expected_visa_cost(gross: int) -> int:
    """round_half_up(gross * pct / 100) + fixed, per docs/06 section 3 (independent of the macro)."""
    return _round_half_up(Decimal(gross) * _VISA_PCT / 100) + _VISA_FIXED


def _expected_revenue(
    gross: int,
    blended_pct: str,
    fixed_fee_minor: int,
    currency: str,
    fx_surcharge_pct: str = "0",
) -> tuple[Decimal, Decimal, Decimal]:
    """Return (mdr_fee_decimal, fx_surcharge_decimal, revenue_decimal) unrounded per docs/06."""
    g = Decimal(gross)
    mdr = g * Decimal(blended_pct) / Decimal(100) + Decimal(fixed_fee_minor)
    fx = g * Decimal(fx_surcharge_pct) / Decimal(100) if currency != "VND" else Decimal("0")
    return mdr, fx, mdr + fx


def _expected_vnd(minor: int, currency: str, rate: str) -> int:
    if currency == "VND":
        return minor
    return _round_half_up(Decimal(minor) * Decimal(rate) / Decimal(100))


def _seed_profiles(catalog, lake: LakeFixture, root: Path, delivered_at: datetime, rows: list[str]):
    path = _write_file(
        root / "reference" / "merchant_profile" / f"merchant_profile_{delivered_at:%Y%m%d%H%M}.csv",
        (_PROFILE_HEADER + "\n".join(rows) + "\n").encode("utf-8"),
        delivered_at,
    )
    res = ingest_file(
        catalog, lake.raw_namespace, root, path, delivered_at, delivered_at=delivered_at
    )
    assert res.status == "loaded", res


def _seed_pricing(
    catalog,
    lake: LakeFixture,
    root: Path,
    delivered_at: datetime,
    rows: list[str],
    *,
    suffix: str | None = None,
) -> None:
    tag = suffix or f"{delivered_at:%Y%m%d%H%M%S}"
    path = _write_file(
        root / "reference" / "merchant_pricing" / f"merchant_pricing_{tag}.csv",
        (_PRICING_HEADER + "\n".join(rows) + "\n").encode("utf-8"),
        delivered_at,
    )
    res = ingest_file(
        catalog, lake.raw_namespace, root, path, delivered_at, delivered_at=delivered_at
    )
    assert res.status == "loaded", res


def _seed_fx(
    catalog,
    lake: LakeFixture,
    root: Path,
    delivered_at: datetime,
    rows: list[str],
    *,
    suffix: str | None = None,
) -> None:
    tag = suffix or f"{delivered_at:%Y%m%d%H%M%S}"
    path = _write_file(
        root / "reference" / "fx_rate" / f"fx_rate_{tag}.csv",
        (_FX_HEADER + "\n".join(rows) + "\n").encode("utf-8"),
        delivered_at,
    )
    res = ingest_file(
        catalog, lake.raw_namespace, root, path, delivered_at, delivered_at=delivered_at
    )
    assert res.status == "loaded", res


def _real(merchant: str) -> str:
    return f"{merchant},Name {merchant},5411,large,2025-10-01,false,2025-09-30,,simulated"


def _test_merchant(merchant: str) -> str:
    return f"{merchant},Name {merchant},5411,large,2025-10-01,true,2025-09-30,,simulated"


def _pricing_row(
    merchant: str,
    *,
    scheme: str = "Visa",
    region: str = "DOMESTIC",
    funding: str = "",
    model: str = "BLENDED",
    pct: str = "2.6000",
    fixed: int = 1500,
    currency: str = "VND",
    fx_surcharge: str = "0.0000",
    cb_fee: int = 250000,
    refund_returned: str = "false",
    eff_from: str = "2025-09-30",
    eff_to: str = "",
) -> str:
    return (
        f"{merchant},{scheme},{region},{funding},{model},{pct},{fixed},{currency},"
        f"{fx_surcharge},{cb_fee},{refund_returned},{eff_from},{eff_to},reference_pattern"
    )


def _fx_row(rate_date: str, rate: str = "25000.0000") -> str:
    return f"{rate_date},USD,VND,{rate},vcb_transfer,simulated"


def _create_events_table(lake: LakeFixture, table: str) -> None:
    events_ns = lake.namespaces[1]
    type_map = yaml.safe_load(
        (DBT_PROJECT / "type_maps" / f"{table}.yml").read_text(encoding="utf-8")
    )["sources"][0]["tables"][0]["meta"]["type_map"]
    cols = [f'"{col["name"]}" {col["target_type"]}' for col in type_map]
    cols.extend(f'"{name}" {typ}' for name, typ in _META_COLUMNS)
    trino.execute(
        f"CREATE TABLE IF NOT EXISTS iceberg.{events_ns}.{table} ({', '.join(cols)})",
        SETTINGS.trino_url,
    )


def _sql_val(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, datetime):
        return f"TIMESTAMP '{value.astimezone(UTC).replace(tzinfo=None).strftime('%Y-%m-%d %H:%M:%S.%f')}'"
    return _sql_literal(str(value))


def _insert_attempt_ext(
    lake: LakeFixture,
    *,
    attempt_id: str,
    connector_transaction_id: str,
    status: str = "charged",
    amount: int = 100000,
    currency: str = "VND",
    connector: str = "ibis",
    card_network: str | None = "Visa",
    payment_method: str | None = "card",
    payment_method_type: str | None = "credit",
    payment_method_data: str | None = "VN",
    capture_method: str | None = "automatic",
    merchant_connector_id: str | None = "mca_1",
    modified_at_utc: datetime,
    source_lsn: int,
    merchant_id: str = "m_1",
    payment_id: str | None = None,
    op: str = "u",
) -> None:
    events_ns = lake.namespaces[1]
    pay_id = payment_id or f"pay_{attempt_id}"
    kafka_ts = _trino_ts_utc_literal(modified_at_utc)
    cols = (
        "payment_id",
        "merchant_id",
        "attempt_id",
        "status",
        "amount",
        "currency",
        "connector",
        "connector_transaction_id",
        "modified_at",
        "created_at",
        "card_network",
        "payment_method",
        "payment_method_type",
        "payment_method_data",
        "capture_method",
        "merchant_connector_id",
        "op",
        "is_deleted",
        "source_lsn",
        "source_ts",
        "source_txid",
        "source_snapshot",
        "kafka_offset",
    )
    vals = [
        _sql_val(pay_id),
        _sql_val(merchant_id),
        _sql_val(attempt_id),
        _sql_val(status),
        _sql_val(amount),
        _sql_val(currency),
        _sql_val(connector),
        _sql_val(connector_transaction_id),
        _sql_val(modified_at_utc),
        _sql_val(modified_at_utc),
        _sql_val(card_network),
        _sql_val(payment_method),
        _sql_val(payment_method_type),
        _sql_val(payment_method_data),
        _sql_val(capture_method),
        _sql_val(merchant_connector_id),
        _sql_val(op),
        "true" if op == "d" else "false",
        str(source_lsn),
        _sql_val(modified_at_utc),
        "1",
        "'false'",
        str(source_lsn),
    ]
    sql = (
        f"INSERT INTO iceberg.{events_ns}.payment_attempt ("
        f"{', '.join(cols)}, kafka_ts, raw_snapshot_id, raw_committed_at, events_loaded_at"
        f") VALUES ({', '.join(vals)}, "
        f"CAST('{kafka_ts}' AS timestamp(6) with time zone), 1, "
        f"CAST('{kafka_ts}' AS timestamp(6) with time zone), "
        f"CAST('{kafka_ts}' AS timestamp(6) with time zone))"
    )
    trino.execute(sql, SETTINGS.trino_url)


def _insert_capture(
    lake: LakeFixture,
    *,
    capture_id: str,
    authorized_attempt_id: str,
    connector_capture_id: str | None,
    status: str,
    amount: int,
    currency: str = "VND",
    connector: str = "ibis",
    merchant_id: str = "m_1",
    payment_id: str | None = None,
    capture_sequence: int = 1,
    modified_at_utc: datetime,
    source_lsn: int,
) -> None:
    events_ns = lake.namespaces[1]
    pay_id = payment_id or f"pay_{authorized_attempt_id}"
    kafka_ts = _trino_ts_utc_literal(modified_at_utc)
    cols = (
        "capture_id",
        "payment_id",
        "merchant_id",
        "status",
        "amount",
        "currency",
        "connector",
        "created_at",
        "modified_at",
        "authorized_attempt_id",
        "connector_capture_id",
        "capture_sequence",
        "op",
        "is_deleted",
        "source_lsn",
        "source_ts",
        "source_txid",
        "source_snapshot",
        "kafka_offset",
    )
    vals = [
        _sql_val(capture_id),
        _sql_val(pay_id),
        _sql_val(merchant_id),
        _sql_val(status),
        _sql_val(amount),
        _sql_val(currency),
        _sql_val(connector),
        _sql_val(modified_at_utc),
        _sql_val(modified_at_utc),
        _sql_val(authorized_attempt_id),
        _sql_val(connector_capture_id),
        str(capture_sequence),
        "'u'",
        "false",
        str(source_lsn),
        _sql_val(modified_at_utc),
        "1",
        "'false'",
        str(source_lsn),
    ]
    trino.execute(
        f"INSERT INTO iceberg.{events_ns}.captures ("
        f"{', '.join(cols)}, kafka_ts, raw_snapshot_id, raw_committed_at, events_loaded_at"
        f") VALUES ({', '.join(vals)}, "
        f"CAST('{kafka_ts}' AS timestamp(6) with time zone), 1, "
        f"CAST('{kafka_ts}' AS timestamp(6) with time zone), "
        f"CAST('{kafka_ts}' AS timestamp(6) with time zone))",
        SETTINGS.trino_url,
    )


def _insert_refund(
    lake: LakeFixture,
    *,
    refund_id: str,
    attempt_id: str,
    connector_transaction_id: str,
    connector_refund_id: str,
    refund_amount: int,
    total_amount: int,
    refund_status: str = "success",
    currency: str = "VND",
    connector: str = "ibis",
    merchant_id: str = "m_1",
    modified_at_utc: datetime,
    source_lsn: int,
) -> None:
    events_ns = lake.namespaces[1]
    kafka_ts = _trino_ts_utc_literal(modified_at_utc)
    cols = (
        "refund_id",
        "merchant_id",
        "payment_id",
        "attempt_id",
        "connector",
        "connector_transaction_id",
        "connector_refund_id",
        "refund_amount",
        "total_amount",
        "currency",
        "refund_status",
        "created_at",
        "modified_at",
        "op",
        "is_deleted",
        "source_lsn",
        "source_ts",
        "source_txid",
        "source_snapshot",
        "kafka_offset",
    )
    vals = [
        _sql_val(refund_id),
        _sql_val(merchant_id),
        _sql_val(f"pay_{attempt_id}"),
        _sql_val(attempt_id),
        _sql_val(connector),
        _sql_val(connector_transaction_id),
        _sql_val(connector_refund_id),
        str(refund_amount),
        str(total_amount),
        _sql_val(currency),
        _sql_val(refund_status),
        _sql_val(modified_at_utc),
        _sql_val(modified_at_utc),
        "'u'",
        "false",
        str(source_lsn),
        _sql_val(modified_at_utc),
        "1",
        "'false'",
        str(source_lsn),
    ]
    trino.execute(
        f"INSERT INTO iceberg.{events_ns}.refund ("
        f"{', '.join(cols)}, kafka_ts, raw_snapshot_id, raw_committed_at, events_loaded_at"
        f") VALUES ({', '.join(vals)}, "
        f"CAST('{kafka_ts}' AS timestamp(6) with time zone), 1, "
        f"CAST('{kafka_ts}' AS timestamp(6) with time zone), "
        f"CAST('{kafka_ts}' AS timestamp(6) with time zone))",
        SETTINGS.trino_url,
    )


def _build(lake: LakeFixture, target_dir: Path, as_of: str, prev=None):
    # ci_guards off: the S6 guard ibis_card_network_has_cost fails on purpose-built Amex
    # captures, which are exactly the estimated_missing_tariff case under test here.
    state = _run_recon_build(
        lake, target_dir, as_of=as_of, prev_state=prev, build=True, ci_guards=False
    )
    _dbt(
        lake,
        target_dir,
        "run",
        "--select",
        "merchant_profile",
        "merchant_pricing",
        variables={"as_of": as_of},
    )
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:fee",
        variables={"as_of": as_of, "ci_guards": True},
    )
    return state


def _rows(lake: LakeFixture, sql_columns: str, table: str, where: str = "") -> list[tuple]:
    order = (
        "event_date_vn, merchant_id, connector, COALESCE(card_network, ''), currency"
        if table == "fee_margin_daily"
        else "connector, connector_transaction_id"
    )
    return trino.query(
        f"SELECT {sql_columns} FROM {qualified('marts', table, lake.prefix)} {where} "
        f"ORDER BY {order}",
        SETTINGS.trino_url,
    )


def _default_pricing_rows(merchant: str = "m_1") -> list[str]:
    return [
        _pricing_row(
            merchant,
            scheme="Visa",
            region="DOMESTIC",
            currency="VND",
            pct="2.6000",
            fixed=1500,
            fx_surcharge="1.0000",
        ),
        _pricing_row(
            merchant,
            scheme="Visa",
            region="INTERNATIONAL",
            currency="VND",
            pct="3.2500",
            fixed=1500,
            fx_surcharge="1.0000",
        ),
        _pricing_row(
            merchant,
            scheme="Visa",
            region="DOMESTIC",
            currency="USD",
            pct="2.6000",
            fixed=30,
            fx_surcharge="1.0000",
        ),
        _pricing_row(
            merchant,
            scheme="Visa",
            region="INTERNATIONAL",
            currency="USD",
            pct="3.2500",
            fixed=30,
            fx_surcharge="1.0000",
        ),
    ]


def _seed_world(lake, catalog, root, *, actual_fee: int | None = None):
    """Five attempts on 2026-04-01 (VN) covering every cost_status, plus one test merchant."""
    _seed_refs(catalog, lake.raw_namespace, root, _T0)
    _seed_profiles(catalog, lake, root, _T0, [_real("m_1"), _test_merchant("m_test")])
    _seed_pricing(catalog, lake, root, _T0, _default_pricing_rows("m_1"))
    _seed_fx(catalog, lake, root, _T0, [_fx_row("2026-04-01", "25000.0000")])
    at = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)
    common = dict(amount=100000, modified_at_utc=at, merchant_id="m_1")
    _insert_attempt(
        lake, attempt_id="a_actual", connector_transaction_id="tx_actual", source_lsn=1, **common
    )
    _insert_attempt(
        lake, attempt_id="a_pending", connector_transaction_id="tx_pending", source_lsn=2, **common
    )
    _insert_attempt(
        lake,
        attempt_id="a_other",
        connector_transaction_id="tx_other",
        source_lsn=3,
        connector="other",
        **common,
    )
    _insert_attempt(
        lake,
        attempt_id="a_amex",
        connector_transaction_id="tx_amex",
        source_lsn=4,
        card_network="Amex",
        **common,
    )
    _insert_attempt(
        lake,
        attempt_id="a_test",
        connector_transaction_id="tx_test",
        source_lsn=5,
        amount=100000,
        modified_at_utc=at,
        merchant_id="m_test",
    )
    fee = _expected_visa_cost(100000) if actual_fee is None else actual_fee
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260403",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_actual", gross="100000", fee=str(fee)),
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, fee),
        delivered_at=datetime(2026, 4, 2, 23, 0, tzinfo=UTC),
    )


COST_COLUMNS = (
    "connector_transaction_id, merchant_id, event_date_vn, expected_cost_minor, "
    "file_cost_minor, cost_minor, cost_status"
)


def test_cost_status_of_each_case(recon_env) -> None:  # noqa: F811
    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    _build(lake, target, "2026-04-03")

    expected = _expected_visa_cost(100000)
    assert expected == 3250
    assert _rows(lake, COST_COLUMNS, "fee_cost") == [
        ("tx_actual", "m_1", date(2026, 4, 1), expected, expected, expected, "actual"),
        ("tx_amex", "m_1", date(2026, 4, 1), None, None, None, "estimated_missing_tariff"),
        ("tx_pending", "m_1", date(2026, 4, 1), expected, None, expected, "estimated_pending"),
        ("tx_other", "m_1", date(2026, 4, 1), None, None, None, "no_cost_source"),
    ]  # tx_test is gone: its merchant is is_test
    # Plan task 6.5: the mart schema tests pass with the production guards on.
    _dbt(
        lake,
        target,
        "test",
        "--select",
        "tag:fee",
        variables={"as_of": "2026-04-03", "ci_guards": True},
    )


def test_pending_becomes_missing_in_file_after_due_date_with_same_inputs(recon_env) -> None:  # noqa: F811
    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    state = _build(lake, target, "2026-04-03")
    assert _rows(
        lake, "cost_status", "fee_cost", "WHERE connector_transaction_id = 'tx_pending'"
    ) == [("estimated_pending",)]
    _build(lake, target, "2026-04-10", prev=state)  # due date is 2026-04-06
    assert _rows(
        lake, "cost_status", "fee_cost", "WHERE connector_transaction_id = 'tx_pending'"
    ) == [("estimated_missing_in_file",)]


def test_same_inputs_and_as_of_give_the_same_rows(recon_env) -> None:  # noqa: F811
    """AGENTS.md rule 7: two consecutive runs without new input change zero rows in every fee mart."""
    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    _insert_attempt_ext(
        lake,
        attempt_id="a_matched_rev",
        connector_transaction_id="tx_matched_rev",
        amount=100000,
        currency="VND",
        payment_method="card",
        payment_method_type="credit",
        payment_method_data="VN",
        modified_at_utc=datetime(2026, 4, 1, 4, 0, tzinfo=UTC),
        source_lsn=10,
    )
    state = _build(lake, target, "2026-04-03")
    tables = ("fee_cost", "fee_revenue", "fee_margin_daily")
    first = {tbl: _rows(lake, "*", tbl) for tbl in tables}
    assert all(first.values())
    _build(lake, target, "2026-04-03", prev=state)
    for tbl in tables:
        assert _rows(lake, "*", tbl) == first[tbl], f"{tbl} changed on second identical run"


def test_merchant_that_becomes_test_disappears_from_the_mart(recon_env) -> None:  # noqa: F811
    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    state = _build(lake, target, "2026-04-03")
    assert len(_rows(lake, "1", "fee_cost", "WHERE merchant_id = 'm_1'")) == 4
    assert len(_rows(lake, "1", "fee_revenue", "WHERE merchant_id = 'm_1'")) == 4
    assert len(_rows(lake, "1", "fee_margin_daily", "WHERE merchant_id = 'm_1'")) >= 1
    _seed_profiles(
        catalog, lake, root, datetime(2026, 4, 3, 1, 0, tzinfo=UTC), [_test_merchant("m_1")]
    )
    _build(lake, target, "2026-04-03", prev=state)
    for tbl in ("fee_cost", "fee_revenue", "fee_margin_daily"):
        assert _rows(lake, "1", tbl, "WHERE merchant_id = 'm_1'") == []


def test_fee_variance_keeps_only_gaps_above_the_threshold(recon_env) -> None:  # noqa: F811
    lake, catalog, root, target = recon_env
    expected = _expected_visa_cost(100000)
    _seed_world(lake, catalog, root, actual_fee=expected + 500)
    _build(lake, target, "2026-04-03")
    assert _rows(
        lake,
        "connector_transaction_id, expected_cost_minor, file_cost_minor, variance_minor, "
        "variance_reason, gross_mismatch, include_in_total",
        "fee_variance",
    ) == [("tx_actual", expected, expected + 500, 500, "other", False, True)]


def test_fee_variance_ignores_a_one_unit_rounding_gap(recon_env) -> None:  # noqa: F811
    lake, catalog, root, target = recon_env
    expected = _expected_visa_cost(100000)
    _seed_world(lake, catalog, root, actual_fee=expected + 1)
    _build(lake, target, "2026-04-03")
    assert _rows(lake, "1", "fee_variance") == []


def test_ibis_keys_are_a_superset_of_money_event_settled(recon_env) -> None:  # noqa: F811
    """Consistency with S6: fee_cost drops only is_test merchants; it adds only missing-tariff keys."""
    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    _build(lake, target, "2026-04-03")
    recon_keys = {
        r[0]
        for r in trino.query(
            "SELECT external_ref FROM "
            f"{qualified('core', 'money_event', lake.prefix)} "
            "WHERE connector = 'ibis' AND event_type = 'settled'",
            SETTINGS.trino_url,
        )
    }
    fee = {
        r[0]: r[1]
        for r in _rows(
            lake,
            "connector_transaction_id, cost_status",
            "fee_cost",
            "WHERE connector = 'ibis'",
        )
    }
    assert recon_keys - set(fee) == {"tx_test"}  # only the is_test merchant is dropped
    assert {k for k in fee if k not in recon_keys} == {"tx_amex"}
    assert fee["tx_amex"] == "estimated_missing_tariff"


def test_partial_charged_is_excluded_and_rolled_back_capture_is_kept(recon_env) -> None:  # noqa: F811
    """Limit (spec 9.9): only status 'charged' counts, so partial_charged is excluded."""
    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    at = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)
    _insert_attempt(
        lake,
        attempt_id="a_partial",
        connector_transaction_id="tx_partial",
        source_lsn=6,
        status="partial_charged",
        modified_at_utc=at,
    )
    for lsn, status in ((7, "charged"), (8, "authorized")):
        _insert_attempt(
            lake,
            attempt_id="a_rollback",
            connector_transaction_id="tx_rollback",
            source_lsn=lsn,
            status=status,
            modified_at_utc=at,
        )
    _build(lake, target, "2026-04-03")
    keys = {r[0] for r in _rows(lake, "connector_transaction_id", "fee_cost")}
    assert "tx_partial" not in keys
    assert "tx_rollback" in keys
    recon_keys = {
        r[0]
        for r in trino.query(
            "SELECT external_ref FROM "
            f"{qualified('core', 'money_event', lake.prefix)} "
            "WHERE connector = 'ibis' AND event_type = 'settled'",
            SETTINGS.trino_url,
        )
    }
    assert "tx_rollback" in recon_keys


def test_attempt_with_several_charged_versions_gives_one_row_dated_by_the_first(recon_env) -> None:  # noqa: F811
    """First charged version fixes event_date_vn across fee_cost and fee_revenue."""
    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    for lsn, hour_utc, day in ((20, 3, 1), (21, 3, 5)):
        _insert_attempt(
            lake,
            attempt_id="a_multi",
            connector_transaction_id="tx_multi",
            source_lsn=lsn,
            modified_at_utc=datetime(2026, 4, day, hour_utc, 0, tzinfo=UTC),
            merchant_id="m_1",
        )
    _build(lake, target, "2026-04-03")
    assert _rows(
        lake, "attempt_id, event_date_vn", "fee_cost", "WHERE connector_transaction_id = 'tx_multi'"
    ) == [("a_multi", date(2026, 4, 1))]
    assert _rows(
        lake,
        "attempt_id, event_date_vn",
        "fee_revenue",
        "WHERE connector_transaction_id = 'tx_multi'",
    ) == [("a_multi", date(2026, 4, 1))]


def test_recon_as_of_is_the_date_of_the_committed_recon_run(recon_env) -> None:  # noqa: F811
    """fee_dbt takes its date from recon_as_of: it must find the run record_recon_run committed."""
    from tohaku_lake.assets_dbt import recon_as_of
    from tohaku_lake.resources import LakeResource

    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    _build(lake, target, "2026-04-03")
    resource = LakeResource(
        trino_url=SETTINGS.trino_url,
        kafka_bootstrap=SETTINGS.kafka_bootstrap,
        topic_prefix=SETTINGS.topic_prefix,
        sink_connector="unused",
        schema_prefix=lake.prefix,
    )
    assert recon_as_of(resource) == "2026-04-03"


def test_fee_revenue_pricing_statuses_specificity_currency_and_fx_surcharge(recon_env) -> None:  # noqa: F811
    """Verify matched (VND + USD), missing_region, missing_tariff, non_card, and card_funding specificity."""
    lake, catalog, root, target = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, _T0)
    _seed_profiles(catalog, lake, root, _T0, [_real("m_1")])
    _seed_fx(catalog, lake, root, _T0, [_fx_row("2026-04-01", "25000.0000")])
    _seed_pricing(
        catalog,
        lake,
        root,
        _T0,
        [
            # Wildcard card_funding + specific debit override on Visa DOMESTIC VND
            _pricing_row(
                "m_1",
                scheme="Visa",
                region="DOMESTIC",
                funding="",
                currency="VND",
                pct="2.6000",
                fixed=1500,
                fx_surcharge="1.0000",
            ),
            _pricing_row(
                "m_1",
                scheme="Visa",
                region="DOMESTIC",
                funding="debit",
                currency="VND",
                pct="2.1000",
                fixed=1000,
                fx_surcharge="1.0000",
            ),
            # USD tariff for same scheme/region (must not duplicate or bleed into VND)
            _pricing_row(
                "m_1",
                scheme="Visa",
                region="INTERNATIONAL",
                funding="",
                currency="USD",
                pct="3.2500",
                fixed=30,
                fx_surcharge="1.0000",
            ),
        ],
    )
    at = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)
    cases = [
        ("tx_vnd_credit", "Visa", "card", "credit", "VN", "VND", 100000),
        ("tx_vnd_debit", "Visa", "card", "debit", "VN", "VND", 100000),
        ("tx_usd_intl", "Visa", "card", "credit", "US", "USD", 10000),
        ("tx_missing_region", "Visa", "card", "credit", None, "VND", 100000),
        ("tx_missing_tariff", "Amex", "card", "credit", "VN", "VND", 100000),
        ("tx_non_card_wallet", None, "wallet", None, "VN", "VND", 100000),
        ("tx_non_card_null_net", None, "card", "credit", "VN", "VND", 100000),
    ]
    for lsn, (tx, net, pm, pmt, country, ccy, amt) in enumerate(cases, start=1):
        _insert_attempt_ext(
            lake,
            attempt_id=f"a_{tx}",
            connector_transaction_id=tx,
            amount=amt,
            currency=ccy,
            card_network=net,
            payment_method=pm,
            payment_method_type=pmt,
            payment_method_data=country,
            modified_at_utc=at,
            source_lsn=lsn,
        )
    _build(lake, target, "2026-04-03")

    rows = {
        r[0]: r[1:]
        for r in _rows(
            lake,
            "connector_transaction_id, pricing_status, region_type, blended_pct, fixed_fee_minor, "
            "fx_surcharge_pct, mdr_fee_decimal, fx_surcharge_decimal, revenue_decimal",
            "fee_revenue",
        )
    }
    assert len(rows) == len(cases)  # no currency/funding row duplication

    mdr_vnd_cr, fx_vnd_cr, rev_vnd_cr = _expected_revenue(100000, "2.6000", 1500, "VND", "1.0000")
    assert rows["tx_vnd_credit"] == (
        "matched",
        "DOMESTIC",
        Decimal("2.6000"),
        1500,
        Decimal("1.0000"),
        mdr_vnd_cr,
        fx_vnd_cr,  # 0 on VND even when tariff fx_surcharge_pct = 1.0000
        rev_vnd_cr,
    )
    assert fx_vnd_cr == Decimal("0")

    mdr_vnd_db, fx_vnd_db, rev_vnd_db = _expected_revenue(100000, "2.1000", 1000, "VND", "1.0000")
    assert rows["tx_vnd_debit"] == (
        "matched",
        "DOMESTIC",
        Decimal("2.1000"),
        1000,
        Decimal("1.0000"),
        mdr_vnd_db,
        fx_vnd_db,
        rev_vnd_db,
    )

    mdr_usd, fx_usd, rev_usd = _expected_revenue(10000, "3.2500", 30, "USD", "1.0000")
    assert rows["tx_usd_intl"] == (
        "matched",
        "INTERNATIONAL",
        Decimal("3.2500"),
        30,
        Decimal("1.0000"),
        mdr_usd,
        fx_usd,
        rev_usd,
    )
    assert fx_usd == Decimal("100.000000")

    assert rows["tx_missing_region"] == ("missing_region", None, None, None, None, None, None, None)
    assert rows["tx_missing_tariff"] == (
        "missing_tariff",
        "DOMESTIC",
        None,
        None,
        None,
        None,
        None,
        None,
    )
    assert rows["tx_non_card_wallet"] == (
        "non_card",
        "DOMESTIC",
        None,
        None,
        None,
        None,
        None,
        None,
    )
    assert rows["tx_non_card_null_net"] == (
        "non_card",
        "DOMESTIC",
        None,
        None,
        None,
        None,
        None,
        None,
    )

    _dbt(
        lake,
        target,
        "test",
        "--select",
        "tag:fee",
        variables={"as_of": "2026-04-03", "ci_guards": True},
    )


def test_fee_revenue_vn_timezone_boundary_uses_vn_date_for_tariff(recon_env) -> None:  # noqa: F811
    """2026-03-31 16:30 UTC (23:30 VN) stays on March 31 tariff; 23:30 UTC (06:30 VN Apr 1) switches."""
    lake, catalog, root, target = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, _T0)
    _seed_profiles(catalog, lake, root, _T0, [_real("m_1")])
    _seed_pricing(
        catalog,
        lake,
        root,
        _T0,
        [
            _pricing_row(
                "m_1",
                pct="2.6000",
                fixed=1500,
                eff_from="2025-09-30",
                eff_to="2026-04-01",
            ),
            _pricing_row(
                "m_1",
                pct="2.0000",
                fixed=1500,
                eff_from="2026-04-01",
                eff_to="",
            ),
        ],
    )
    _insert_attempt_ext(
        lake,
        attempt_id="a_mar31",
        connector_transaction_id="tx_mar31",
        modified_at_utc=datetime(2026, 3, 31, 16, 30, tzinfo=UTC),  # 2026-03-31 23:30 VN
        source_lsn=1,
    )
    _insert_attempt_ext(
        lake,
        attempt_id="a_apr01_utc2330",
        connector_transaction_id="tx_apr01_utc2330",
        modified_at_utc=datetime(2026, 3, 31, 23, 30, tzinfo=UTC),  # 2026-04-01 06:30 VN
        source_lsn=2,
    )
    _build(lake, target, "2026-04-03")
    got = {
        r[0]: r[1:]
        for r in _rows(lake, "connector_transaction_id, event_date_vn, blended_pct", "fee_revenue")
    }
    assert got == {
        "tx_apr01_utc2330": (date(2026, 4, 1), Decimal("2.0000")),
        "tx_mar31": (date(2026, 3, 31), Decimal("2.6000")),
    }


def test_fee_revenue_a6_refund_invariance_and_contract_guards(recon_env) -> None:  # noqa: F811
    """A6: succeeded refunds never reduce fee_revenue; unsupported contracts fail singular tests."""
    lake, catalog, root, target = recon_env
    _create_events_table(lake, "refund")
    _dbt(lake, target, "run", "--select", "stg_refund")
    _seed_refs(catalog, lake.raw_namespace, root, _T0)
    _seed_profiles(catalog, lake, root, _T0, [_real("m_1")])
    _seed_pricing(catalog, lake, root, _T0, _default_pricing_rows("m_1"))

    at = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)
    _insert_attempt_ext(
        lake,
        attempt_id="a_1",
        connector_transaction_id="tx_1",
        amount=100000,
        modified_at_utc=at,
        source_lsn=1,
    )
    state = _build(lake, target, "2026-04-03")
    before = {tbl: _rows(lake, "*", tbl) for tbl in ("fee_cost", "fee_revenue", "fee_margin_daily")}

    _insert_refund(
        lake,
        refund_id="r_1",
        attempt_id="a_1",
        connector_transaction_id="tx_1",
        connector_refund_id="cr_1",
        refund_amount=50000,
        total_amount=100000,
        modified_at_utc=at + timedelta(days=1),
        source_lsn=2,
    )
    _build(lake, target, "2026-04-03", prev=state)
    refund_cnt = trino.query(
        f"SELECT count(*) FROM {qualified('core', 'money_event', lake.prefix)} "
        "WHERE event_type = 'refund'",
        SETTINGS.trino_url,
    )[0][0]
    assert refund_cnt == 1
    for tbl, snap in before.items():
        assert _rows(lake, "*", tbl) == snap, f"{tbl} changed after refund"

    # Negative guard 1: refund_mdr_returned = true must fail assert_no_refund_mdr_returned.
    _seed_pricing(
        catalog,
        lake,
        root,
        datetime(2026, 4, 2, 0, 0, tzinfo=UTC),
        [_pricing_row("m_1", refund_returned="true")],
        suffix="bad_refund",
    )
    _dbt(lake, target, "run", "--select", "merchant_pricing", variables={"as_of": "2026-04-03"})
    out_refund = _dbt(
        lake,
        target,
        "test",
        "--select",
        "tag:fee",
        variables={"as_of": "2026-04-03", "ci_guards": True},
        check=False,
    )
    assert (
        "ERROR=1" in out_refund or "FAIL 1" in out_refund
    ) and "in test assert_no_refund_mdr_returned" in out_refund, out_refund[-2000:]

    # Negative guard 2: pricing_model != 'BLENDED' must fail assert_fee_pricing_blended_only.
    _seed_pricing(
        catalog,
        lake,
        root,
        datetime(2026, 4, 2, 1, 0, tzinfo=UTC),
        [_pricing_row("m_1", model="IC_PLUS_PLUS")],
        suffix="bad_model",
    )
    _dbt(lake, target, "run", "--select", "merchant_pricing", variables={"as_of": "2026-04-03"})
    out_model = _dbt(
        lake,
        target,
        "test",
        "--select",
        "tag:fee",
        variables={"as_of": "2026-04-03", "ci_guards": True},
        check=False,
    )
    assert (
        "ERROR=1" in out_model or "FAIL 1" in out_model
    ) and "in test assert_fee_pricing_blended_only" in out_model, out_model[-2000:]


def test_manual_multiple_captures_charged_before_attempt_charged(recon_env) -> None:  # noqa: F811
    """manual_multiple splits at capture grain even when captures charge before the parent attempt."""
    lake, catalog, root, target = recon_env
    _create_events_table(lake, "captures")
    _dbt(lake, target, "run", "--select", "stg_captures")
    _seed_refs(catalog, lake.raw_namespace, root, _T0)
    _seed_profiles(catalog, lake, root, _T0, [_real("m_1")])
    _seed_pricing(catalog, lake, root, _T0, _default_pricing_rows("m_1"))

    t0 = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)
    # Attempt 1: captures charge at lsn 2, 3 while parent attempt stays authorized until lsn 4.
    _insert_attempt_ext(
        lake,
        attempt_id="a_mm1",
        connector_transaction_id="tx_mm1",
        status="authorized",
        amount=100000,
        capture_method="manual_multiple",
        modified_at_utc=t0,
        source_lsn=1,
    )
    _insert_capture(
        lake,
        capture_id="cap_1",
        authorized_attempt_id="a_mm1",
        connector_capture_id="ccap_1",
        status="charged",
        amount=40000,
        capture_sequence=1,
        modified_at_utc=t0 + timedelta(minutes=5),
        source_lsn=2,
    )
    _insert_capture(
        lake,
        capture_id="cap_2",
        authorized_attempt_id="a_mm1",
        connector_capture_id="ccap_2",
        status="charged",
        amount=60000,
        capture_sequence=2,
        modified_at_utc=t0 + timedelta(minutes=10),
        source_lsn=3,
    )
    _insert_attempt_ext(
        lake,
        attempt_id="a_mm1",
        connector_transaction_id="tx_mm1",
        status="charged",
        amount=100000,
        capture_method="manual_multiple",
        modified_at_utc=t0 + timedelta(minutes=15),
        source_lsn=4,
    )
    # Attempt 2: capture charged while parent attempt never reaches charged (stays authorized).
    _insert_attempt_ext(
        lake,
        attempt_id="a_mm2",
        connector_transaction_id="tx_mm2",
        status="authorized",
        amount=50000,
        capture_method="manual_multiple",
        modified_at_utc=t0,
        source_lsn=5,
    )
    _insert_capture(
        lake,
        capture_id="cap_3",
        authorized_attempt_id="a_mm2",
        connector_capture_id="ccap_3",
        status="charged",
        amount=50000,
        capture_sequence=1,
        modified_at_utc=t0 + timedelta(minutes=20),
        source_lsn=6,
    )
    fee1 = _expected_visa_cost(40000)
    fee2 = _expected_visa_cost(60000)
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260403",
        part=1,
        sb_raw_lines=[
            _sb_line("ccap_1", gross="40000", fee=str(fee1)),
            _sb_line("ccap_2", gross="60000", fee=str(fee2)),
            _sb_line(
                "payout_1",
                event_code="I0400",
                direction="DR",
                gross=str(100000 - fee1 - fee2),
                fee="0",
            ),
        ],
        sf=(100000, 100000 - fee1 - fee2, fee1 + fee2),
        delivered_at=datetime(2026, 4, 2, 23, 0, tzinfo=UTC),
    )

    _build(lake, target, "2026-04-03")

    rev_rows = _rows(
        lake,
        "connector_transaction_id, parent_ref, gross_minor, mdr_fee_decimal, revenue_decimal",
        "fee_revenue",
    )
    assert rev_rows == [
        ("ccap_1", "tx_mm1", 40000, Decimal("2540.000000"), Decimal("2540.000000")),
        ("ccap_2", "tx_mm1", 60000, Decimal("3060.000000"), Decimal("3060.000000")),
        ("ccap_3", "tx_mm2", 50000, Decimal("2800.000000"), Decimal("2800.000000")),
    ]
    cost_rows = _rows(
        lake,
        "connector_transaction_id, parent_ref, expected_cost_minor, file_cost_minor, cost_status",
        "fee_cost",
    )
    assert cost_rows == [
        ("ccap_1", "tx_mm1", fee1, fee1, "actual"),
        ("ccap_2", "tx_mm1", fee2, fee2, "actual"),
        ("ccap_3", "tx_mm2", _expected_visa_cost(50000), None, "estimated_pending"),
    ]
    # Fixed fee 1500 charged once per capture: 3 * 1500 + 150000 * 2.6% = 8400
    margin_rows = _rows(
        lake,
        "attempt_count, gmv_orig_minor, revenue_orig_minor, expected_cost_orig_minor, cost_orig_minor",
        "fee_margin_daily",
    )
    assert margin_rows == [
        (
            3,
            150000,
            8400,
            fee1 + fee2 + _expected_visa_cost(50000),
            fee1 + fee2 + _expected_visa_cost(50000),
        )
    ]


def test_fee_margin_daily_rounding_fx_fallback_stale_coverage_and_kestrel_usd(recon_env) -> None:  # noqa: F811
    """Verify single daily revenue rounding, mixed coverage, 7-day FX fallback, >7-day stale, and Kestrel USD."""
    lake, catalog, root, target = recon_env
    cost_csv = (
        _COST_HEADER
        + "ibis,Visa,,,BLENDED,2.2500,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,simulated\n"
        + "ibis,Visa,,,BLENDED,2.2500,,,,25,0,0,USD,3,7,Asia/Ho_Chi_Minh,2026-04-01,,simulated\n"
        + "kestrel,Visa,,,IC_PLUS_PLUS,2.9200,1.5500,0.9700,0.4000,0,0.5000,1000,USD,1,7,"
        "Asia/Ho_Chi_Minh,2026-04-01,,simulated\n"
    ).encode("utf-8")
    _seed_refs(catalog, lake.raw_namespace, root, _T0, cost_csv=cost_csv)
    _seed_profiles(catalog, lake, root, _T0, [_real("m_1")])
    _seed_pricing(
        catalog,
        lake,
        root,
        _T0,
        [
            *_default_pricing_rows("m_1"),
            _pricing_row(
                "m_1",
                scheme="Mastercard",
                region="DOMESTIC",
                currency="USD",
                pct="2.6000",
                fixed=30,
                fx_surcharge="1.0000",
            ),
        ],
    )
    # Exact rate for 2026-04-01 (and Kestrel VCB rate 25252.5253 on 2026-04-01 gives 25000.0000);
    # 2026-04-08 uses 7-day fallback to 2026-04-01; 2026-04-09 is 8 days later -> stale!
    _seed_fx(
        catalog,
        lake,
        root,
        _T0,
        [_fx_row("2026-04-01", "25252.5253")],
    )

    # 1. VND day 2026-04-01: two matched attempts with fractional revenue_decimal (4100.52 * 2 = 8201.04 -> 8201,
    # whereas per-attempt rounding would give 4101 + 4101 = 8202), plus one missing_region attempt (uncovered).
    t_apr01 = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)
    _insert_attempt_ext(
        lake,
        attempt_id="a_r1",
        connector_transaction_id="tx_r1",
        amount=100020,
        currency="VND",
        payment_method_data="VN",
        modified_at_utc=t_apr01,
        source_lsn=1,
    )
    _insert_attempt_ext(
        lake,
        attempt_id="a_r2",
        connector_transaction_id="tx_r2",
        amount=100020,
        currency="VND",
        payment_method_data="VN",
        modified_at_utc=t_apr01,
        source_lsn=2,
    )
    _insert_attempt_ext(
        lake,
        attempt_id="a_noreg",
        connector_transaction_id="tx_noreg",
        amount=100000,
        currency="VND",
        payment_method_data=None,
        modified_at_utc=t_apr01,
        source_lsn=3,
    )

    # 2. Ibis USD on 2026-04-08 (7 days after 2026-04-01 rate -> fx_status = 'fallback').
    t_apr08 = datetime(2026, 4, 8, 3, 0, tzinfo=UTC)
    _insert_attempt_ext(
        lake,
        attempt_id="a_usd_fb",
        connector_transaction_id="tx_usd_fb",
        amount=10000,
        currency="USD",
        payment_method_data="US",
        modified_at_utc=t_apr08,
        source_lsn=4,
    )

    # 3. Ibis USD on 2026-04-09 (8 days after 2026-04-01 rate -> fx_status = 'stale').
    t_apr09 = datetime(2026, 4, 9, 3, 0, tzinfo=UTC)
    _insert_attempt_ext(
        lake,
        attempt_id="a_usd_stale",
        connector_transaction_id="tx_usd_stale",
        amount=10000,
        currency="USD",
        payment_method_data="US",
        modified_at_utc=t_apr09,
        source_lsn=5,
    )

    # 4. Kestrel USD actual on 2026-04-01 (billed 85,500 VND at file rate 25000.0000).
    _insert_attempt_ext(
        lake,
        attempt_id="a_kes_usd",
        connector_transaction_id="tx_kes_usd",
        amount=10000,
        currency="USD",
        connector="kestrel",
        payment_method_data="US",
        modified_at_utc=t_apr01,
        source_lsn=6,
    )
    _kfile(
        catalog,
        lake,
        root,
        [
            _kline(
                "Settled",
                "tx_kes_usd",
                gross="10000",
                cur="USD",
                rate="25000.0000",
                ic="38750",
                sch="24250",
                mk="22500",
            )
        ],
        datetime(2026, 4, 1, 23, 0, tzinfo=UTC),
    )

    _build(lake, target, "2026-04-12")

    cols = (
        "event_date_vn, connector, currency, attempt_count, priced_attempt_count, "
        "costed_attempt_count, both_priced_and_costed_count, gmv_orig_minor, costed_gmv_orig_minor, "
        "revenue_orig_minor, expected_cost_orig_minor, cost_orig_minor, margin_orig_minor, "
        "gmv_vnd, costed_gmv_vnd, revenue_vnd, cost_vnd, margin_vnd, "
        "margin_pct_of_costed_gmv, margin_pct_of_total_gmv, margin_coverage_pct, fx_status"
    )
    by_key = {(r[0], r[1], r[2]): r[3:] for r in _rows(lake, cols, "fee_margin_daily")}

    # Check 1: VND mixed coverage + single half-up revenue round
    c_r1 = _expected_visa_cost(100020)
    c_noreg = _expected_visa_cost(100000)
    vnd_row = by_key[(date(2026, 4, 1), "ibis", "VND")]
    exp_cov_rev = 8201  # round_half_up(4100.52 + 4100.52) = 8201
    exp_cov_cost = 2 * c_r1
    exp_vnd_margin = exp_cov_rev - exp_cov_cost
    assert vnd_row == (
        3,
        2,
        3,
        2,
        300040,
        200040,
        exp_cov_rev,
        2 * c_r1 + c_noreg,
        2 * c_r1 + c_noreg,
        exp_vnd_margin,
        300040,
        200040,
        exp_cov_rev,
        2 * c_r1 + c_noreg,
        exp_vnd_margin,
        100.0 * exp_vnd_margin / 200040.0,
        100.0 * exp_vnd_margin / 300040.0,
        100.0 * 200040.0 / 300040.0,
        "ok",
    )

    # Check 2: 7-day FX fallback
    fb_row = by_key[(date(2026, 4, 8), "ibis", "USD")]
    _, _, fb_rev_dec = _expected_revenue(10000, "3.2500", 30, "USD", "1.0000")
    fb_rev_orig = _round_half_up(fb_rev_dec)  # 455 cents
    fb_cost_orig = _round_half_up(Decimal(10000) * Decimal("2.2500") / 100) + 25  # 250 cents
    fb_margin_orig = fb_rev_orig - fb_cost_orig
    rate_str = "25252.5253"
    assert fb_row == (
        1,
        1,
        1,
        1,
        10000,
        10000,
        fb_rev_orig,
        fb_cost_orig,
        fb_cost_orig,
        fb_margin_orig,
        _expected_vnd(10000, "USD", rate_str),
        _expected_vnd(10000, "USD", rate_str),
        _expected_vnd(fb_rev_orig, "USD", rate_str),
        _expected_vnd(fb_cost_orig, "USD", rate_str),
        _expected_vnd(fb_rev_orig, "USD", rate_str) - _expected_vnd(fb_cost_orig, "USD", rate_str),
        100.0
        * (
            _expected_vnd(fb_rev_orig, "USD", rate_str)
            - _expected_vnd(fb_cost_orig, "USD", rate_str)
        )
        / _expected_vnd(10000, "USD", rate_str),
        100.0
        * (
            _expected_vnd(fb_rev_orig, "USD", rate_str)
            - _expected_vnd(fb_cost_orig, "USD", rate_str)
        )
        / _expected_vnd(10000, "USD", rate_str),
        100.0,
        "fallback",
    )

    # Check 3: >7-day FX stale -> all *_vnd and margin_pct_* must be NULL
    stale_row = by_key[(date(2026, 4, 9), "ibis", "USD")]
    assert stale_row == (
        1,
        1,
        1,
        1,
        10000,
        10000,
        fb_rev_orig,
        fb_cost_orig,
        fb_cost_orig,
        fb_margin_orig,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        100.0,
        "stale",
    )

    # Check 4: Kestrel USD actual (file billed 85,500 VND -> cost_orig_minor & margin_orig_minor NULL)
    kes_row = by_key[(date(2026, 4, 1), "kestrel", "USD")]
    kes_exp_cost_orig = _round_half_up(Decimal(10000) * Decimal("3.4200") / 100)  # 342 cents
    kes_rev_vnd = _expected_vnd(fb_rev_orig, "USD", rate_str)
    kes_margin_vnd = kes_rev_vnd - 85500
    assert kes_row == (
        1,
        1,
        1,
        1,
        10000,
        10000,
        fb_rev_orig,
        kes_exp_cost_orig,
        None,
        None,
        _expected_vnd(10000, "USD", rate_str),
        _expected_vnd(10000, "USD", rate_str),
        kes_rev_vnd,
        85500,
        kes_margin_vnd,
        100.0 * kes_margin_vnd / _expected_vnd(10000, "USD", rate_str),
        100.0 * kes_margin_vnd / _expected_vnd(10000, "USD", rate_str),
        100.0,
        "ok",
    )

    _dbt(
        lake,
        target,
        "test",
        "--select",
        "tag:fee",
        variables={"as_of": "2026-04-12", "ci_guards": True},
    )


def test_fee_margin_daily_multi_sub_bucket_cost_vnd_rounding(recon_env) -> None:  # noqa: F811
    """docs/06 §3: cost_vnd converts and half-up rounds per (cost_currency, cost_fx_date) sub-bucket."""
    lake, catalog, root, target = recon_env
    cost_csv = (
        _COST_HEADER
        + "ibis,Mastercard,,,BLENDED,2.3500,,,,25,0,0,USD,3,7,Asia/Ho_Chi_Minh,2026-04-01,,simulated\n"
    ).encode("utf-8")
    _seed_refs(catalog, lake.raw_namespace, root, _T0, cost_csv=cost_csv)
    _seed_profiles(catalog, lake, root, _T0, [_real("m_1")])
    _seed_pricing(
        catalog,
        lake,
        root,
        _T0,
        [
            _pricing_row(
                "m_1",
                scheme="Mastercard",
                region="INTERNATIONAL",
                currency="USD",
                pct="3.2500",
                fixed=30,
                fx_surcharge="1.0000",
            ),
        ],
    )
    # Distinct rates on capture date (04-02) and two settlement dates (04-05, 04-06).
    # Each attempt has cost 49 cents:
    #   bucket 04-05: 49 * 25001 / 100 = 12250.49 -> 12250 VND
    #   bucket 04-06: 49 * 25005 / 100 = 12252.45 -> 12252 VND
    # Sum of per-sub-bucket rounded VND = 24502 (naive min/max/avg/capture conversion gives 24501/24505/24503/24500).
    _seed_fx(
        catalog,
        lake,
        root,
        _T0,
        [
            _fx_row("2026-04-02", "25000.0000"),
            _fx_row("2026-04-05", "25001.0000"),
            _fx_row("2026-04-06", "25005.0000"),
        ],
    )

    at = datetime(2026, 4, 2, 3, 0, tzinfo=UTC)
    for lsn, ref in ((1, "tx_sb_1"), (2, "tx_sb_2")):
        _insert_attempt_ext(
            lake,
            attempt_id=f"a_{ref}",
            connector_transaction_id=ref,
            amount=1000,
            currency="USD",
            card_network="Mastercard",
            payment_method_data="US",
            modified_at_utc=at,
            source_lsn=lsn,
        )

    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260405",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_sb_1", gross="1000", currency="USD", fee="49"),
            _sb_line(
                "payout_1", event_code="I0400", direction="DR", gross="951", currency="USD", fee="0"
            ),
        ],
        sf=(1000, 951, 49),
        delivered_at=datetime(2026, 4, 4, 23, 0, tzinfo=UTC),
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b2",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_sb_2", gross="1000", currency="USD", fee="49"),
            _sb_line(
                "payout_2", event_code="I0400", direction="DR", gross="951", currency="USD", fee="0"
            ),
        ],
        sf=(1000, 951, 49),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),
    )

    _build(lake, target, "2026-04-07")

    exp_bucket_1 = _expected_vnd(49, "USD", "25001.0000")
    exp_bucket_2 = _expected_vnd(49, "USD", "25005.0000")
    assert exp_bucket_1 == 12250 and exp_bucket_2 == 12252
    exp_cost_vnd = exp_bucket_1 + exp_bucket_2
    # Revenue: 2 * (1000 * 3.25% + 30 + 1000 * 1.00%) = 2 * 72.5 = 145 cents; 145 * 25000 / 100 = 36250 VND
    exp_rev_vnd = _expected_vnd(145, "USD", "25000.0000")
    assert _rows(
        lake,
        "attempt_count, cost_orig_minor, revenue_vnd, cost_vnd, margin_vnd, fx_status",
        "fee_margin_daily",
    ) == [(2, 98, exp_rev_vnd, exp_cost_vnd, exp_rev_vnd - exp_cost_vnd, "ok")]

    _dbt(
        lake,
        target,
        "test",
        "--select",
        "tag:fee",
        variables={"as_of": "2026-04-07", "ci_guards": True},
    )
