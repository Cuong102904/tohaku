"""Integration tests for incremental key-based Ibis capture reconciliation (Task 10)."""

from __future__ import annotations

import csv
import io
import json
import os
import subprocess
import sys
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import quote

import httpx
import pytest
import yaml
from support.lake import WAREHOUSE, LakeFixture
from support.runid import new_run_id

from tohaku_lake import trino
from tohaku_lake.landing.ibis import SB_FIELDS
from tohaku_lake.landing.ingest import ingest_file
from tohaku_lake.landing.store import ensure_tables, rest_catalog
from tohaku_lake.recon_verify import COMPARE_COLUMNS
from tohaku_lake.settings import Settings
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

SETTINGS = Settings.from_env()
REPO = Path(__file__).resolve().parents[5]
DBT_PROJECT = REPO / "pipelines" / "transform" / "dbt"
DBT_PROFILES = REPO / "pipelines" / "orchestration" / "dagster" / "dbt_profiles"

_PAYMENT_ATTEMPT_TYPE_MAP = yaml.safe_load(
    (DBT_PROJECT / "type_maps" / "payment_attempt.yml").read_text(encoding="utf-8")
)["sources"][0]["tables"][0]["meta"]["type_map"]

_VN_HOLIDAYS: dict[date, str] = {
    date(2026, 1, 1): "New Year's Day",
    date(2026, 2, 16): "Tet Holiday (Eve)",
    date(2026, 2, 17): "Tet Holiday (Day 1)",
    date(2026, 2, 18): "Tet Holiday (Day 2)",
    date(2026, 2, 19): "Tet Holiday (Day 3)",
    date(2026, 2, 20): "Tet Holiday (Day 4)",
    date(2026, 4, 26): "Hung Kings' Commemoration Day",
    date(2026, 4, 27): "Hung Kings' Commemoration Day (Observed)",
    date(2026, 4, 30): "Reunification Day",
    date(2026, 5, 1): "International Workers' Day",
}


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _trino_ts_utc_literal(dt: datetime) -> str:
    utc = dt.astimezone(UTC)
    return utc.strftime("%Y-%m-%d %H:%M:%S.%f UTC")


def _sb_line(
    tx_id: str,
    *,
    event_code: str = "I0001",
    direction: str = "CR",
    gross: str = "100000",
    currency: str = "VND",
    fee: str = "3250",
    fee_currency: str | None = None,
    completed_at: str = "2026-04-01T03:00:00Z",
) -> str:
    fee_ccy = fee_currency or currency
    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_NONNUMERIC, lineterminator="")
    writer.writerow(
        [
            "SB",
            tx_id,
            "",
            "",
            "",
            event_code,
            "2026-04-01T00:00:00Z",
            completed_at,
            direction,
            gross,
            currency,
            "DR",
            fee,
            fee_ccy,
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


def _make_stl(
    *,
    batch_id: str,
    part: int,
    sb_raw_lines: list[str],
    sf: tuple[int, int, int],
    sc: int | None = None,
) -> bytes:
    file_name = f"STL-{batch_id}.{part:02d}.002.CSV"
    batch_date = f"{batch_id[:4]}-{batch_id[4:6]}-{batch_id[6:8]}"
    part_str = f"{part:02d}"
    count = len(sb_raw_lines) if sc is None else sc

    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_NONNUMERIC, lineterminator="\n")
    writer.writerow(["RH", batch_date, "ibis", "STL", "002"])
    writer.writerow(["FH", file_name, part_str, batch_date])
    writer.writerow(["SH", batch_date, part_str])
    writer.writerow(["CH", *SB_FIELDS])
    for raw in sb_raw_lines:
        buf.write(raw + "\n")
    writer.writerow(["SF", *sf])
    writer.writerow(["SC", count])
    writer.writerow(["RF", *sf])
    writer.writerow(["RC", count])
    writer.writerow(["FF", count])
    return buf.getvalue().encode("utf-8")


def _write_file(path: Path, data: bytes, delivered_at: datetime) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    ts = delivered_at.astimezone(UTC).timestamp()
    os.utime(path, (ts, ts))
    return path


def _dbt(
    lake: LakeFixture,
    target_dir: Path,
    *args: str,
    variables: dict | None = None,
    check: bool = True,
) -> str:
    merged_vars: dict = {"schema_prefix": lake.prefix, **(variables or {})}
    cmd = [
        str(Path(sys.executable).parent / "dbt"),
        *args,
        "--project-dir",
        str(DBT_PROJECT),
        "--profiles-dir",
        str(DBT_PROFILES),
        "--no-partial-parse",
        "--target-path",
        str(target_dir),
        "--log-path",
        str(target_dir / "logs"),
        "--vars",
        json.dumps(merged_vars),
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, cwd=DBT_PROJECT)
    output = f"{result.stdout}\n{result.stderr}"
    if check:
        assert result.returncode == 0, f"dbt {args} failed:\n{output}"
    return output


def _create_events_payment_attempt(lake: LakeFixture) -> None:
    events_ns = lake.namespaces[1]
    cols = [f'"{col["name"]}" {col["target_type"]}' for col in _PAYMENT_ATTEMPT_TYPE_MAP]
    cols.extend(
        [
            '"op" varchar',
            '"is_deleted" boolean',
            '"source_lsn" bigint',
            '"source_ts" timestamp(6)',
            '"source_txid" bigint',
            '"source_snapshot" varchar',
            '"kafka_offset" bigint',
            '"kafka_ts" timestamp(6) with time zone',
            '"raw_snapshot_id" bigint',
            '"raw_committed_at" timestamp(6) with time zone',
            '"events_loaded_at" timestamp(6) with time zone',
        ]
    )
    ddl = f"CREATE TABLE IF NOT EXISTS iceberg.{events_ns}.payment_attempt ({', '.join(cols)})"
    trino.execute(ddl, SETTINGS.trino_url)


def _insert_attempt(
    lake: LakeFixture,
    *,
    attempt_id: str,
    connector_transaction_id: str,
    status: str = "charged",
    amount: int = 100000,
    currency: str = "VND",
    connector: str = "ibis",
    card_network: str = "Visa",
    modified_at_utc: datetime,
    source_lsn: int,
    merchant_id: str = "m_1",
    payment_id: str | None = None,
    op: str = "u",
) -> None:
    events_ns = lake.namespaces[1]
    pay_id = payment_id or f"pay_{attempt_id}"
    mod_lit = modified_at_utc.replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S.%f")
    src_ts_lit = mod_lit
    kafka_ts_lit = _trino_ts_utc_literal(modified_at_utc)
    is_deleted = "true" if op == "d" else "false"
    sql = (
        f"INSERT INTO iceberg.{events_ns}.payment_attempt ("
        "payment_id, merchant_id, attempt_id, status, amount, currency, "
        "connector, connector_transaction_id, modified_at, created_at, card_network, "
        "op, is_deleted, source_lsn, source_ts, source_txid, source_snapshot, "
        "kafka_offset, kafka_ts, raw_snapshot_id, raw_committed_at, events_loaded_at"
        ") VALUES ("
        f"{_sql_literal(pay_id)}, {_sql_literal(merchant_id)}, {_sql_literal(attempt_id)}, "
        f"{_sql_literal(status)}, {amount}, {_sql_literal(currency)}, "
        f"{_sql_literal(connector)}, {_sql_literal(connector_transaction_id)}, "
        f"TIMESTAMP '{mod_lit}', TIMESTAMP '{mod_lit}', {_sql_literal(card_network)}, "
        f"{_sql_literal(op)}, {is_deleted}, {source_lsn}, TIMESTAMP '{src_ts_lit}', "
        f"1, 'false', {source_lsn}, CAST('{kafka_ts_lit}' AS timestamp(6) with time zone), "
        f"1, CAST('{kafka_ts_lit}' AS timestamp(6) with time zone), "
        f"CAST('{kafka_ts_lit}' AS timestamp(6) with time zone)"
        ")"
    )
    trino.execute(sql, SETTINGS.trino_url)


def _default_connector_cost_csv() -> bytes:
    lines = [
        "connector,card_scheme,region_type,card_funding,pricing_model,expected_fee_pct,interchange_pct,scheme_fee_pct,markup_pct,"
        "expected_fixed_fee_minor,fx_fee_pct,chargeback_fee_minor,currency,settlement_delay_days,new_merchant_delay_days,day_cutoff_tz,effective_from,"
        "effective_to,data_origin",
        "ibis,Visa,,,BLENDED,2.1000,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2025-10-01,2026-04-01,reference_pattern",
        "ibis,Visa,,,BLENDED,2.2500,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,reference_pattern",
        "ibis,Mastercard,,,BLENDED,2.2000,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2025-10-01,2026-04-01,reference_pattern",
        "ibis,Mastercard,,,BLENDED,2.3500,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,reference_pattern",
        "ibis,JCB,,,BLENDED,2.4500,,,,1500,0,0,VND,3,7,Asia/Ho_Chi_Minh,2025-10-01,2026-04-01,simulated",
        "ibis,JCB,,,BLENDED,2.6000,,,,1500,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,simulated",
        "ibis,Napas,,,BLENDED,1.5500,,,,500,0,0,VND,3,7,Asia/Ho_Chi_Minh,2025-10-01,2026-04-01,simulated",
        "ibis,Napas,,,BLENDED,1.6500,,,,500,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,simulated",
        "ibis,Visa,,,BLENDED,2.1000,,,,25,0,0,USD,3,7,Asia/Ho_Chi_Minh,2025-10-01,2026-04-01,reference_pattern",
        "ibis,Visa,,,BLENDED,2.2500,,,,25,0,0,USD,3,7,Asia/Ho_Chi_Minh,2026-04-01,,reference_pattern",
    ]
    return ("\n".join(lines) + "\n").encode("utf-8")


def _default_calendar_csv(start: date = date(2026, 1, 1), end: date = date(2026, 5, 31)) -> bytes:
    lines = ["date,is_business_day,holiday_name,data_origin"]
    cur = start
    while cur <= end:
        holiday = _VN_HOLIDAYS.get(cur, "")
        is_bday = "true" if (cur.weekday() < 5 and not holiday) else "false"
        lines.append(f"{cur.isoformat()},{is_bday},{holiday},simulated")
        cur += timedelta(days=1)
    return ("\n".join(lines) + "\n").encode("utf-8")


def _seed_refs(
    catalog: object,
    raw_ns: str,
    landing_root: Path,
    delivered_at: datetime,
    ingested_at: datetime | None = None,
    cost_csv: bytes | None = None,
    suffix: str = "20260101",
) -> None:
    ing_at = ingested_at or (delivered_at + timedelta(minutes=1))
    cost_path = _write_file(
        landing_root / "reference" / "connector_cost" / f"connector_cost_{suffix}.csv",
        cost_csv or _default_connector_cost_csv(),
        delivered_at,
    )
    cal_path = _write_file(
        landing_root / "reference" / "business_calendar" / f"business_calendar_{suffix}.csv",
        _default_calendar_csv(),
        delivered_at,
    )
    ingest_file(catalog, raw_ns, landing_root, cost_path, ing_at)
    ingest_file(catalog, raw_ns, landing_root, cal_path, ing_at)


def _ingest_stl(
    catalog: object,
    raw_ns: str,
    root: Path,
    subdir: str,
    batch_id: str,
    part: int,
    sb_raw_lines: list[str],
    sf: tuple[int, int, int],
    delivered_at: datetime,
    ingested_at: datetime | None = None,
) -> Path:
    file_name = f"STL-{batch_id}.{part:02d}.002.CSV"
    data = _make_stl(batch_id=batch_id, part=part, sb_raw_lines=sb_raw_lines, sf=sf)
    path = _write_file(root / "ibis" / subdir / file_name, data, delivered_at)
    res = ingest_file(
        catalog,
        raw_ns,
        root,
        path,
        ingested_at or (delivered_at + timedelta(minutes=1)),
    )
    assert res.status == "loaded", res
    return path


def _run_recon_build(
    lake: LakeFixture,
    target_dir: Path,
    *,
    as_of: str,
    prev_state: tuple[str, datetime | None, int | None] | None = None,
    full_refresh: bool = False,
    recon_schema: str | None = None,
    ci_guards: bool = True,
    build: bool = False,
) -> tuple[str, datetime | None, int | None]:
    variables: dict = {"as_of": as_of, "ci_guards": ci_guards}
    if prev_state is not None:
        as_of_prev, ing_prev, lsn_prev = prev_state
        variables["stub_as_of_prev"] = as_of_prev
        if ing_prev is not None:
            variables["stub_ingested_at_prev"] = _trino_ts_utc_literal(ing_prev)
        if lsn_prev is not None:
            variables["stub_source_lsn_prev"] = lsn_prev
    if recon_schema is not None:
        variables["recon_schema"] = recon_schema

    args = ["build" if build else "run", "--select", "tag:recon"]
    if full_refresh:
        args.append("--full-refresh")
    _dbt(lake, target_dir, *args, variables=variables)

    target_core = recon_schema or lake.namespaces[2]
    row = trino.query(
        f"SELECT as_of, ingested_at_max, source_lsn_max FROM iceberg.{target_core}.recon_run_input",
        SETTINGS.trino_url,
    )[0]
    return (row[0].isoformat(), row[1], row[2])


def _catalog_url(lake: LakeFixture) -> str:
    resp = httpx.get(
        f"{SETTINGS.lakekeeper_url.rstrip('/')}/catalog/v1/config",
        params={"warehouse": WAREHOUSE},
        timeout=10,
    )
    resp.raise_for_status()
    prefix = resp.json()["defaults"]["prefix"]
    return f"{SETTINGS.lakekeeper_url.rstrip('/')}/catalog/v1/{prefix}"


def _create_namespace(lake: LakeFixture, namespace: str) -> None:
    resp = httpx.post(
        f"{_catalog_url(lake)}/namespaces",
        json={"namespace": [namespace]},
        timeout=10,
    )
    if resp.status_code != 409:
        resp.raise_for_status()


def _drop_namespace(lake: LakeFixture, namespace: str) -> None:
    quoted = quote(namespace, safe="")
    base = f"{_catalog_url(lake)}/namespaces/{quoted}"
    tables = httpx.get(f"{base}/tables", timeout=10)
    if tables.status_code == 404:
        return
    tables.raise_for_status()
    for ident in tables.json().get("identifiers", []):
        r = httpx.delete(
            f"{base}/tables/{quote(ident['name'], safe='')}",
            params={"purgeRequested": "true"},
            timeout=60,
        )
        if r.status_code != 404:
            r.raise_for_status()
    views = httpx.get(f"{base}/views", timeout=10)
    if views.status_code == 200:
        for ident in views.json().get("identifiers", []):
            r = httpx.delete(f"{base}/views/{quote(ident['name'], safe='')}", timeout=30)
            if r.status_code != 404:
                r.raise_for_status()
    r = httpx.delete(base, timeout=10)
    if r.status_code != 404:
        r.raise_for_status()


_COMPARE_COLUMNS = COMPARE_COLUMNS


def _assert_recon_matches_full_refresh(
    lake: LakeFixture,
    target_dir: Path,
    *,
    as_of: str,
) -> None:
    verify_ns = f"{lake.prefix}core_verify"
    _create_namespace(lake, verify_ns)
    try:
        _run_recon_build(
            lake,
            target_dir,
            as_of=as_of,
            full_refresh=True,
            recon_schema=verify_ns,
        )
        for table, cols in _COMPARE_COLUMNS.items():
            inc_tbl = qualified("core", table, lake.prefix)
            fr_tbl = f"iceberg.{verify_ns}.{table}"
            inc_cnt = trino.query(f"SELECT count(*) FROM {inc_tbl}", SETTINGS.trino_url)[0][0]
            fr_cnt = trino.query(f"SELECT count(*) FROM {fr_tbl}", SETTINGS.trino_url)[0][0]
            assert inc_cnt == fr_cnt, (
                f"{table} count mismatch: inc={inc_cnt} vs full_refresh={fr_cnt}"
            )
            col_list = ", ".join(cols)
            diffs = trino.query(
                f"(SELECT {col_list} FROM {inc_tbl} EXCEPT SELECT {col_list} FROM {fr_tbl}) "
                f"UNION ALL "
                f"(SELECT {col_list} FROM {fr_tbl} EXCEPT SELECT {col_list} FROM {inc_tbl})",
                SETTINGS.trino_url,
            )
            assert diffs == [], f"{table} incremental != full-refresh: {diffs}"
            if table in ("recon_internal", "recon_file_line"):
                bad_as_of = trino.query(
                    f"SELECT count(*) FROM {inc_tbl} WHERE as_of IS NULL OR as_of > DATE '{as_of}'",
                    SETTINGS.trino_url,
                )[0][0]
                assert bad_as_of == 0, f"{table} has invalid as_of (> {as_of} or NULL)"
    finally:
        _drop_namespace(lake, verify_ns)


@pytest.fixture
def recon_env(tmp_path: Path) -> Iterator[tuple[LakeFixture, object, Path, Path]]:
    fixture = LakeFixture(new_run_id())
    fixture.create_namespaces()
    catalog = rest_catalog(settings=SETTINGS)
    ensure_tables(catalog, fixture.raw_namespace)
    _create_events_payment_attempt(fixture)
    landing_root = tmp_path / "landing"
    target_dir = tmp_path / "dbt_target"
    _dbt(
        fixture,
        target_dir,
        "run",
        "--select",
        "stg_payment_attempt",
    )
    try:
        yield fixture, catalog, landing_root, target_dir
    finally:
        fixture.drop_namespaces()


def test_matched(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_matched",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),
        source_lsn=100,
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_matched", gross="100000", fee="3250"),
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, 3250),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),  # 2026-04-06 06:00 VN
    )
    _run_recon_build(lake, target_dir, as_of="2026-04-06", build=True)

    rows = trino.query(
        f"SELECT connector, external_ref, event_date_vn, due_date, "
        f"gross_minor, expected_fee_minor, file_gross_minor, file_fee_minor, status, diff_type, as_of "
        f"FROM {qualified('core', 'recon_internal', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert rows == [
        (
            "ibis",
            "tx_matched",
            date(2026, 4, 1),
            date(2026, 4, 6),
            100000,
            3250,
            100000,
            3250,
            "matched",
            None,
            date(2026, 4, 6),
        )
    ]
    file_rows = trino.query(
        f"SELECT file_name, line_no, settlement_date, external_ref, status, as_of "
        f"FROM {qualified('core', 'recon_file_line', lake.prefix)} "
        "WHERE event_type <> 'payout'",
        SETTINGS.trino_url,
    )
    assert file_rows == [
        ("STL-20260406.01.002.CSV", 5, date(2026, 4, 6), "tx_matched", "matched", date(2026, 4, 6))
    ]


def test_amount_diff(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_amt",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),
        source_lsn=100,
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_amt", gross="105000", fee="3250"),
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="101750", fee="0"),
        ],
        sf=(105000, 101750, 3250),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),
    )
    _run_recon_build(lake, target_dir, as_of="2026-04-06", build=True)

    rows = trino.query(
        f"SELECT gross_minor, expected_fee_minor, file_gross_minor, file_fee_minor, status, diff_type "
        f"FROM {qualified('core', 'recon_internal', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert rows == [(100000, 3250, 105000, 3250, "matched_with_diff", "amount")]


def test_fee_diff(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_fee",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),
        source_lsn=100,
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_fee", gross="100000", fee="4000"),
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="96000", fee="0"),
        ],
        sf=(100000, 96000, 4000),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),
    )
    _run_recon_build(lake, target_dir, as_of="2026-04-06", build=True)

    rows = trino.query(
        f"SELECT gross_minor, expected_fee_minor, file_gross_minor, file_fee_minor, status, diff_type "
        f"FROM {qualified('core', 'recon_internal', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert rows == [(100000, 3250, 100000, 4000, "matched_with_diff", "fee")]


def test_amount_and_fee_both_diff(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_both",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),
        source_lsn=100,
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_both", gross="105000", fee="4000"),
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="101000", fee="0"),
        ],
        sf=(105000, 101000, 4000),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),
    )
    _run_recon_build(lake, target_dir, as_of="2026-04-06", build=True)

    rows = trino.query(
        f"SELECT gross_minor, expected_fee_minor, file_gross_minor, file_fee_minor, status, diff_type "
        f"FROM {qualified('core', 'recon_internal', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert rows == [(100000, 3250, 105000, 4000, "matched_with_diff", "both")]


def test_pending_before_due(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_pending",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),  # due_date = 2026-04-06
        source_lsn=100,
    )
    _run_recon_build(lake, target_dir, as_of="2026-04-06", build=True)

    rows = trino.query(
        f"SELECT status, diff_type, file_gross_minor, file_fee_minor, due_date "
        f"FROM {qualified('core', 'recon_internal', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert rows == [("pending", None, None, None, date(2026, 4, 6))]


def test_missing_after_due(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_missing",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),  # due_date = 2026-04-06
        source_lsn=100,
    )
    _run_recon_build(lake, target_dir, as_of="2026-04-07")

    rows = trino.query(
        f"SELECT status, diff_type, file_gross_minor, file_fee_minor, due_date "
        f"FROM {qualified('core', 'recon_internal', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert rows == [("missing_in_file", None, None, None, date(2026, 4, 6))]


def test_missing_internal(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_ghost", gross="100000", fee="3250"),
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, 3250),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),
    )
    _run_recon_build(lake, target_dir, as_of="2026-04-06", build=True)

    assert (
        trino.query(
            f"SELECT count(*) FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )[0][0]
        == 0
    )
    rows = trino.query(
        f"SELECT file_name, line_no, external_ref, status "
        f"FROM {qualified('core', 'recon_file_line', lake.prefix)} "
        "WHERE event_type <> 'payout'",
        SETTINGS.trino_url,
    )
    assert rows == [("STL-20260406.01.002.CSV", 5, "tx_ghost", "missing_internal")]


def test_duplicate_in_file_and_across_files(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_same",
        connector_transaction_id="tx_dup_same",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),
        source_lsn=100,
    )
    _insert_attempt(
        lake,
        attempt_id="att_cross",
        connector_transaction_id="tx_dup_cross",
        amount=200000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 4, 0, tzinfo=UTC),
        source_lsn=101,
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_dup_same", gross="100000", fee="3250"),
            _sb_line("tx_dup_same", gross="105000", fee="3250"),
            _sb_line("tx_dup_cross", gross="200000", fee="5500"),
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="393000", fee="0"),
        ],
        sf=(405000, 393000, 12000),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b2",
        batch_id="20260407",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_dup_cross", gross="200000", fee="5500"),
            _sb_line("payout_2", event_code="I0400", direction="DR", gross="194500", fee="0"),
        ],
        sf=(200000, 194500, 5500),
        delivered_at=datetime(2026, 4, 6, 23, 0, tzinfo=UTC),
    )
    _run_recon_build(lake, target_dir, as_of="2026-04-07")

    internal = trino.query(
        f"SELECT external_ref, status, file_gross_minor "
        f"FROM {qualified('core', 'recon_internal', lake.prefix)} "
        f"ORDER BY external_ref",
        SETTINGS.trino_url,
    )
    assert internal == [
        ("tx_dup_cross", "matched", 200000),
        ("tx_dup_same", "matched", 100000),
    ]
    file_lines = trino.query(
        f"SELECT file_name, line_no, external_ref, status "
        f"FROM {qualified('core', 'recon_file_line', lake.prefix)} "
        f"WHERE event_type <> 'payout' ORDER BY file_name, line_no",
        SETTINGS.trino_url,
    )
    assert file_lines == [
        ("STL-20260406.01.002.CSV", 5, "tx_dup_same", "matched"),
        ("STL-20260406.01.002.CSV", 6, "tx_dup_same", "duplicate"),
        ("STL-20260406.01.002.CSV", 7, "tx_dup_cross", "matched"),
        ("STL-20260407.01.002.CSV", 5, "tx_dup_cross", "duplicate"),
    ]


def test_attempt_updated_after_charged_counts_once(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_once",
        status="started",
        amount=100000,
        modified_at_utc=datetime(2026, 4, 1, 1, 0, tzinfo=UTC),
        source_lsn=100,
        op="c",
    )
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_once",
        status="charged",
        amount=100000,
        modified_at_utc=datetime(2026, 4, 1, 2, 0, tzinfo=UTC),  # 2026-04-01 VN -> due 2026-04-06
        source_lsn=101,
        op="u",
    )
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_once",
        status="charged",
        amount=100000,
        modified_at_utc=datetime(2026, 4, 3, 2, 0, tzinfo=UTC),  # later update, must NOT move date
        source_lsn=102,
        op="u",
    )
    _run_recon_build(lake, target_dir, as_of="2026-04-06", build=True)

    cap_rows = trino.query(
        f"SELECT external_ref, event_date_vn, due_date, source_lsn "
        f"FROM {qualified('core', 'money_event', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert cap_rows == [("tx_once", date(2026, 4, 1), date(2026, 4, 6), 101)]
    assert (
        trino.query(
            f"SELECT count(*) FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )[0][0]
        == 1
    )


def test_capture_at_vn_early_morning_uses_vn_date(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    # 2026-01-05 18:30 UTC == 2026-01-06 01:30 Asia/Ho_Chi_Minh
    _insert_attempt(
        lake,
        attempt_id="att_vn",
        connector_transaction_id="tx_vn_early",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 1, 5, 18, 30, tzinfo=UTC),
        source_lsn=100,
    )
    _run_recon_build(lake, target_dir, as_of="2026-01-09")

    rows = trino.query(
        f"SELECT event_date_vn, due_date, expected_fee_minor "
        f"FROM {qualified('core', 'money_event', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert rows == [(date(2026, 1, 6), date(2026, 1, 9), 3100)]


def test_fee_change_day_uses_new_row(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_before",
        connector_transaction_id="tx_mar31",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 3, 31, 16, 30, tzinfo=UTC),  # 2026-03-31 23:30 VN
        source_lsn=100,
    )
    _insert_attempt(
        lake,
        attempt_id="att_on",
        connector_transaction_id="tx_apr01",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 3, 31, 17, 0, tzinfo=UTC),  # 2026-04-01 00:00 VN
        source_lsn=101,
    )
    _run_recon_build(lake, target_dir, as_of="2026-04-06", build=True)

    rows = trino.query(
        f"SELECT external_ref, event_date_vn, expected_fee_minor "
        f"FROM {qualified('core', 'money_event', lake.prefix)} "
        f"ORDER BY external_ref",
        SETTINGS.trino_url,
    )
    assert rows == [
        ("tx_apr01", date(2026, 4, 1), 3250),
        ("tx_mar31", date(2026, 3, 31), 3100),
    ]


def test_late_file_changes_old_result(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_late",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),  # due 2026-04-06
        source_lsn=100,
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_late", gross="100000", fee="3250"),
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, 3250),
        delivered_at=datetime(2026, 4, 7, 23, 0, tzinfo=UTC),  # delivered 2026-04-08 06:00 VN
    )
    prev = _run_recon_build(lake, target_dir, as_of="2026-04-07")
    assert (
        trino.query(
            f"SELECT status FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )[0][0]
        == "missing_in_file"
    )

    _run_recon_build(lake, target_dir, as_of="2026-04-08", prev_state=prev)
    assert (
        trino.query(
            f"SELECT status FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )[0][0]
        == "matched"
    )


def test_file_delivered_after_as_of_is_invisible(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_future_file",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),  # due 2026-04-06
        source_lsn=100,
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_future_file", gross="100000", fee="3250"),
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, 3250),
        delivered_at=datetime(2026, 4, 6, 17, 0, tzinfo=UTC),  # 2026-04-07 00:00 VN
        ingested_at=datetime(2026, 4, 7, 1, 0, tzinfo=UTC),
    )
    _run_recon_build(lake, target_dir, as_of="2026-04-06", build=True)

    assert (
        trino.query(
            f"SELECT status FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )[0][0]
        == "pending"
    )
    assert (
        trino.query(
            f"SELECT count(*) FROM {qualified('core', 'recon_file_line', lake.prefix)} "
            "WHERE event_type <> 'payout'",
            SETTINGS.trino_url,
        )[0][0]
        == 0
    )


def test_incremental_equals_full_refresh_late_file(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_on_time",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),  # due 2026-04-06
        source_lsn=100,
    )
    _insert_attempt(
        lake,
        attempt_id="att_2",
        connector_transaction_id="tx_late",
        amount=200000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 4, 0, tzinfo=UTC),  # due 2026-04-06
        source_lsn=101,
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_on_time", gross="100000", fee="3250"),
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, 3250),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 6, 0, 0, tzinfo=UTC),
    )
    prev = _run_recon_build(lake, target_dir, as_of="2026-04-07")
    assert dict(
        trino.query(
            f"SELECT external_ref, status FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )
    ) == {"tx_on_time": "matched", "tx_late": "missing_in_file"}

    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b2",
        batch_id="20260408",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_late", gross="200000", fee="5500"),
            _sb_line("payout_2", event_code="I0400", direction="DR", gross="194500", fee="0"),
        ],
        sf=(200000, 194500, 5500),
        delivered_at=datetime(2026, 4, 7, 23, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 8, 0, 0, tzinfo=UTC),
    )
    _run_recon_build(lake, target_dir, as_of="2026-04-08", prev_state=prev)
    _assert_recon_matches_full_refresh(lake, target_dir, as_of="2026-04-08")


def test_incremental_equals_full_refresh_out_of_order_correction(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_corr",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),
        source_lsn=100,
    )
    _insert_attempt(
        lake,
        attempt_id="att_2",
        connector_transaction_id="tx_dup_ooo",
        amount=200000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 2, 3, 0, tzinfo=UTC),
        source_lsn=101,
    )
    # Run 1 ingests the NEWER correction first (delivered Apr 7) and later file Apr 8
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "v2",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_corr", gross="100000", fee="3250"),
            _sb_line("payout_v2", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, 3250),
        delivered_at=datetime(2026, 4, 6, 23, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 8, 1, 0, tzinfo=UTC),
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "d8",
        batch_id="20260408",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_dup_ooo", gross="200000", fee="5500"),
            _sb_line("payout_d8", event_code="I0400", direction="DR", gross="194500", fee="0"),
        ],
        sf=(200000, 194500, 5500),
        delivered_at=datetime(2026, 4, 7, 23, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 8, 1, 5, tzinfo=UTC),
    )
    prev = _run_recon_build(lake, target_dir, as_of="2026-04-10")

    # Run 2 ingests OLDER original for 20260406 (must NOT overwrite v2) AND OLDER file Apr 7 with tx_dup_ooo
    # (must become the original 'matched' line, turning Apr 8 into 'duplicate').
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "v1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_corr", gross="99999", fee="3250"),
            _sb_line("payout_v1", event_code="I0400", direction="DR", gross="96749", fee="0"),
        ],
        sf=(99999, 96749, 3250),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 9, 1, 0, tzinfo=UTC),
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "d7",
        batch_id="20260407",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_dup_ooo", gross="200000", fee="5500"),
            _sb_line("payout_d7", event_code="I0400", direction="DR", gross="194500", fee="0"),
        ],
        sf=(200000, 194500, 5500),
        delivered_at=datetime(2026, 4, 6, 23, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 9, 1, 5, tzinfo=UTC),
    )
    _run_recon_build(lake, target_dir, as_of="2026-04-10", prev_state=prev)
    _assert_recon_matches_full_refresh(lake, target_dir, as_of="2026-04-10")


def test_correction_recomputes_keys_only_in_old_batch(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    for idx, tx_id in enumerate(("tx_shared", "tx_old_p1", "tx_old_p2"), start=1):
        _insert_attempt(
            lake,
            attempt_id=f"att_{idx}",
            connector_transaction_id=tx_id,
            amount=100000,
            card_network="Visa",
            modified_at_utc=datetime(2026, 4, 1, idx, 0, tzinfo=UTC),  # due 2026-04-06
            source_lsn=100 + idx,
        )
    # Also duplicate tx_old_p2 in another batch 20260407 so we verify duplicate -> matched transition!
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "v1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_shared", gross="100000", fee="3250"),
            _sb_line("tx_old_p1", gross="100000", fee="3250"),
        ],
        sf=(200000, 0, 6500),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 6, 0, 0, tzinfo=UTC),
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "v1",
        batch_id="20260406",
        part=2,
        sb_raw_lines=[
            _sb_line("tx_old_p2", gross="100000", fee="3250"),
            _sb_line("payout_v1", event_code="I0400", direction="DR", gross="290250", fee="0"),
        ],
        sf=(100000, 290250, 3250),
        delivered_at=datetime(2026, 4, 5, 23, 5, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 6, 0, 5, tzinfo=UTC),
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "other",
        batch_id="20260407",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_old_p2", gross="100000", fee="3250"),
            _sb_line("payout_other", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, 3250),
        delivered_at=datetime(2026, 4, 6, 23, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 7, 0, 0, tzinfo=UTC),
    )
    prev = _run_recon_build(lake, target_dir, as_of="2026-04-07")

    # 1-part correction replaces 2-part batch 20260406, dropping tx_old_p1 and tx_old_p2
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "v2",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_shared", gross="100000", fee="3250"),
            _sb_line("payout_v2", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, 3250),
        delivered_at=datetime(2026, 4, 7, 4, 0, tzinfo=UTC),  # 2026-04-07 11:00 VN
        ingested_at=datetime(2026, 4, 7, 5, 0, tzinfo=UTC),
    )
    _run_recon_build(lake, target_dir, as_of="2026-04-07", prev_state=prev, build=True)

    statuses = dict(
        trino.query(
            f"SELECT external_ref, status FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )
    )
    assert statuses == {
        "tx_shared": "matched",
        "tx_old_p1": "missing_in_file",
        "tx_old_p2": "matched",
    }
    _assert_recon_matches_full_refresh(lake, target_dir, as_of="2026-04-07")


def test_incremental_equals_full_refresh_new_capture_between_runs(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_1",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),
        source_lsn=100,
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_1", gross="100000", fee="3250"),
            _sb_line("tx_delayed_cdc", gross="100000", fee="3250"),
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="193500", fee="0"),
        ],
        sf=(200000, 193500, 6500),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),
    )
    prev = _run_recon_build(lake, target_dir, as_of="2026-04-06")

    _insert_attempt(
        lake,
        attempt_id="att_2",
        connector_transaction_id="tx_2",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 2, 3, 0, tzinfo=UTC),
        source_lsn=101,
    )
    _insert_attempt(
        lake,
        attempt_id="att_3",
        connector_transaction_id="tx_delayed_cdc",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 4, 0, tzinfo=UTC),
        source_lsn=102,
    )
    _run_recon_build(lake, target_dir, as_of="2026-04-07", prev_state=prev, build=True)
    _assert_recon_matches_full_refresh(lake, target_dir, as_of="2026-04-07")


def test_incremental_equals_full_refresh_pending_turns_missing_when_as_of_advances(
    recon_env,
) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_due_apr6",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),  # due 2026-04-06
        source_lsn=100,
    )
    _insert_attempt(
        lake,
        attempt_id="att_2",
        connector_transaction_id="tx_due_apr7",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 2, 3, 0, tzinfo=UTC),  # due 2026-04-07
        source_lsn=101,
    )
    prev = _run_recon_build(lake, target_dir, as_of="2026-04-06")
    assert dict(
        trino.query(
            f"SELECT external_ref, status FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )
    ) == {"tx_due_apr6": "pending", "tx_due_apr7": "pending"}

    _run_recon_build(lake, target_dir, as_of="2026-04-07", prev_state=prev, build=True)
    assert dict(
        trino.query(
            f"SELECT external_ref, status FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )
    ) == {"tx_due_apr6": "missing_in_file", "tx_due_apr7": "pending"}
    _assert_recon_matches_full_refresh(lake, target_dir, as_of="2026-04-07")


def test_incremental_equals_full_refresh_as_of_advance_reveals_ingested_file(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_old_only",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),  # due 2026-04-06
        source_lsn=100,
    )
    _insert_attempt(
        lake,
        attempt_id="att_2",
        connector_transaction_id="tx_revealed",
        amount=200000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 2, 3, 0, tzinfo=UTC),  # due 2026-04-07
        source_lsn=101,
    )
    # Ingest BOTH files before Run 1: v1 delivered Apr 6, v2 correction (dropping tx_old_only) delivered Apr 7
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "v1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_old_only", gross="100000", fee="3250"),
            _sb_line("payout_v1", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, 3250),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),  # 2026-04-06 VN
        ingested_at=datetime(2026, 4, 8, 0, 0, tzinfo=UTC),
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "v2",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_revealed", gross="200000", fee="5500"),
            _sb_line("payout_v2", event_code="I0400", direction="DR", gross="194500", fee="0"),
        ],
        sf=(200000, 194500, 5500),
        delivered_at=datetime(2026, 4, 6, 23, 0, tzinfo=UTC),  # 2026-04-07 VN
        ingested_at=datetime(2026, 4, 8, 0, 1, tzinfo=UTC),
    )

    prev = _run_recon_build(lake, target_dir, as_of="2026-04-06")
    # Run 2 advances as_of with NO new file ingested
    _run_recon_build(lake, target_dir, as_of="2026-04-07", prev_state=prev, build=True)
    _assert_recon_matches_full_refresh(lake, target_dir, as_of="2026-04-07")


def test_incremental_equals_full_refresh_connector_cost_change_recomputes_keys(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(
        catalog,
        lake.raw_namespace,
        root,
        datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 1, 1, 0, 1, tzinfo=UTC),
    )
    _insert_attempt(
        lake,
        attempt_id="att_mar",
        connector_transaction_id="tx_mar",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 3, 30, 3, 0, tzinfo=UTC),  # event_date 2026-03-30, fee 3100
        source_lsn=100,
    )
    _insert_attempt(
        lake,
        attempt_id="att_apr",
        connector_transaction_id="tx_apr",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(
            2026, 4, 2, 3, 0, tzinfo=UTC
        ),  # event_date 2026-04-02, fee 3250 -> 3500
        source_lsn=101,
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260402",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_mar", gross="100000", fee="3100"),
            _sb_line("payout_mar", event_code="I0400", direction="DR", gross="96900", fee="0"),
        ],
        sf=(100000, 96900, 3100),
        delivered_at=datetime(2026, 4, 1, 23, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 2, 0, 0, tzinfo=UTC),
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b2",
        batch_id="20260407",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_apr", gross="100000", fee="3250"),
            _sb_line("payout_apr", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, 3250),
        delivered_at=datetime(2026, 4, 6, 23, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 7, 0, 0, tzinfo=UTC),
    )
    prev = _run_recon_build(lake, target_dir, as_of="2026-04-07")

    # Updated connector_cost changes Visa rate effective 2026-04-01 from 2.2500 to 2.5000 (fee 3500)
    updated_cost = _default_connector_cost_csv().replace(
        b"ibis,Visa,,,BLENDED,2.2500,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,reference_pattern",
        b"ibis,Visa,,,BLENDED,2.5000,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,reference_pattern",
    )
    cost_v2 = _write_file(
        root / "reference" / "connector_cost" / "connector_cost_20260408.csv",
        updated_cost,
        datetime(2026, 4, 7, 23, 0, tzinfo=UTC),
    )
    ingest_file(catalog, lake.raw_namespace, root, cost_v2, datetime(2026, 4, 8, 0, 0, tzinfo=UTC))

    _run_recon_build(lake, target_dir, as_of="2026-04-08", prev_state=prev)
    rows = dict(
        (r[0], (r[1], r[2], r[3]))
        for r in trino.query(
            f"SELECT external_ref, expected_fee_minor, status, diff_type "
            f"FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )
    )
    assert rows == {
        "tx_mar": (3100, "matched", None),
        "tx_apr": (3500, "matched_with_diff", "fee"),
    }
    _assert_recon_matches_full_refresh(lake, target_dir, as_of="2026-04-08")


def test_second_run_without_new_input_merges_zero_rows(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_1",
        amount=100000,
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),
        source_lsn=100,
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_1", gross="100000", fee="3250"),
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, 3250),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),
    )
    prev = _run_recon_build(lake, target_dir, as_of="2026-04-06")

    core_ns = lake.namespaces[2]
    tables = ("money_event", "recon_internal", "recon_file_line")
    snaps_before = {
        tbl: trino.query(
            f'SELECT snapshot_id, summary FROM iceberg.{core_ns}."{tbl}$snapshots" '
            f"ORDER BY committed_at DESC",
            SETTINGS.trino_url,
        )
        for tbl in tables
    }

    _run_recon_build(lake, target_dir, as_of="2026-04-06", prev_state=prev)

    snaps_after = {
        tbl: trino.query(
            f'SELECT snapshot_id, summary FROM iceberg.{core_ns}."{tbl}$snapshots" '
            f"ORDER BY committed_at DESC",
            SETTINGS.trino_url,
        )
        for tbl in tables
    }
    for tbl in tables:
        if len(snaps_after[tbl]) == len(snaps_before[tbl]):
            assert snaps_after[tbl][0][0] == snaps_before[tbl][0][0]
        else:
            latest_summary = snaps_after[tbl][0][1]
            assert int(latest_summary.get("added-records", "0")) == 0
            assert int(latest_summary.get("deleted-records", "0")) == 0
            assert int(latest_summary.get("changed-partition-count", "0")) == 0


def test_payout_warn_on_mismatch(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_1", gross="100000", fee="3250"),
            # Payout does not match net (96750 vs 90000) -> dbt test must WARN, not ERROR.
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="90000", fee="0"),
        ],
        sf=(100000, 90000, 3250),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),
    )
    output = _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-06", "ci_guards": True},
    )
    assert "batch_net_equals_payout" in output and "WARN 1" in output, output


# ---------------------------------------------------------------------------------------------
# Kestrel and Heron rules (Lát B Task 12). Written for the shared Trino; run with the lake suite.
# ---------------------------------------------------------------------------------------------

_COST_HEADER = (
    "connector,card_scheme,region_type,card_funding,pricing_model,expected_fee_pct,interchange_pct,"
    "scheme_fee_pct,markup_pct,expected_fixed_fee_minor,fx_fee_pct,chargeback_fee_minor,currency,"
    "settlement_delay_days,new_merchant_delay_days,day_cutoff_tz,effective_from,effective_to,data_origin"
)
# Kestrel IC++ rows reproduce the rounding vectors of simulator/README.md (Lát A §5.2): VND
# 1.55 + 0.12 + 0.35 = 2.02; USD 1.55 + 0.97 + 0.40 + fx 0.50 (fx joins the total only).
_KH_COST_ROWS = (
    "kestrel,Visa,,,IC_PLUS_PLUS,2.0200,1.5500,0.1200,0.3500,0,0,0,VND,1,7,Asia/Ho_Chi_Minh,2026-01-01,,simulated",
    "kestrel,Visa,,,IC_PLUS_PLUS,2.9200,1.5500,0.9700,0.4000,0,0.5000,1000,USD,1,7,Asia/Ho_Chi_Minh,2026-01-01,,simulated",
    "heron,Visa,,,BLENDED,2.5000,,,,0,0,0,VND,2,7,UTC,2026-01-01,,simulated",
)
_KESTREL_HEADER = (
    "Company Account,Merchant Account,Psp Reference,Merchant Reference,Payment Method,Creation Date,"
    "Type,Modification Reference,Gross Currency,Gross Debit (GC),Gross Credit (GC),Exchange Rate,"
    "Net Currency,Net Debit (NC),Net Credit (NC),Commission (NC),Markup (NC),Scheme Fees (NC),"
    "Interchange (NC),Payment Method Variant,Modification Merchant Reference,Batch Number,"
    "Reserved4,Reserved5,Reserved6,Reserved7,Reserved8,Reserved9,Reserved10"
)
_HERON_HEADER = (
    "automatic_payout_id,automatic_payout_effective_at,balance_transaction_id,charge_id,source_id,"
    "payment_intent_id,reporting_category,description,gross,fee,net,currency,created,available_on,"
    "card_brand,card_country,card_funding"
)
_REF_VCB = "25252.5253"  # x (1 - 0.01) = 25000.0000, the rate of the USD vector


def _kh_env(catalog, lake, root: Path) -> None:
    """Reference snapshots: Kestrel/Heron tariffs, calendar and the VCB USD->VND rate of 2026-04-01."""
    delivered = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    cost = ("\n".join([_COST_HEADER, *_KH_COST_ROWS]) + "\n").encode()
    _seed_refs(catalog, lake.raw_namespace, root, delivered, cost_csv=cost)
    fx = _write_file(
        root / "reference" / "fx_rate" / "fx_rate_20260101.csv",
        (
            "rate_date,base_currency,quote_currency,rate,source,data_origin\n"
            f"2026-04-01,USD,VND,{_REF_VCB},vcb,simulated\n"
        ).encode(),
        delivered,
    )
    ingest_file(catalog, lake.raw_namespace, root, fx, delivered + timedelta(minutes=1))


def _kline(typ, ref, *, gross, cur="VND", rate="", ic="", sch="", mk="", sign="cr") -> str:
    gdr, gcr = ("", gross) if sign == "cr" else (gross, "")
    fields = [
        "KestrelPSP", "m_1", f"psp_{ref}", "", "visa", "2026-04-01T03:00:00Z", typ, ref, cur,
        gdr, gcr, rate, "VND", "", "0", "", mk, sch, ic, "", "", "7", "", "", "", "", "", "", "",
    ]  # fmt: skip
    return ",".join(str(f) for f in fields)


def _kfile(catalog, lake, root: Path, rows: list[str], delivered: datetime, part: int = 1) -> None:
    # Split files skip the whole-file payout check, so no MerchantPayout row is needed here.
    name = f"settlement_detail_report_2026-04-02_part{part}.csv"
    path = _write_file(
        root / "kestrel" / name, ("\n".join([_KESTREL_HEADER, *rows]) + "\n").encode(), delivered
    )
    res = ingest_file(catalog, lake.raw_namespace, root, path, delivered + timedelta(minutes=1))
    assert res.status == "loaded", res


def _recon_rows(lake) -> dict[str, tuple]:
    return {
        r[0]: tuple(r[1:])
        for r in trino.query(
            "SELECT external_ref, status, diff_type, due_date "
            f"FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )
    }


def test_kestrel_cross_currency_fee_rounding_vectors_fee_and_fx_diffs(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _kh_env(catalog, lake, root)
    t = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)
    cases = [  # (attempt id / ref, currency, amount)
        ("k_vnd", "VND", 1_000_000),
        ("k_vnd_bad", "VND", 1_000_000),
        ("k_usd", "USD", 10_000),
        ("k_usd_fee", "USD", 10_000),
        ("k_usd_fx", "USD", 10_000),
    ]
    for lsn, (ref, cur, amount) in enumerate(cases, start=100):
        _insert_attempt(
            lake, attempt_id=f"att_{ref}", connector_transaction_id=ref, amount=amount,
            currency=cur, connector="kestrel", modified_at_utc=t, source_lsn=lsn,
        )  # fmt: skip
    _kfile(
        catalog,
        lake,
        root,
        [
            # Vector rows of simulator/README.md: VND 20.200 = 15.500 + 1.200 + 3.500.
            _kline("Settled", "k_vnd", gross="1000000", ic="15500", sch="1200", mk="3500"),
            _kline("Settled", "k_vnd_bad", gross="1000000", ic="15500", sch="1200", mk="3600"),
            # USD vector: 85.500 VND = 38.750 + 24.250 + 22.500 at rate 25000.0000.
            _kline("Settled", "k_usd", gross="10000", cur="USD", rate="25000.0000", ic="38750", sch="24250", mk="22500"),
            # Fee off by 1.000 VND, correct rate -> fee.
            _kline("Settled", "k_usd_fee", gross="10000", cur="USD", rate="25000.0000", ic="38750", sch="24250", mk="23500"),
            # Rate 24000 (reference 25000), fee computed consistently with the line's own rate -> fx:
            # 342 cents x 240 = 82.080 = 37.200 + 23.280 + 21.600.
            _kline("Settled", "k_usd_fx", gross="10000", cur="USD", rate="24000.0000", ic="37200", sch="23280", mk="21600"),
        ],
        datetime(2026, 4, 1, 23, 0, tzinfo=UTC),
    )  # fmt: skip
    prev = _run_recon_build(lake, target_dir, as_of="2026-04-03")
    rows = _recon_rows(lake)
    assert {k: v[:2] for k, v in rows.items()} == {
        "k_vnd": ("matched", None),
        "k_vnd_bad": ("matched_with_diff", "fee"),
        "k_usd": ("matched", None),
        "k_usd_fee": ("matched_with_diff", "fee"),
        "k_usd_fx": ("matched_with_diff", "fx"),
    }
    # Two runs in a row change nothing, and incremental equals full-refresh.
    _run_recon_build(lake, target_dir, as_of="2026-04-03", prev_state=prev)
    assert _recon_rows(lake) == rows
    _assert_recon_matches_full_refresh(lake, target_dir, as_of="2026-04-03")


def test_fee_downgrade_needs_all_three_conditions(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _kh_env(catalog, lake, root)
    auth = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)
    lsn = 100
    # (ref, hours between authorize and capture)
    for ref, hours in (("d_ok", 50), ("d_early", 10), ("d_wrong_ic", 50), ("d_plain", 50)):
        _insert_attempt(
            lake, attempt_id=f"att_{ref}", connector_transaction_id=ref, amount=1_000_000,
            status="authorized", connector="kestrel", modified_at_utc=auth, source_lsn=lsn,
        )  # fmt: skip
        _insert_attempt(
            lake, attempt_id=f"att_{ref}", connector_transaction_id=ref, amount=1_000_000,
            status="charged", connector="kestrel", modified_at_utc=auth + timedelta(hours=hours),
            source_lsn=lsn + 1,
        )  # fmt: skip
        lsn += 2
    _kfile(
        catalog,
        lake,
        root,
        [
            # Vector: interchange x 1.5 -> 23.250, total 27.950, markup 3.500 unchanged.
            _kline("Settled", "d_ok", gross="1000000", ic="23250", sch="1200", mk="3500"),
            _kline("Settled", "d_early", gross="1000000", ic="23250", sch="1200", mk="3500"),
            _kline("Settled", "d_wrong_ic", gross="1000000", ic="18000", sch="1200", mk="6750"),
            _kline("Settled", "d_plain", gross="1000000", ic="15500", sch="1200", mk="3500"),
        ],
        datetime(2026, 4, 3, 23, 0, tzinfo=UTC),
    )  # fmt: skip
    _run_recon_build(lake, target_dir, as_of="2026-04-06")
    got = {k: v[:2] for k, v in _recon_rows(lake).items()}
    assert got == {
        "d_ok": ("matched_with_diff", "fee_downgrade"),
        "d_early": ("matched_with_diff", "fee"),  # capture within 48 h: not a downgrade
        "d_wrong_ic": ("matched_with_diff", "fee"),  # interchange is not expected x 1.5
        "d_plain": ("matched", None),  # no fee difference, so no downgrade even if late
    }


def test_reserve_adjustment_not_applicable_and_heron_utc_cutoff_due_date(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _kh_env(catalog, lake, root)
    # 2026-04-01 18:00 UTC = 2026-04-02 01:00 VN: the Heron contract day is the UTC day, 04-01,
    # so due = 04-01 + 2 business days = 04-03 (Kestrel/VN rules would give 04-06 or later).
    _insert_attempt(
        lake, attempt_id="att_h", connector_transaction_id="h_1", amount=100_000,
        connector="heron", modified_at_utc=datetime(2026, 4, 1, 18, 0, tzinfo=UTC), source_lsn=100,
    )  # fmt: skip
    _kfile(
        catalog,
        lake,
        root,
        [_kline("ReserveAdjustment", "RSV-m_1-2026-04-01", gross="10000", sign="dr")],
        datetime(2026, 4, 1, 23, 0, tzinfo=UTC),
    )
    heron = _write_file(
        root / "heron" / "payout_reconciliation_itemized_2026-04-03.csv",
        (
            _HERON_HEADER
            + "\npo_20260403_VND,2026-04-03 00:00:00,txn_1,ch_1,h_1,,charge,charge h_1,100000,2500,97500,"
            "VND,2026-04-01 18:00:00,2026-04-03,visa,,\n"
        ).encode(),
        datetime(2026, 4, 3, 2, 0, tzinfo=UTC),
    )
    ingest_file(catalog, lake.raw_namespace, root, heron, datetime(2026, 4, 3, 2, 1, tzinfo=UTC))
    _run_recon_build(lake, target_dir, as_of="2026-04-03")

    assert _recon_rows(lake) == {"h_1": ("matched", None, date(2026, 4, 3))}
    contract_day = trino.query(
        f"SELECT event_date_vn, event_date_contract FROM {qualified('core', 'money_event', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert contract_day == [(date(2026, 4, 2), date(2026, 4, 1))]
    file_rows = {
        (r[0], r[1])
        for r in trino.query(
            f"SELECT event_type, status FROM {qualified('core', 'recon_file_line', lake.prefix)}",
            SETTINGS.trino_url,
        )
    }
    # Reserve lines are batch-level: not_applicable, never missing_internal; no internal row for them.
    assert file_rows == {("reserve_adjustment", "not_applicable"), ("settled", "matched")}
