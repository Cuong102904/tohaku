"""Integration tests for Task 12: recon_verify_job against live Trino and Lakekeeper."""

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

import pytest
import yaml
from dagster import AssetCheckSeverity, DagsterInstance
from support.lake import LakeFixture
from support.runid import new_run_id

from tohaku_lake import trino
from tohaku_lake.definitions import defs
from tohaku_lake.landing.ibis import SB_FIELDS
from tohaku_lake.landing.ingest import ingest_file
from tohaku_lake.landing.store import ensure_tables, rest_catalog
from tohaku_lake.resources import LakeResource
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
    date(2026, 4, 26): "Hung Kings' Commemoration Day",
    date(2026, 4, 27): "Hung Kings' Commemoration Day (Observed)",
    date(2026, 4, 30): "Reunification Day",
    date(2026, 5, 1): "International Workers' Day",
}


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _trino_ts_utc_literal(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f UTC")


def _sb_line(
    tx_id: str,
    *,
    event_code: str = "I0001",
    direction: str = "CR",
    gross: str = "100000",
    fee: str = "3250",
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
            event_code,
            "2026-04-01T00:00:00Z",
            "2026-04-01T03:00:00Z",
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


def _make_stl(
    *, batch_id: str, part: int, sb_raw_lines: list[str], sf: tuple[int, int, int]
) -> bytes:
    file_name = f"STL-{batch_id}.{part:02d}.002.CSV"
    batch_date = f"{batch_id[:4]}-{batch_id[4:6]}-{batch_id[6:8]}"
    part_str = f"{part:02d}"
    count = len(sb_raw_lines)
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


def _dbt(lake: LakeFixture, target_dir: Path, *args: str, variables: dict | None = None) -> None:
    merged = {"schema_prefix": lake.prefix, **(variables or {})}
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
        json.dumps(merged),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, cwd=DBT_PROJECT)
    assert res.returncode == 0, f"dbt {args} failed:\n{res.stdout}\n{res.stderr}"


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
    trino.execute(
        f"CREATE TABLE IF NOT EXISTS iceberg.{events_ns}.payment_attempt ({', '.join(cols)})",
        SETTINGS.trino_url,
    )


def _insert_attempt(
    lake: LakeFixture,
    *,
    attempt_id: str,
    connector_transaction_id: str,
    modified_at_utc: datetime,
    source_lsn: int,
) -> None:
    events_ns = lake.namespaces[1]
    mod_lit = modified_at_utc.replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S.%f")
    kafka_ts_lit = _trino_ts_utc_literal(modified_at_utc)
    sql = (
        f"INSERT INTO iceberg.{events_ns}.payment_attempt ("
        "payment_id, merchant_id, attempt_id, status, amount, currency, "
        "connector, connector_transaction_id, modified_at, created_at, card_network, "
        "op, is_deleted, source_lsn, source_ts, source_txid, source_snapshot, "
        "kafka_offset, kafka_ts, raw_snapshot_id, raw_committed_at, events_loaded_at"
        ") VALUES ("
        f"{_sql_literal('pay_' + attempt_id)}, 'm_1', {_sql_literal(attempt_id)}, "
        f"'charged', 100000, 'VND', 'ibis', {_sql_literal(connector_transaction_id)}, "
        f"TIMESTAMP '{mod_lit}', TIMESTAMP '{mod_lit}', 'Visa', "
        f"'u', false, {source_lsn}, TIMESTAMP '{mod_lit}', 1, 'false', {source_lsn}, "
        f"CAST('{kafka_ts_lit}' AS timestamp(6) with time zone), 1, "
        f"CAST('{kafka_ts_lit}' AS timestamp(6) with time zone), "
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
    ]
    return ("\n".join(lines) + "\n").encode("utf-8")


def _default_calendar_csv(start: date = date(2026, 3, 25), end: date = date(2026, 4, 20)) -> bytes:
    lines = ["date,is_business_day,holiday_name,data_origin"]
    cur = start
    while cur <= end:
        holiday = _VN_HOLIDAYS.get(cur, "")
        is_bday = "true" if (cur.weekday() < 5 and not holiday) else "false"
        lines.append(f"{cur.isoformat()},{is_bday},{holiday},simulated")
        cur += timedelta(days=1)
    return ("\n".join(lines) + "\n").encode("utf-8")


def _schema_exists(schema_name: str) -> bool:
    rows = trino.query(
        f"SELECT schema_name FROM iceberg.information_schema.schemata WHERE schema_name = '{schema_name}'",
        SETTINGS.trino_url,
    )
    return len(rows) > 0


@pytest.fixture
def verify_env(tmp_path: Path) -> Iterator[tuple[LakeFixture, Path]]:
    fixture = LakeFixture(new_run_id())
    fixture.create_namespaces()
    catalog = rest_catalog(settings=SETTINGS)
    ensure_tables(catalog, fixture.raw_namespace)
    _create_events_payment_attempt(fixture)

    root = tmp_path / "landing"
    target_dir = tmp_path / "dbt_target"
    _dbt(fixture, target_dir, "run", "--select", "stg_payment_attempt")

    ref_ts = datetime(2026, 4, 1, 0, 0, tzinfo=UTC)
    cost_path = _write_file(
        root / "reference" / "connector_cost" / "connector_cost_20260401.csv",
        _default_connector_cost_csv(),
        ref_ts,
    )
    cal_path = _write_file(
        root / "reference" / "business_calendar" / "business_calendar_20260401.csv",
        _default_calendar_csv(),
        ref_ts,
    )
    ingest_file(catalog, fixture.raw_namespace, root, cost_path, ref_ts + timedelta(minutes=1))
    ingest_file(catalog, fixture.raw_namespace, root, cal_path, ref_ts + timedelta(minutes=1))

    _insert_attempt(
        fixture,
        attempt_id="att_1",
        connector_transaction_id="tx_verify_1",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),
        source_lsn=100,
    )
    stl_ts = datetime(2026, 4, 5, 23, 0, tzinfo=UTC)
    stl_path = _write_file(
        root / "ibis" / "STL-20260406.01.002.CSV",
        _make_stl(
            batch_id="20260406",
            part=1,
            sb_raw_lines=[
                _sb_line("tx_verify_1", gross="100000", fee="3250"),
                _sb_line("payout_1", event_code="I0400", direction="DR", gross="96750", fee="0"),
            ],
            sf=(100000, 96750, 3250),
        ),
        stl_ts,
    )
    ingest_file(catalog, fixture.raw_namespace, root, stl_path, stl_ts + timedelta(minutes=1))

    _dbt(
        fixture,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-06", "ci_guards": True},
    )

    try:
        yield fixture, root
    finally:
        verify_ns = f"{fixture.prefix}core_verify"
        if _schema_exists(verify_ns):
            fixture._drop_namespace(verify_ns)
        fixture.drop_namespaces()


def test_recon_verify_job_passes_when_matching_and_fails_on_drift(
    verify_env: tuple[LakeFixture, Path],
) -> None:
    lake_fixture, landing_root = verify_env
    lake_resource = LakeResource(
        trino_url=SETTINGS.trino_url,
        kafka_bootstrap=SETTINGS.kafka_bootstrap,
        topic_prefix=SETTINGS.topic_prefix,
        sink_connector=SETTINGS.sink_connector,
        schema_prefix=lake_fixture.prefix,
        landing_dir=str(landing_root),
        lakekeeper_url=SETTINGS.lakekeeper_url,
        warehouse=SETTINGS.warehouse,
    )
    verify_ns = f"{lake_fixture.prefix}core_verify"
    verify_job = defs.resolve_job_def("recon_verify_job")

    with DagsterInstance.ephemeral() as instance:
        ok_result = verify_job.execute_in_process(
            resources={"lake": lake_resource},
            instance=instance,
        )
    assert ok_result.success
    ok_eval = ok_result.get_asset_check_evaluations()[0]
    assert ok_eval.check_name == "recon_incremental_matches_full_refresh"
    assert ok_eval.passed is True
    assert ok_eval.metadata["diff_rows_by_table"].value == {
        "recon_capture_event": 0,
        "recon_internal": 0,
        "recon_file_line": 0,
    }
    assert not _schema_exists(verify_ns)

    # Plant intentional drift in main core.recon_internal so incremental diverges from full-refresh.
    recon_internal_tbl = qualified("core", "recon_internal", lake_fixture.prefix)
    trino.execute(
        f"UPDATE {recon_internal_tbl} SET status = 'missing_in_file' "
        "WHERE connector_transaction_id = 'tx_verify_1'",
        SETTINGS.trino_url,
    )

    with DagsterInstance.ephemeral() as instance:
        drift_result = verify_job.execute_in_process(
            resources={"lake": lake_resource},
            instance=instance,
        )
    assert drift_result.success
    drift_eval = drift_result.get_asset_check_evaluations()[0]
    assert drift_eval.check_name == "recon_incremental_matches_full_refresh"
    assert drift_eval.passed is False
    assert drift_eval.severity == AssetCheckSeverity.ERROR
    assert drift_eval.metadata["diff_rows_by_table"].value["recon_internal"] == 2
    assert not _schema_exists(verify_ns)
