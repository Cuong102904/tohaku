"""Dagster landing ingest, landing sensor, recon_dbt split, and landing checks (no stack)."""

from __future__ import annotations

import csv
import io
import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from dagster import (
    AssetKey,
    AssetSelection,
    DagsterInstance,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    RunRequest,
    SkipReason,
    build_sensor_context,
    evaluate_automation_conditions,
)
from dagster_dbt import DbtCliResource, dbt_assets
from pyiceberg.catalog.sql import SqlCatalog

from tohaku_lake.landing import ingest, store
from tohaku_lake.landing.store import RAW_TABLES, ensure_tables
from tohaku_lake.resources import LakeResource


def _make_stl(sb_raw_lines: list[str], *, sf: tuple[int, int, int], sc: int) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_NONNUMERIC, lineterminator="\n")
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
        buf.write(raw + "\n")
    writer.writerow(["SF", *sf])
    writer.writerow(["SC", sc])
    writer.writerow(["RF", *sf])
    writer.writerow(["RC", sc])
    writer.writerow(["FF", sc])
    return buf.getvalue().encode("utf-8")


def _sb_line(tx_id: str = "tx_1", gross: str = "10000", fee: str = "200") -> str:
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
            "CR",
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


def _write_file(path: Path, data: bytes, delivered_at: datetime) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    ts = delivered_at.astimezone(UTC).timestamp()
    os.utime(path, (ts, ts))
    return path


def _temp_catalog(tmp_path: Path) -> SqlCatalog:
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    return SqlCatalog(
        "test",
        **{
            "uri": f"sqlite:///{tmp_path / 'catalog.db'}",
            "warehouse": warehouse.as_uri(),
        },
    )


def _lake_resource(landing_dir: Path, prefix: str = "") -> LakeResource:
    return LakeResource(
        trino_url="http://127.0.0.1:18080",
        kafka_bootstrap="127.0.0.1:19092",
        topic_prefix="tohaku.oltp",
        sink_connector="tohaku-iceberg-cdc",
        schema_prefix=prefix,
        landing_dir=str(landing_dir),
    )


def _tick(sensor_def, lake: LakeResource, cursor: str | None = None):
    ctx = build_sensor_context(cursor=cursor, resources={"lake": lake})
    return sensor_def(ctx), ctx


def test_sensor_requests_run_when_new_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from tohaku_lake import assets_landing

    catalog = _temp_catalog(tmp_path)
    ensure_tables(catalog, "raw")
    monkeypatch.setattr(assets_landing, "_catalog_from_lake", lambda _lake: catalog)

    root = tmp_path / "landing"
    _write_file(
        root / "ibis" / "STL-20260401.01.002.CSV",
        _make_stl([_sb_line()], sf=(10000, 0, 200), sc=1),
        datetime(2026, 4, 1, 23, 0, tzinfo=UTC),
    )

    result, ctx = _tick(assets_landing.landing_sensor, _lake_resource(root))
    assert isinstance(result, RunRequest)
    assert result.tags["tohaku/landing"] == "1"
    assert result.run_key is not None
    # Pending file must NOT be written into cursor before ingest commits to raw.landing_file.
    cursor_data = json.loads(ctx.cursor or "{}")
    assert "ibis/STL-20260401.01.002.CSV" not in cursor_data.get("files", {})


def test_sensor_skips_when_nothing_new(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from tohaku_lake import assets_landing

    catalog = _temp_catalog(tmp_path)
    ensure_tables(catalog, "raw")
    monkeypatch.setattr(assets_landing, "_catalog_from_lake", lambda _lake: catalog)

    root = tmp_path / "landing"
    # Empty directory -> SkipReason
    res_empty, _ = _tick(assets_landing.landing_sensor, _lake_resource(root))
    assert isinstance(res_empty, SkipReason)

    # Ingest one file, then tick sensor -> confirms from raw.landing_file, updates cursor, skips
    path = _write_file(
        root / "ibis" / "STL-20260401.01.002.CSV",
        _make_stl([_sb_line()], sf=(10000, 0, 200), sc=1),
        datetime(2026, 4, 1, 23, 0, tzinfo=UTC),
    )
    ingest.ingest_file(catalog, "raw", root, path, datetime(2026, 4, 2, 0, 0, tzinfo=UTC))

    res_seen, ctx = _tick(assets_landing.landing_sensor, _lake_resource(root))
    assert isinstance(res_seen, SkipReason)
    assert "ibis/STL-20260401.01.002.CSV" in json.loads(ctx.cursor)["files"]


def test_sensor_skips_via_cursor_without_hashing_or_catalog(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tohaku_lake import assets_landing

    catalog = _temp_catalog(tmp_path)
    ensure_tables(catalog, "raw")
    monkeypatch.setattr(assets_landing, "_catalog_from_lake", lambda _lake: catalog)

    root = tmp_path / "landing"
    path = _write_file(
        root / "ibis" / "STL-20260401.01.002.CSV",
        _make_stl([_sb_line()], sf=(10000, 0, 200), sc=1),
        datetime(2026, 4, 1, 23, 0, tzinfo=UTC),
    )
    ingest.ingest_file(catalog, "raw", root, path, datetime(2026, 4, 2, 0, 0, tzinfo=UTC))

    # Sync cursor once on cold start
    res1, ctx1 = _tick(assets_landing.landing_sensor, _lake_resource(root))
    assert isinstance(res1, SkipReason)
    saved_cursor = ctx1.cursor
    assert saved_cursor is not None

    # Next tick with saved cursor MUST neither open files nor touch catalog/load_seen_files
    def forbid(*args, **kwargs):
        raise AssertionError("fast-path cursor skip must not hash files or query catalog")

    monkeypatch.setattr(assets_landing, "_catalog_from_lake", forbid)
    monkeypatch.setattr(assets_landing, "load_seen_files", forbid)
    monkeypatch.setattr(ingest, "_hash_file", forbid)
    monkeypatch.setattr(Path, "open", forbid)

    res2, _ = _tick(assets_landing.landing_sensor, _lake_resource(root), cursor=saved_cursor)
    assert isinstance(res2, SkipReason)


def test_sensor_rehashes_when_mtime_or_size_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tohaku_lake import assets_landing

    catalog = _temp_catalog(tmp_path)
    ensure_tables(catalog, "raw")
    monkeypatch.setattr(assets_landing, "_catalog_from_lake", lambda _lake: catalog)

    root = tmp_path / "landing"
    t1 = datetime(2026, 4, 1, 23, 0, tzinfo=UTC)
    path = _write_file(
        root / "ibis" / "STL-20260401.01.002.CSV",
        _make_stl([_sb_line()], sf=(10000, 0, 200), sc=1),
        t1,
    )
    ingest.ingest_file(catalog, "raw", root, path, datetime(2026, 4, 2, 0, 0, tzinfo=UTC))
    res1, ctx1 = _tick(assets_landing.landing_sensor, _lake_resource(root))
    assert isinstance(res1, SkipReason)

    # Replace file with new content and newer mtime -> cursor miss -> rehashes -> RunRequest
    _write_file(
        path,
        _make_stl([_sb_line("tx_2", "20000", "400")], sf=(20000, 0, 400), sc=1),
        t1 + timedelta(minutes=10),
    )
    res2, _ = _tick(assets_landing.landing_sensor, _lake_resource(root), cursor=ctx1.cursor)
    assert isinstance(res2, RunRequest)
    assert res2.run_key != ""


def test_sensor_cursor_not_updated_for_failed_ingest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tohaku_lake import assets_landing

    catalog = _temp_catalog(tmp_path)
    ensure_tables(catalog, "raw")
    monkeypatch.setattr(assets_landing, "_catalog_from_lake", lambda _lake: catalog)

    root = tmp_path / "landing"
    t1 = datetime(2026, 4, 1, 23, 0, tzinfo=UTC)
    f1 = _write_file(
        root / "ibis" / "STL-20260401.01.002.CSV",
        _make_stl([_sb_line("tx_1")], sf=(10000, 0, 200), sc=1),
        t1,
    )
    ingest.ingest_file(catalog, "raw", root, f1, datetime(2026, 4, 2, 0, 0, tzinfo=UTC))

    # Drop a second file and simulate failed ingest (writes ibis_stl_line only, crashes before landing_file)
    f2 = _write_file(
        root / "ibis" / "STL-20260402.01.002.CSV",
        _make_stl([_sb_line("tx_2")], sf=(10000, 0, 200), sc=1),
        t1 + timedelta(days=1),
    )
    original_append = store.append_rows

    def fail_landing_file(cat, ns, tbl, rows):
        if tbl == "landing_file":
            raise RuntimeError("catalog down")
        original_append(cat, ns, tbl, rows)

    monkeypatch.setattr(ingest.store, "append_rows", fail_landing_file)
    with pytest.raises(RuntimeError, match="catalog down"):
        ingest.ingest_file(catalog, "raw", root, f2, datetime(2026, 4, 2, 1, 0, tzinfo=UTC))
    monkeypatch.setattr(ingest.store, "append_rows", original_append)

    # Sensor tick sees f1 confirmed in raw.landing_file (added to cursor), f2 still pending (NOT in cursor)
    res, ctx = _tick(assets_landing.landing_sensor, _lake_resource(root))
    assert isinstance(res, RunRequest)
    cursor_files = json.loads(ctx.cursor or "{}").get("files", {})
    assert "ibis/STL-20260401.01.002.CSV" in cursor_files
    assert "ibis/STL-20260402.01.002.CSV" not in cursor_files

    # Next tick with that cursor STILL requests a run for f2
    res_retry, _ = _tick(assets_landing.landing_sensor, _lake_resource(root), cursor=ctx.cursor)
    assert isinstance(res_retry, RunRequest)
    assert res_retry.run_key == res.run_key


def test_sensor_run_key_stable_for_same_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tohaku_lake import assets_landing

    catalog = _temp_catalog(tmp_path)
    ensure_tables(catalog, "raw")
    monkeypatch.setattr(assets_landing, "_catalog_from_lake", lambda _lake: catalog)

    root = tmp_path / "landing"
    _write_file(
        root / "ibis" / "STL-20260401.01.002.CSV",
        _make_stl([_sb_line()], sf=(10000, 0, 200), sc=1),
        datetime(2026, 4, 1, 23, 0, tzinfo=UTC),
    )
    _write_file(
        root / "reference" / "business_calendar" / "business_calendar_20260401.csv",
        b"date,is_business_day,holiday_name,data_origin\n2026-04-30,false,Reunification Day,simulated\n",
        datetime(2026, 4, 1, 23, 1, tzinfo=UTC),
    )

    res1, _ = _tick(assets_landing.landing_sensor, _lake_resource(root))
    res2, _ = _tick(assets_landing.landing_sensor, _lake_resource(root))
    assert isinstance(res1, RunRequest) and isinstance(res2, RunRequest)
    assert res1.run_key == res2.run_key


def test_landing_ingest_asset_keys() -> None:
    from tohaku_lake.assets_landing import landing_ingest

    assert landing_ingest.keys == {AssetKey(["raw", table]) for table in RAW_TABLES}


def test_lake_dbt_and_recon_dbt_disjoint() -> None:
    from tohaku_lake.assets_dbt import lake_dbt, recon_dbt

    assert lake_dbt.keys.isdisjoint(recon_dbt.keys)
    assert lake_dbt.asset_deps.keys().isdisjoint(recon_dbt.asset_deps.keys())


def test_lake_dbt_runs_without_landing_tables() -> None:
    from tohaku_lake.assets_dbt import DBT_PROJECT_DIR, TRANSLATOR, lake_dbt

    manifest = json.loads((DBT_PROJECT_DIR / "target" / "manifest.json").read_text())
    selected_nodes = [
        node
        for node in manifest["nodes"].values()
        if node["resource_type"] in ("model", "seed", "snapshot")
        and TRANSLATOR.get_asset_key(node) in lake_dbt.keys
    ]
    assert selected_nodes
    recon_only_raw = {"ibis_stl_line", "ref_connector_cost", "ref_business_calendar"}
    for node in selected_nodes:
        assert "recon" not in node.get("tags", []), node["unique_id"]
        depends_on_sources = [
            s for s in node.get("depends_on", {}).get("nodes", []) if s.startswith("source.")
        ]
        for source_id in depends_on_sources:
            source_name = manifest["sources"][source_id]["name"]
            assert source_name not in recon_only_raw


def _synthetic_recon_manifest(base_manifest: dict) -> dict:
    """Clone the real manifest and inject a synthetic tag:recon model depending on
    raw.ibis_stl_line and core.stg_payment_attempt to test AutomationCondition evaluation."""
    manifest = json.loads(json.dumps(base_manifest))
    manifest["sources"]["source.tohaku_lake.raw.ibis_stl_line"] = {
        "unique_id": "source.tohaku_lake.raw.ibis_stl_line",
        "resource_type": "source",
        "package_name": "tohaku_lake",
        "source_name": "raw",
        "name": "ibis_stl_line",
        "schema": "raw",
        "database": "iceberg",
        "fqn": ["tohaku_lake", "raw", "ibis_stl_line"],
        "path": "models/landing_sources.yml",
        "original_file_path": "models/landing_sources.yml",
        "tags": [],
        "meta": {},
        "config": {"enabled": True},
    }
    manifest["nodes"]["model.tohaku_lake.recon_internal"] = {
        "unique_id": "model.tohaku_lake.recon_internal",
        "resource_type": "model",
        "package_name": "tohaku_lake",
        "name": "recon_internal",
        "schema": "core",
        "database": "iceberg",
        "alias": "recon_internal",
        "fqn": ["tohaku_lake", "core", "recon_internal"],
        "path": "core/recon_internal.sql",
        "original_file_path": "models/core/recon_internal.sql",
        "tags": ["recon"],
        "meta": {},
        "config": {
            "enabled": True,
            "materialized": "incremental",
            "schema": "core",
            "tags": ["recon"],
        },
        "depends_on": {
            "nodes": [
                "source.tohaku_lake.raw.ibis_stl_line",
                "model.tohaku_lake.stg_payment_attempt",
            ],
            "macros": [],
        },
        "refs": [{"name": "stg_payment_attempt"}],
        "sources": [["raw", "ibis_stl_line"]],
        "columns": {},
    }
    return manifest


def _build_synthetic_recon_assets(manifest: dict):
    from tohaku_lake.assets_dbt import RECON_DBT_POOL, RECON_TRANSLATOR, dbt_project

    @dbt_assets(
        manifest=manifest,
        project=dbt_project,
        select="tag:recon",
        name="recon_dbt",
        dagster_dbt_translator=RECON_TRANSLATOR,
        pool=RECON_DBT_POOL,
    )
    def synthetic_recon_dbt(context, dbt: DbtCliResource):
        yield from dbt.cli(["build"], context=context).stream()

    return synthetic_recon_dbt


def test_recon_dbt_not_triggered_by_cdc_asset() -> None:
    from dagster import AssetMaterialization, Definitions

    from tohaku_lake.assets_dbt import DBT_PROJECT_DIR, dbt_resource, lake_dbt
    from tohaku_lake.assets_landing import landing_ingest

    base_manifest = json.loads((DBT_PROJECT_DIR / "target" / "manifest.json").read_text())
    synthetic_recon = _build_synthetic_recon_assets(_synthetic_recon_manifest(base_manifest))
    target_key = AssetKey(["core", "recon_internal"])
    assert target_key in synthetic_recon.keys

    defs = Definitions(
        assets=[lake_dbt, landing_ingest, synthetic_recon],
        resources={"dbt": dbt_resource(), "lake": LakeResource.from_settings()},
    )
    with DagsterInstance.ephemeral() as instance:
        # Initial evaluation establishes baseline cursor before CDC updates
        res0 = evaluate_automation_conditions(
            defs=defs,
            instance=instance,
            asset_selection=AssetSelection.assets(synthetic_recon),
        )
        # Materialize only core/stg_payment_attempt (CDC update) -> recon_dbt must NOT be requested
        instance.report_runless_asset_event(
            AssetMaterialization(asset_key=AssetKey(["core", "stg_payment_attempt"]))
        )
        res1 = evaluate_automation_conditions(
            defs=defs,
            instance=instance,
            asset_selection=AssetSelection.assets(synthetic_recon),
            cursor=res0.cursor,
        )
        assert res1.total_requested == 0


def test_recon_dbt_triggered_by_landing_ingest() -> None:
    from dagster import AssetMaterialization, Definitions

    from tohaku_lake.assets_dbt import DBT_PROJECT_DIR, dbt_resource, lake_dbt
    from tohaku_lake.assets_landing import landing_ingest

    base_manifest = json.loads((DBT_PROJECT_DIR / "target" / "manifest.json").read_text())
    synthetic_recon = _build_synthetic_recon_assets(_synthetic_recon_manifest(base_manifest))
    target_key = AssetKey(["core", "recon_internal"])

    defs = Definitions(
        assets=[lake_dbt, landing_ingest, synthetic_recon],
        resources={"dbt": dbt_resource(), "lake": LakeResource.from_settings()},
    )
    with DagsterInstance.ephemeral() as instance:
        res0 = evaluate_automation_conditions(
            defs=defs,
            instance=instance,
            asset_selection=AssetSelection.assets(synthetic_recon),
        )
        # Materialize raw/ibis_stl_line via landing_ingest (even without stg_payment_attempt!)
        instance.report_runless_asset_event(
            AssetMaterialization(asset_key=AssetKey(["raw", "ibis_stl_line"]))
        )
        res1 = evaluate_automation_conditions(
            defs=defs,
            instance=instance,
            asset_selection=AssetSelection.assets(synthetic_recon),
            cursor=res0.cursor,
        )
        assert res1.total_requested == 1
        assert res1.get_num_requested(target_key) == 1


def test_recon_daily_schedule_registered() -> None:
    from tohaku_lake.assets_dbt import SCHEDULE_STATUS
    from tohaku_lake.definitions import defs

    schedule = defs.resolve_schedule_def("recon_dbt_daily")
    assert schedule.execution_timezone == "Asia/Ho_Chi_Minh"
    parts = schedule.cron_schedule.split()
    assert len(parts) == 5
    minute, hour = int(parts[0]), int(parts[1])
    assert (hour, minute) >= (6, 1)
    assert schedule.default_status == SCHEDULE_STATUS

    sensor = defs.resolve_sensor_def("landing_sensor")
    assert sensor.minimum_interval_seconds == 60
    assert sensor.default_status == DefaultSensorStatus(DefaultScheduleStatus.STOPPED.value)


def test_recon_run_passes_as_of_vn_date() -> None:
    from tohaku_lake.assets_dbt import recon_dbt_vars

    # 2026-04-01 23:30 UTC is 2026-04-02 06:30 Asia/Ho_Chi_Minh (+07:00)
    utc_late = datetime(2026, 4, 1, 23, 30, tzinfo=UTC)
    assert recon_dbt_vars("test_x_", now=utc_late) == {
        "schema_prefix": "test_x_",
        "as_of": "2026-04-02",
    }
    # 2026-04-01 16:59 UTC is still 2026-04-01 23:59 Asia/Ho_Chi_Minh
    utc_before_vn_midnight = datetime(2026, 4, 1, 16, 59, tzinfo=UTC)
    assert recon_dbt_vars("", now=utc_before_vn_midnight) == {
        "schema_prefix": "",
        "as_of": "2026-04-01",
    }


def test_checks_registered() -> None:
    from tohaku_lake.checks import ALL_CHECKS
    from tohaku_lake.definitions import defs

    names = {spec.name for check in ALL_CHECKS for spec in check.check_specs}
    assert "landing_no_rejected_24h" in names
    assert "landing_fresh_ibis" in names

    lake_checks_job = defs.resolve_job_def("lake_checks_job")
    recon_verify_job = defs.resolve_job_def("recon_verify_job")
    check_keys = {key for check in ALL_CHECKS for key in check.check_keys}
    covered = (
        lake_checks_job.asset_layer.asset_graph.asset_check_keys
        | recon_verify_job.asset_layer.asset_graph.asset_check_keys
    )
    assert covered >= check_keys


def test_ibis_file_age_uses_given_now_and_latest_calendar() -> None:
    from tohaku_lake.checks import file_age_days as _age

    def ibis_file_age_business_days(now, newest, rows):
        return _age(now, newest, "business_day", rows)

    calendar_rows = [
        {"date": "2026-04-29", "is_business_day": "true"},
        {"date": "2026-04-30", "is_business_day": "false"},  # Reunification Day
        {"date": "2026-05-01", "is_business_day": "false"},  # Labor Day
        {"date": "2026-05-02", "is_business_day": "false"},  # Sat
        {"date": "2026-05-03", "is_business_day": "false"},  # Sun
        {"date": "2026-05-04", "is_business_day": "true"},
        {"date": "2026-05-05", "is_business_day": "true"},
        {"date": "2026-05-06", "is_business_day": "true"},
    ]
    # File delivered 2026-04-29 06:00 VN = 2026-04-28 23:00 UTC
    newest_file = datetime(2026, 4, 28, 23, 0, tzinfo=UTC)

    # On 2026-05-04 10:00 VN: only 1 business day (May 4) has elapsed despite 5 calendar days
    assert (
        ibis_file_age_business_days(
            datetime(2026, 5, 4, 3, 0, tzinfo=UTC), newest_file, calendar_rows
        )
        == 1
    )
    # On 2026-05-05 10:00 VN: 2 business days -> still within 2-business-day SLA
    assert (
        ibis_file_age_business_days(
            datetime(2026, 5, 5, 3, 0, tzinfo=UTC), newest_file, calendar_rows
        )
        == 2
    )
    # On 2026-05-06 10:00 VN: 3 business days -> stale (> 2)
    assert (
        ibis_file_age_business_days(
            datetime(2026, 5, 6, 3, 0, tzinfo=UTC), newest_file, calendar_rows
        )
        == 3
    )

    with pytest.raises(ValueError, match="timezone-aware"):
        ibis_file_age_business_days(datetime(2026, 5, 4, 3, 0), newest_file, calendar_rows)


def test_lake_dbt_creates_landing_tables_on_a_fresh_lake(monkeypatch) -> None:
    from tohaku_lake import assets_dbt
    from tohaku_lake.resources import LakeResource

    calls = []
    monkeypatch.setattr(assets_dbt.store, "rest_catalog", lambda **kw: ("catalog", kw))
    monkeypatch.setattr(assets_dbt.store, "ensure_tables", lambda c, ns: calls.append((c, ns)))
    lake = LakeResource.from_settings(schema_prefix="p_")
    assets_dbt.ensure_landing_tables(lake)
    assert len(calls) == 1 and calls[0][1] == lake.namespace("raw")
    assert calls[0][0][1]["lakekeeper_url"] == lake.lakekeeper_url


def test_freshness_per_source_with_fake_now() -> None:
    """Every contract source: past SLA is ERROR, within SLA passes (Monday 2026-05-04 10:00 VN)."""
    from dagster import AssetCheckSeverity

    from tohaku_lake.checks import freshness_result
    from tohaku_lake.landing.contracts import CONTRACTS

    now = datetime(2026, 5, 4, 3, 0, tzinfo=UTC)
    assert {c.source for c in CONTRACTS} == {
        "ibis",
        "kestrel",
        "heron",
        "bank_statement",
        "fraud_reports",
        "reference",
    }
    for c in CONTRACTS:
        fresh = freshness_result(c, now - timedelta(days=c.sla_days - 1), now)
        stale = freshness_result(c, now - timedelta(days=c.sla_days + 5), now)
        assert fresh.passed and not stale.passed, c.source
        assert stale.severity == AssetCheckSeverity.ERROR
    assert freshness_result(CONTRACTS[0], None, now).passed
