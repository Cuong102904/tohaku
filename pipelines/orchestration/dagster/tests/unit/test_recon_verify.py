"""Unit tests for Task 12: periodic full-refresh safety-net verification job."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from dagster import (
    AssetCheckSeverity,
    AssetKey,
    AssetSelection,
    DagsterInstance,
    DefaultScheduleStatus,
    materialize,
)

from tohaku_lake.resources import LakeResource

DAGSTER_YAML = Path(__file__).resolve().parents[2] / "dagster.yaml"


def _lake(prefix: str = "test_abc_") -> LakeResource:
    return LakeResource(
        trino_url="http://127.0.0.1:18080",
        kafka_bootstrap="127.0.0.1:19092",
        topic_prefix="tohaku.oltp",
        sink_connector="tohaku-iceberg-cdc",
        schema_prefix=prefix,
    )


def test_diff_sql_uses_both_directions() -> None:
    from tohaku_lake.recon_verify import (
        COMPARE_COLUMNS,
        TableDiff,
        diff_recon_tables,
        diff_table_sql,
    )

    assert set(COMPARE_COLUMNS) == {
        "recon_capture_event",
        "recon_internal",
        "recon_file_line",
    }
    assert "as_of" not in COMPARE_COLUMNS["recon_internal"]
    assert "as_of" not in COMPARE_COLUMNS["recon_file_line"]
    assert "source_lsn" in COMPARE_COLUMNS["recon_capture_event"]

    for table, cols in COMPARE_COLUMNS.items():
        main_minus_verify, verify_minus_main = diff_table_sql(
            "test_x_core", "test_x_core_verify", table
        )
        main_ref = f'iceberg.test_x_core."{table}"'
        verify_ref = f'iceberg.test_x_core_verify."{table}"'
        assert "EXCEPT" in main_minus_verify
        assert "EXCEPT" in verify_minus_main
        assert main_minus_verify.index(main_ref) < main_minus_verify.index(verify_ref)
        assert verify_minus_main.index(verify_ref) < verify_minus_main.index(main_ref)
        for col in cols:
            assert col in main_minus_verify
            assert col in verify_minus_main
        if table in ("recon_internal", "recon_file_line"):
            assert "as_of" not in main_minus_verify
            assert "as_of" not in verify_minus_main

    executed_sql: list[str] = []

    def fake_query(sql: str, trino_url: str | None = None):
        executed_sql.append(sql)
        if "recon_internal" in sql:
            main_pos = sql.index('iceberg.test_x_core."recon_internal"')
            verify_pos = sql.index('iceberg.test_x_core_verify."recon_internal"')
            return [(2,)] if main_pos < verify_pos else [(1,)]
        return [(0,)]

    from tohaku_lake import recon_verify

    original_query = recon_verify.trino.query
    recon_verify.trino.query = fake_query  # type: ignore[assignment]
    try:
        diffs = diff_recon_tables("http://127.0.0.1:18080", "test_x_core", "test_x_core_verify")
    finally:
        recon_verify.trino.query = original_query  # type: ignore[assignment]

    assert len(diffs) == 3
    by_table = {d.table: d for d in diffs}
    assert by_table["recon_capture_event"] == TableDiff("recon_capture_event", 0, 0)
    assert by_table["recon_internal"] == TableDiff("recon_internal", 2, 1)
    assert by_table["recon_file_line"] == TableDiff("recon_file_line", 0, 0)
    assert all("EXCEPT" in s for s in executed_sql)


def test_verify_skips_when_no_recon_run(monkeypatch: pytest.MonkeyPatch) -> None:
    from tohaku_lake import recon_verify

    dbt_called = False
    schema_created = False

    def fail_dbt(*args, **kwargs):
        nonlocal dbt_called
        dbt_called = True
        raise AssertionError("dbt must not run when recon_run is missing or empty")

    def fake_execute(sql: str, trino_url: str | None = None):
        nonlocal schema_created
        if "CREATE SCHEMA" in sql:
            schema_created = True

    monkeypatch.setattr(recon_verify, "run_dbt_full_refresh", fail_dbt)
    monkeypatch.setattr(recon_verify.trino, "execute", fake_execute)

    # Case 1: core.recon_run table does not exist yet
    monkeypatch.setattr(
        recon_verify.trino,
        "query",
        lambda sql, trino_url=None: [] if "information_schema.tables" in sql else [],
    )
    with DagsterInstance.ephemeral() as instance:
        res1 = materialize(
            [recon_verify.recon_incremental_matches_full_refresh],
            selection=AssetSelection.checks(recon_verify.recon_incremental_matches_full_refresh),
            resources={"lake": _lake()},
            instance=instance,
        )
    assert res1.success
    eval1 = res1.get_asset_check_evaluations()[0]
    assert eval1.passed is True
    assert eval1.metadata["skipped"].value is True
    assert not dbt_called
    assert not schema_created

    # Case 2: core.recon_run exists but has 0 rows
    def query_empty_run(sql: str, trino_url: str | None = None):
        if "information_schema.tables" in sql:
            return [("recon_run", "BASE TABLE")]
        return []

    monkeypatch.setattr(recon_verify.trino, "query", query_empty_run)
    with DagsterInstance.ephemeral() as instance:
        res2 = materialize(
            [recon_verify.recon_incremental_matches_full_refresh],
            selection=AssetSelection.checks(recon_verify.recon_incremental_matches_full_refresh),
            resources={"lake": _lake()},
            instance=instance,
        )
    assert res2.success
    eval2 = res2.get_asset_check_evaluations()[0]
    assert eval2.passed is True
    assert eval2.metadata["skipped"].value is True
    assert not dbt_called
    assert not schema_created


def test_verify_schedule_registered() -> None:
    from tohaku_lake.assets_dbt import SCHEDULE_STATUS
    from tohaku_lake.checks import ALL_CHECKS
    from tohaku_lake.definitions import defs
    from tohaku_lake.metrics import CHECK_NAMES, JOBS
    from tohaku_lake.recon_verify import (
        RECON_VERIFY_CHECK_NAME,
        RECON_VERIFY_CONCURRENCY_TAG,
        recon_incremental_matches_full_refresh,
    )

    assert RECON_VERIFY_CHECK_NAME == "recon_incremental_matches_full_refresh"
    assert recon_incremental_matches_full_refresh in ALL_CHECKS
    assert RECON_VERIFY_CHECK_NAME in CHECK_NAMES
    assert "recon_verify_job" in JOBS

    job = defs.resolve_job_def("recon_verify_job")
    assert job.tags[RECON_VERIFY_CONCURRENCY_TAG] == "1"
    assert RECON_VERIFY_CONCURRENCY_TAG == "tohaku/recon-verify"
    assert job.asset_layer.asset_graph.asset_check_keys == set(
        recon_incremental_matches_full_refresh.check_keys
    )

    # Light read-only check job and incremental recon job must NOT run the weekly full-refresh check.
    lake_checks_job = defs.resolve_job_def("lake_checks_job")
    assert set(recon_incremental_matches_full_refresh.check_keys).isdisjoint(
        lake_checks_job.asset_layer.asset_graph.asset_check_keys
    )
    recon_dbt_job = defs.resolve_job_def("recon_dbt_job")
    assert set(recon_incremental_matches_full_refresh.check_keys).isdisjoint(
        recon_dbt_job.asset_layer.asset_graph.asset_check_keys
    )

    schedule = defs.resolve_schedule_def("recon_verify_schedule")
    assert schedule.job_name == "recon_verify_job"
    assert schedule.default_status == SCHEDULE_STATUS
    assert SCHEDULE_STATUS == DefaultScheduleStatus.STOPPED
    parts = schedule.cron_schedule.split()
    assert len(parts) == 5
    # Weekly cron: day-of-week field (index 4) is restricted (not '*')
    assert parts[4] != "*"

    config = yaml.safe_load(DAGSTER_YAML.read_text())
    limits = config["concurrency"]["runs"]["tag_concurrency_limits"]
    assert {"key": RECON_VERIFY_CONCURRENCY_TAG, "limit": 1} in limits


def test_verify_cleans_temp_schema_on_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    from tohaku_lake import recon_verify

    executed: list[str] = []

    def fake_query(sql: str, trino_url: str | None = None):
        if "information_schema.tables" in sql and "test_abc_core_verify" in sql:
            return [("recon_internal", "BASE TABLE"), ("stg_ibis_settlement_line", "VIEW")]
        if "information_schema.tables" in sql:
            return [("recon_run", "BASE TABLE")]
        if '"recon_run"' in sql:
            return [("2026-04-10",)]
        raise AssertionError(f"unexpected query: {sql}")

    def fake_execute(sql: str, trino_url: str | None = None):
        executed.append(sql)

    def failing_dbt(*args, **kwargs):
        raise RuntimeError("dbt build crashed")

    monkeypatch.setattr(recon_verify.trino, "query", fake_query)
    monkeypatch.setattr(recon_verify.trino, "execute", fake_execute)
    monkeypatch.setattr(recon_verify, "run_dbt_full_refresh", failing_dbt)

    with DagsterInstance.ephemeral() as instance:
        res = materialize(
            [recon_verify.recon_incremental_matches_full_refresh],
            selection=AssetSelection.checks(recon_verify.recon_incremental_matches_full_refresh),
            resources={"lake": _lake()},
            instance=instance,
            raise_on_error=False,
        )
    assert not res.success
    assert any("CREATE SCHEMA IF NOT EXISTS iceberg.test_abc_core_verify" in s for s in executed)
    assert any(
        'DROP TABLE IF EXISTS iceberg.test_abc_core_verify."recon_internal"' in s for s in executed
    )
    assert any(
        'DROP VIEW IF EXISTS iceberg.test_abc_core_verify."stg_ibis_settlement_line"' in s
        for s in executed
    )
    assert any("DROP SCHEMA IF EXISTS iceberg.test_abc_core_verify" in s for s in executed)


def test_verify_keeps_temp_schema_when_flag_set(monkeypatch: pytest.MonkeyPatch) -> None:
    from tohaku_lake import recon_verify
    from tohaku_lake.recon_verify import TableDiff

    executed: list[str] = []

    def fake_query(sql: str, trino_url: str | None = None):
        if "information_schema.tables" in sql:
            return [("recon_run", "BASE TABLE")]
        if '"recon_run"' in sql:
            return [("2026-04-10",)]
        return []

    monkeypatch.setattr(recon_verify.trino, "query", fake_query)
    monkeypatch.setattr(
        recon_verify.trino, "execute", lambda sql, trino_url=None: executed.append(sql)
    )
    monkeypatch.setattr(recon_verify, "run_dbt_full_refresh", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        recon_verify,
        "diff_recon_tables",
        lambda trino_url, main_ns, verify_ns: [
            TableDiff("recon_capture_event", 0, 0),
            TableDiff("recon_internal", 2, 0),
            TableDiff("recon_file_line", 0, 0),
        ],
    )
    monkeypatch.setenv("TOHAKU_KEEP_VERIFY_SCHEMA", "1")

    with DagsterInstance.ephemeral() as instance:
        res = materialize(
            [recon_verify.recon_incremental_matches_full_refresh],
            selection=AssetSelection.checks(recon_verify.recon_incremental_matches_full_refresh),
            resources={"lake": _lake()},
            instance=instance,
        )
    assert res.success
    eval_result = res.get_asset_check_evaluations()[0]
    assert eval_result.passed is False
    assert eval_result.severity == AssetCheckSeverity.ERROR
    assert eval_result.metadata["diff_rows_by_table"].value == {
        "recon_capture_event": 0,
        "recon_internal": 2,
        "recon_file_line": 0,
    }
    assert not any("DROP SCHEMA" in s for s in executed)


def test_metrics_emits_recon_verify_diff_and_check() -> None:
    from datetime import UTC, datetime

    from dagster import AssetCheckEvaluation

    from tohaku_lake.metrics import collect, render

    with DagsterInstance.ephemeral() as instance:
        from dagster import Failure, job, op

        @op
        def emit_check(context):
            context.log_event(
                AssetCheckEvaluation(
                    asset_key=AssetKey(["core", "recon_internal"]),
                    check_name="recon_incremental_matches_full_refresh",
                    passed=False,
                    severity=AssetCheckSeverity.ERROR,
                    metadata={
                        "diff_rows_by_table": {
                            "recon_capture_event": 0,
                            "recon_internal": 3,
                            "recon_file_line": 1,
                        }
                    },
                )
            )
            if False:
                raise Failure("unreachable")

        @job(name="recon_verify_job")
        def recon_verify_test_job():
            emit_check()

        recon_verify_test_job.execute_in_process(instance=instance)
        samples = collect(instance, datetime(2026, 11, 30, 12, 0, tzinfo=UTC))
        rendered = render(samples)

    assert (
        'tohaku_lake_check_failed{check="recon_incremental_matches_full_refresh",severity="ERROR",table="recon_internal"} 1'
        in rendered
    )
    assert 'tohaku_lake_recon_verify_diff_rows_total{table="recon_capture_event"} 0' in rendered
    assert 'tohaku_lake_recon_verify_diff_rows_total{table="recon_internal"} 3' in rendered
    assert 'tohaku_lake_recon_verify_diff_rows_total{table="recon_file_line"} 1' in rendered
