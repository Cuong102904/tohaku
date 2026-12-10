"""Periodic full-refresh safety-net verification for incremental reconciliation (Task 12)."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetKey,
    AssetSelection,
    Config,
    MetadataValue,
    ScheduleDefinition,
    asset_check,
    define_asset_job,
)

from . import trino
from .assets_dbt import DBT_PROFILES_DIR, DBT_PROJECT_DIR, SCHEDULE_STATUS
from .resources import LakeResource
from .sources import identifier

RECON_VERIFY_POOL = "dbt_recon_verify"
RECON_VERIFY_CONCURRENCY_TAG = "tohaku/recon-verify"
RECON_VERIFY_RUN_TAGS = {
    RECON_VERIFY_CONCURRENCY_TAG: "1",
    "dagster/max_runtime": "3600",
    "dagster/max_retries": "1",
    "dagster/retry_strategy": "FROM_FAILURE",
}
RECON_VERIFY_CHECK_NAME = "recon_incremental_matches_full_refresh"
RECON_VERIFY_ASSET_KEY = AssetKey(["core", "recon_internal"])

# Business columns from models/core/{money_event,recon_*}.sql. money_event excludes run_id (which
# run computed the row); recon_internal and recon_file_line exclude as_of because incremental runs leave untouched rows with their prior as_of stamp while
# --full-refresh stamps every row with the latest run's as_of.
COMPARE_COLUMNS: dict[str, tuple[str, ...]] = {
    "money_event": (
        "connector",
        "event_type",
        "external_ref",
        "parent_ref",
        "payment_id",
        "attempt_id",
        "merchant_id",
        "card_network",
        "card_funding",
        "amount_minor",
        "currency",
        "event_at_utc",
        "authorized_at_utc",
        "event_date_vn",
        "event_date_contract",
        "due_date",
        "expected_fee_exact",
        "expected_fee_minor",
        "source_table",
        "source_lsn",
    ),
    "recon_internal": (
        "connector",
        "event_type",
        "external_ref",
        "parent_ref",
        "event_date_vn",
        "due_date",
        "gross_minor",
        "expected_fee_minor",
        "file_gross_minor",
        "file_fee_minor",
        "status",
        "diff_type",
    ),
    "recon_file_line": (
        "file_name",
        "line_no",
        "settlement_date",
        "connector",
        "event_type",
        "external_ref",
        "status",
    ),
}


@dataclass(frozen=True)
class TableDiff:
    table: str
    only_in_main: int
    only_in_verify: int

    @property
    def total_diff(self) -> int:
        return self.only_in_main + self.only_in_verify


class ReconVerifyConfig(Config):
    keep_verify_schema: bool = False


def _should_keep_verify_schema(config: ReconVerifyConfig | None = None) -> bool:
    if config is not None and config.keep_verify_schema:
        return True
    return os.environ.get("TOHAKU_KEEP_VERIFY_SCHEMA", "").strip().lower() in {
        "1",
        "true",
        "yes",
    }


def diff_table_sql(main_core_ns: str, verify_core_ns: str, table: str) -> tuple[str, str]:
    """Return ``(main EXCEPT ALL verify, verify EXCEPT ALL main)`` count queries for one recon table."""
    main_ns = identifier(main_core_ns)
    verify_ns = identifier(verify_core_ns)
    tbl = identifier(table)
    cols = COMPARE_COLUMNS.get(tbl)
    if cols is None:
        raise ValueError(f"unknown recon table for diff: {table!r}")
    col_list = ", ".join(cols)
    main_ref = f'iceberg.{main_ns}."{tbl}"'
    verify_ref = f'iceberg.{verify_ns}."{tbl}"'
    main_minus_verify = (
        "SELECT count(*) FROM ("
        f"SELECT {col_list} FROM {main_ref} EXCEPT ALL SELECT {col_list} FROM {verify_ref}"
        ")"
    )
    verify_minus_main = (
        "SELECT count(*) FROM ("
        f"SELECT {col_list} FROM {verify_ref} EXCEPT ALL SELECT {col_list} FROM {main_ref}"
        ")"
    )
    return main_minus_verify, verify_minus_main


def diff_recon_tables(
    trino_url: str | None, main_core_ns: str, verify_core_ns: str
) -> list[TableDiff]:
    """Compare ``money_event``, ``recon_internal``, and ``recon_file_line`` in both
    directions using Trino ``EXCEPT ALL``."""
    diffs: list[TableDiff] = []
    for table in COMPARE_COLUMNS:
        main_sql, verify_sql = diff_table_sql(main_core_ns, verify_core_ns, table)
        only_in_main = int(trino.query(main_sql, trino_url)[0][0])
        only_in_verify = int(trino.query(verify_sql, trino_url)[0][0])
        diffs.append(
            TableDiff(table=table, only_in_main=only_in_main, only_in_verify=only_in_verify)
        )
    return diffs


def latest_recon_as_of(trino_url: str | None, main_core_ns: str) -> str | None:
    """Return the latest ``as_of`` (YYYY-MM-DD) from ``core.recon_run``, or ``None`` if absent."""
    ns = identifier(main_core_ns)
    tables = trino.query(
        "SELECT table_name, table_type FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{ns}'",
        trino_url,
    )
    if not any(row[0] == "recon_run" for row in tables):
        return None
    rows = trino.query(
        f'SELECT CAST(as_of AS varchar) FROM iceberg.{ns}."recon_run" '
        "ORDER BY computed_at DESC, as_of DESC LIMIT 1",
        trino_url,
    )
    if not rows or rows[0][0] is None:
        return None
    return str(rows[0][0])


def drop_verify_schema(trino_url: str | None, verify_core_ns: str) -> None:
    """Drop every table/view inside ``verify_core_ns`` and then drop the schema itself."""
    ns = identifier(verify_core_ns)
    objects = trino.query(
        "SELECT table_name, table_type FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{ns}'",
        trino_url,
    )
    for name, table_type in objects:
        tbl = identifier(str(name))
        if str(table_type).upper() == "VIEW":
            trino.execute(f'DROP VIEW IF EXISTS iceberg.{ns}."{tbl}"', trino_url)
        else:
            trino.execute(f'DROP TABLE IF EXISTS iceberg.{ns}."{tbl}"', trino_url)
    trino.execute(f"DROP SCHEMA IF EXISTS iceberg.{ns}", trino_url)


def run_dbt_full_refresh(schema_prefix: str, as_of: str, verify_core_ns: str) -> None:
    """Run ``dbt build --select tag:recon --full-refresh`` targeting ``verify_core_ns``."""
    dbt_bin = Path(sys.executable).parent / "dbt"
    dbt_exe = str(dbt_bin) if dbt_bin.exists() else (shutil.which("dbt") or "dbt")
    variables = {
        "schema_prefix": schema_prefix,
        "as_of": as_of,
        "recon_schema": identifier(verify_core_ns),
    }
    with tempfile.TemporaryDirectory(prefix="tohaku_recon_verify_") as tmp_dir:
        target_dir = Path(tmp_dir) / "target"
        log_dir = Path(tmp_dir) / "logs"
        cmd = [
            dbt_exe,
            "build",
            "--select",
            "tag:recon",
            "--full-refresh",
            "--project-dir",
            str(DBT_PROJECT_DIR),
            "--profiles-dir",
            str(DBT_PROFILES_DIR),
            "--target-path",
            str(target_dir),
            "--log-path",
            str(log_dir),
            "--vars",
            json.dumps(variables),
        ]
        result = subprocess.run(cmd, capture_output=True, text=True, cwd=DBT_PROJECT_DIR)
        if result.returncode != 0:
            raise RuntimeError(
                f"dbt full-refresh verification failed (rc={result.returncode}):\n"
                f"{result.stdout}\n{result.stderr}"
            )


@asset_check(
    asset=RECON_VERIFY_ASSET_KEY,
    name=RECON_VERIFY_CHECK_NAME,
    description=(
        "incremental money_event, recon_internal, and recon_file_line match a "
        "full-refresh rebuild in a temporary schema at the latest core.recon_run as_of"
    ),
    pool=RECON_VERIFY_POOL,
)
def recon_incremental_matches_full_refresh(
    context: AssetCheckExecutionContext, config: ReconVerifyConfig, lake: LakeResource
) -> AssetCheckResult:
    main_core_ns = lake.namespace("core")
    as_of = latest_recon_as_of(lake.trino_url, main_core_ns)
    if as_of is None:
        context.log.info(f"Skipping recon verify: {main_core_ns}.recon_run has no runs yet")
        return AssetCheckResult(
            asset_key=RECON_VERIFY_ASSET_KEY,
            check_name=RECON_VERIFY_CHECK_NAME,
            passed=True,
            severity=AssetCheckSeverity.ERROR,
            metadata={"skipped": True, "reason": "no_recon_run"},
        )

    verify_core_ns = identifier(f"{lake.schema_prefix}core_verify")
    keep_schema = _should_keep_verify_schema(config)
    trino.execute(f"CREATE SCHEMA IF NOT EXISTS iceberg.{verify_core_ns}", lake.trino_url)
    try:
        context.log.info(
            f"Running tag:recon --full-refresh into iceberg.{verify_core_ns} at as_of={as_of}"
        )
        run_dbt_full_refresh(lake.schema_prefix, as_of, verify_core_ns)
        diffs = diff_recon_tables(lake.trino_url, main_core_ns, verify_core_ns)
    finally:
        if not keep_schema:
            try:
                drop_verify_schema(lake.trino_url, verify_core_ns)
            except Exception as cleanup_err:  # noqa: BLE001
                context.log.error(
                    f"Failed to clean up verification schema iceberg.{verify_core_ns}: "
                    f"{cleanup_err}"
                )

    diff_by_table = {d.table: d.total_diff for d in diffs}
    total_diff = sum(d.total_diff for d in diffs)
    description = (
        None
        if total_diff == 0
        else "; ".join(
            f"{d.table}: only_in_main={d.only_in_main}, only_in_verify={d.only_in_verify}"
            for d in diffs
            if d.total_diff > 0
        )
    )
    return AssetCheckResult(
        asset_key=RECON_VERIFY_ASSET_KEY,
        check_name=RECON_VERIFY_CHECK_NAME,
        passed=total_diff == 0,
        severity=AssetCheckSeverity.ERROR,
        description=description,
        metadata={
            "skipped": False,
            "as_of": as_of,
            "main_schema": main_core_ns,
            "verify_schema": verify_core_ns,
            "total_diff_rows": total_diff,
            "diff_rows_by_table": MetadataValue.json(diff_by_table),
            "only_in_main_by_table": MetadataValue.json({d.table: d.only_in_main for d in diffs}),
            "only_in_verify_by_table": MetadataValue.json(
                {d.table: d.only_in_verify for d in diffs}
            ),
        },
    )


recon_verify_job = define_asset_job(
    "recon_verify_job",
    selection=AssetSelection.checks(recon_incremental_matches_full_refresh),
    tags=RECON_VERIFY_RUN_TAGS,
)

# Weekly safety-net verification (spec section 5.5): runs after Sunday 06:15 VN daily recon.
recon_verify_schedule = ScheduleDefinition(
    name="recon_verify_schedule",
    job=recon_verify_job,
    cron_schedule="0 7 * * 0",
    execution_timezone="Asia/Ho_Chi_Minh",
    default_status=SCHEDULE_STATUS,
)
