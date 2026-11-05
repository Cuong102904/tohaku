"""The dbt bronze models as Dagster assets, partitioned by the day of ``_raw.received_at``.

A partition is a received_at day (UTC): its run passes ``received_window_start/end`` to dbt,
so a backfill of one day re-runs the insert-only load for exactly the rows received that day
(idempotent). The 10-minute schedule runs today's partition; in the first hour of a day it
runs yesterday and today as one ranged run, so rows the sink commits just after midnight with
yesterday's received_at are not left behind. Older days: backfill (3 days of ``_raw``), then
the Kafka replay runbook.
"""

import json
import os
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from dagster import (
    AssetExecutionContext,
    AssetKey,
    BackfillPolicy,
    DailyPartitionsDefinition,
    DefaultScheduleStatus,
    RunRequest,
    ScheduleEvaluationContext,
    define_asset_job,
    schedule,
)
from dagster._core.storage.tags import (
    ASSET_PARTITION_RANGE_END_TAG,
    ASSET_PARTITION_RANGE_START_TAG,
)
from dagster_dbt import (
    DagsterDbtTranslator,
    DagsterDbtTranslatorSettings,
    DbtCliResource,
    DbtProject,
    dbt_assets,
)

from .resources import LakeResource

_PACKAGE_DIR = Path(__file__).resolve().parent
_PROJECT_DIR = _PACKAGE_DIR.parents[1]  # pipelines/orchestration/dagster (source checkout)
DBT_PROJECT_DIR = Path(
    os.environ.get("TOHAKU_DBT_PROJECT_DIR") or _PACKAGE_DIR.parents[3] / "transform" / "dbt"
)
DBT_PROFILES_DIR = Path(os.environ.get("DBT_PROFILES_DIR") or _PROJECT_DIR / "dbt_profiles")

# end_offset=1: today's (still open) day is a partition too; the schedule writes into it.
DAILY = DailyPartitionsDefinition(start_date="2026-01-01", timezone="UTC", end_offset=1)
_KEY_FORMAT = "%Y-%m-%d"

dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR, profiles_dir=DBT_PROFILES_DIR)


def _ensure_manifest(project: DbtProject) -> Path:
    """``dbt parse`` once when the manifest is missing (fresh checkout, fresh container)."""
    if not project.manifest_path.exists():
        project.preparer.prepare(project)
    return project.manifest_path


class BronzeTranslator(DagsterDbtTranslator):
    """Keys ``bronze/<table>`` for the models and for their ``_raw`` sources."""

    def get_asset_key(self, dbt_resource_props: dict[str, Any]) -> AssetKey:
        return AssetKey(["bronze", dbt_resource_props["name"]])

    def get_group_name(self, dbt_resource_props: dict[str, Any]) -> str:
        return "bronze"


# dbt tests still run inside ``dbt build`` (a failure fails the run); the Dagster checks are
# the four in checks.py, so the UI is not flooded with one check per dbt test.
TRANSLATOR = BronzeTranslator(settings=DagsterDbtTranslatorSettings(enable_asset_checks=False))


def dbt_vars(schema: str, start: datetime, end: datetime) -> dict[str, str]:
    """dbt ``--vars`` of a partition window [start, end) over ``received_at``."""

    def fmt(moment: datetime) -> str:
        return moment.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")

    return {
        "schema": schema,
        "received_window_start": fmt(start),
        "received_window_end": fmt(end),
    }


@dbt_assets(
    manifest=_ensure_manifest(dbt_project),
    project=dbt_project,
    select="bronze",
    name="bronze_dbt",
    partitions_def=DAILY,
    # A ranged run (schedule's first hour, manual backfill) is one dbt invocation.
    backfill_policy=BackfillPolicy.single_run(),
    dagster_dbt_translator=TRANSLATOR,
)
def bronze_dbt(context: AssetExecutionContext, dbt: DbtCliResource, lake: LakeResource) -> Iterator:
    window = context.partition_time_window
    variables = dbt_vars(lake.schema_name, window.start, window.end)
    context.log.info(f"dbt vars: {variables}")
    yield from dbt.cli(["build", "--vars", json.dumps(variables)], context=context).stream()


def dbt_resource() -> DbtCliResource:
    return DbtCliResource(project_dir=dbt_project)


# Partitioned like its assets (DAILY); Dagster infers that from the selection.
bronze_dbt_job = define_asset_job("bronze_dbt_job", selection=[bronze_dbt])


def schedule_partition_keys(now: datetime) -> tuple[str, ...]:
    """Partition keys a tick at ``now`` covers: today, plus yesterday during 00:00-00:59 UTC."""
    now = now.astimezone(UTC)
    today = now.strftime(_KEY_FORMAT)
    if now.hour == 0:
        return ((now - timedelta(days=1)).strftime(_KEY_FORMAT), today)
    return (today,)


SCHEDULE_STATUS = (
    DefaultScheduleStatus.RUNNING
    if os.environ.get("TOHAKU_DAGSTER_SCHEDULES", "").strip().lower() == "running"
    else DefaultScheduleStatus.STOPPED
)


@schedule(
    name="bronze_dbt_schedule",
    cron_schedule="*/10 * * * *",
    job=bronze_dbt_job,
    execution_timezone="UTC",
    default_status=SCHEDULE_STATUS,
)
def bronze_dbt_schedule(context: ScheduleEvaluationContext) -> RunRequest:
    keys = schedule_partition_keys(context.scheduled_execution_time)
    if len(keys) == 1:
        return RunRequest(partition_key=keys[0])
    return RunRequest(
        tags={ASSET_PARTITION_RANGE_START_TAG: keys[0], ASSET_PARTITION_RANGE_END_TAG: keys[-1]}
    )
