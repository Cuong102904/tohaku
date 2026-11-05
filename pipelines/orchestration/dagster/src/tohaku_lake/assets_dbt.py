"""The dbt bronze models as Dagster assets, partitioned by the day of ``_raw.received_at``.

A partition is a received_at day (UTC): its run passes ``received_window_start/end`` to dbt,
so a backfill of one day re-runs the insert-only load for exactly the rows received that day
(idempotent). Every 10-minute tick runs the last three days (today and the two before: the
whole ``_raw`` retention) as one ranged run, so rows the sink commits late with an older
received_at are not left behind, and skips while the previous run is still in flight. Older
days: manual backfill, then the Kafka replay runbook; the ``raw_unloaded`` check reports rows
left behind.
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
    DagsterRunStatus,
    DailyPartitionsDefinition,
    DefaultScheduleStatus,
    RunRequest,
    RunsFilter,
    ScheduleEvaluationContext,
    SkipReason,
    define_asset_job,
    schedule,
)
from dagster_dbt import (
    DagsterDbtTranslator,
    DagsterDbtTranslatorSettings,
    DbtCliResource,
    DbtProject,
    dbt_assets,
)

from .maintenance import RAW_ROW_RETENTION_DAYS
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


DBT_POOL = "dbt_bronze"


@dbt_assets(
    manifest=_ensure_manifest(dbt_project),
    project=dbt_project,
    select="bronze",
    name="bronze_dbt",
    partitions_def=DAILY,
    # A ranged run (every schedule tick, manual backfill) is one dbt invocation.
    backfill_policy=BackfillPolicy.single_run(),
    dagster_dbt_translator=TRANSLATOR,
    # Op-level guard for any run of these assets (UI backfills carry no job tag): the pool's
    # limit is set in dagster.yaml.
    pool=DBT_POOL,
)
def bronze_dbt(context: AssetExecutionContext, dbt: DbtCliResource, lake: LakeResource) -> Iterator:
    window = context.partition_time_window
    variables = dbt_vars(lake.schema_name, window.start, window.end)
    context.log.info(f"dbt vars: {variables}")
    yield from dbt.cli(["build", "--vars", json.dumps(variables)], context=context).stream()


def dbt_resource() -> DbtCliResource:
    return DbtCliResource(project_dir=dbt_project)


# Run tag that dagster.yaml (DAGSTER_HOME) limits to one concurrent run: a manual or backfill
# run of this job queues behind a scheduled one instead of appending the same rows twice
# (two overlapping insert-only loads would both pass the NOT EXISTS test).
DBT_CONCURRENCY_TAG = "tohaku/dbt-bronze"
# Partitioned like its assets (DAILY); Dagster infers that from the selection.
bronze_dbt_job = define_asset_job(
    "bronze_dbt_job", selection=[bronze_dbt], tags={DBT_CONCURRENCY_TAG: "1"}
)
# Same values as dagster's ASSET_PARTITION_RANGE_START/END_TAG (kept literal: that module is
# private).
RANGE_START_TAG = "dagster/asset_partition_range_start"
RANGE_END_TAG = "dagster/asset_partition_range_end"
# CANCELING counts as in flight: dbt may still be writing until the run's process stops.
_IN_FLIGHT = (
    DagsterRunStatus.QUEUED,
    DagsterRunStatus.STARTING,
    DagsterRunStatus.STARTED,
    DagsterRunStatus.CANCELING,
)


# Days every tick covers, today included: the 3-day _raw retention. (The expire job deletes rows
# received before midnight UTC three days back, so the day before the window may still sit in
# _raw for a while; it is not scheduled: rows there that were never loaded fail raw_unloaded.)
SCHEDULE_DAYS = RAW_ROW_RETENTION_DAYS


def schedule_partition_keys(now: datetime) -> tuple[str, str]:
    """First and last partition key every tick covers: the last ``SCHEDULE_DAYS`` UTC days.
    Insert-only makes the older days cheap, and a row the sink commits late with an older
    received_at is still loaded while it is in ``_raw``. Anything older needs a manual backfill
    (and the ``raw_unloaded`` check fails until then)."""
    now = now.astimezone(UTC)
    first = now - timedelta(days=SCHEDULE_DAYS - 1)
    return (first.strftime(_KEY_FORMAT), now.strftime(_KEY_FORMAT))


def active_dbt_runs(instance) -> list:
    """Runs of ``bronze_dbt_job`` that are queued or running on ``instance``."""
    return list(
        instance.get_runs(
            filters=RunsFilter(job_name=bronze_dbt_job.name, statuses=list(_IN_FLIGHT)), limit=5
        )
    )


def evaluate_bronze_schedule(instance, now: datetime) -> RunRequest | SkipReason:
    """Skip while a previous run is still in flight; else one ranged run over the last 3 days."""
    active = active_dbt_runs(instance)
    if active:
        ids = ", ".join(run.run_id[:8] for run in active)
        return SkipReason(f"bronze_dbt_job still in flight ({ids}); not starting another load")
    first, last = schedule_partition_keys(now)
    return RunRequest(tags={RANGE_START_TAG: first, RANGE_END_TAG: last})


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
def bronze_dbt_schedule(context: ScheduleEvaluationContext) -> RunRequest | SkipReason:
    return evaluate_bronze_schedule(context.instance, context.scheduled_execution_time)
