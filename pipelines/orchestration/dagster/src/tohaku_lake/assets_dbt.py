"""The dbt ``events`` and ``core`` models as one Dagster asset, without partitions.

Every 10-minute tick runs ``dbt build``: ``events`` reads the new Iceberg snapshots of ``raw``
(macros/events_load.sql), ``core.stg_<table>`` is a view over it. Nothing is windowed by day: the
watermark is a snapshot id kept in ``events`` itself, so a late-committed record is picked up by
the next run, and a rebuild is ``dbt run --full-refresh`` (``raw`` keeps everything). The
schedule skips while the previous run is still in flight.
"""

import json
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from dagster import (
    AssetExecutionContext,
    AssetKey,
    DagsterRunStatus,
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

from .resources import LakeResource
from .schema_contract import assert_contract

_PACKAGE_DIR = Path(__file__).resolve().parent
_PROJECT_DIR = _PACKAGE_DIR.parents[1]  # pipelines/orchestration/dagster (source checkout)
DBT_PROJECT_DIR = Path(
    os.environ.get("TOHAKU_DBT_PROJECT_DIR") or _PACKAGE_DIR.parents[3] / "transform" / "dbt"
)
DBT_PROFILES_DIR = Path(os.environ.get("DBT_PROFILES_DIR") or _PROJECT_DIR / "dbt_profiles")

dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR, profiles_dir=DBT_PROFILES_DIR)


def _ensure_manifest(project: DbtProject) -> Path:
    """``dbt parse`` once when the manifest is missing (fresh checkout, fresh container)."""
    if not project.manifest_path.exists():
        project.preparer.prepare(project)
    return project.manifest_path


class LakeTranslator(DagsterDbtTranslator):
    """Keys ``events/<table>`` and ``core/stg_<table>`` for the models, ``raw/<table>`` for the
    sources (the sink's tables)."""

    def get_asset_key(self, dbt_resource_props: dict[str, Any]) -> AssetKey:
        if dbt_resource_props["resource_type"] == "source":
            return AssetKey([dbt_resource_props["source_name"], dbt_resource_props["name"]])
        layer = dbt_resource_props["config"].get("schema") or "events"
        return AssetKey([layer, dbt_resource_props["name"]])

    def get_group_name(self, dbt_resource_props: dict[str, Any]) -> str:
        return "lake"


# dbt tests still run inside ``dbt build`` (a failure fails the run); the Dagster checks are
# the ones in checks.py, so the UI is not flooded with one check per dbt test.
TRANSLATOR = LakeTranslator(settings=DagsterDbtTranslatorSettings(enable_asset_checks=False))


def dbt_vars(schema_prefix: str) -> dict[str, str]:
    """dbt ``--vars``: the namespace prefix (empty in production, ``test_<run_id>_`` in tests)."""
    return {"schema_prefix": schema_prefix}


DBT_POOL = "dbt_lake"


@dbt_assets(
    manifest=_ensure_manifest(dbt_project),
    project=dbt_project,
    select="events core",
    name="lake_dbt",
    dagster_dbt_translator=TRANSLATOR,
    # Op-level guard for any run of these assets (UI launches carry no job tag): the pool's
    # limit is set in dagster.yaml.
    pool=DBT_POOL,
)
def lake_dbt(context: AssetExecutionContext, dbt: DbtCliResource, lake: LakeResource) -> Iterator:
    variables = dbt_vars(lake.schema_prefix)
    context.log.info(f"dbt vars: {variables}")
    assert_contract(lake, DBT_PROJECT_DIR)  # raises SchemaContractError before dbt touches events
    yield from dbt.cli(["build", "--vars", json.dumps(variables)], context=context).stream()


def dbt_resource() -> DbtCliResource:
    return DbtCliResource(project_dir=dbt_project)


# Run tag that dagster.yaml (DAGSTER_HOME) limits to one concurrent run: a manual run of this job
# queues behind a scheduled one, so two dbt runs never load ``events`` at the same time (both
# would read the same snapshot range and append it twice).
DBT_CONCURRENCY_TAG = "tohaku/dbt-lake"
lake_dbt_job = define_asset_job(
    "lake_dbt_job",
    selection=[lake_dbt],
    # No retry: the next tick is the retry. run_monitoring fails a run older than 30 minutes.
    tags={DBT_CONCURRENCY_TAG: "1", "dagster/max_runtime": "1800"},
)
# CANCELING counts as in flight: dbt may still be writing until the run's process stops.
_IN_FLIGHT = (
    DagsterRunStatus.QUEUED,
    DagsterRunStatus.STARTING,
    DagsterRunStatus.STARTED,
    DagsterRunStatus.CANCELING,
)


def active_dbt_runs(instance) -> list:
    """Runs of ``lake_dbt_job`` that are queued or running on ``instance``."""
    return list(
        instance.get_runs(
            filters=RunsFilter(job_name=lake_dbt_job.name, statuses=list(_IN_FLIGHT)), limit=5
        )
    )


def evaluate_lake_schedule(instance) -> RunRequest | SkipReason:
    """Skip while a previous run is still in flight; else request one run."""
    active = active_dbt_runs(instance)
    if active:
        ids = ", ".join(run.run_id[:8] for run in active)
        return SkipReason(f"lake_dbt_job still in flight ({ids}); not starting another load")
    return RunRequest()


SCHEDULE_STATUS = (
    DefaultScheduleStatus.RUNNING
    if os.environ.get("TOHAKU_DAGSTER_SCHEDULES", "").strip().lower() == "running"
    else DefaultScheduleStatus.STOPPED
)


@schedule(
    name="lake_dbt_schedule",
    cron_schedule="*/10 * * * *",
    job=lake_dbt_job,
    execution_timezone="UTC",
    default_status=SCHEDULE_STATUS,
)
def lake_dbt_schedule(context: ScheduleEvaluationContext) -> RunRequest | SkipReason:
    return evaluate_lake_schedule(context.instance)
