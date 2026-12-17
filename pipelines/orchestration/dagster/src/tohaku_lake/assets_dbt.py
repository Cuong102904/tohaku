"""The dbt ``events`` and ``core`` models as one Dagster asset, without partitions.

A run is ``dbt build``: ``events`` reads the new Iceberg snapshots of ``raw``
(macros/events_load.sql), ``core.stg_<table>`` is a view over it. Runs are data-driven (spec
2026-11-12 section 4.4b): the models carry ``AutomationCondition.eager()`` and are requested when
the observation of ``raw/<table>`` (raw_observe.py) reports a new data snapshot. ``eager`` never
requests while a run of the asset is in flight; the run tag and the pool below also hold for
runs launched by hand. A rebuild is ``dbt run --full-refresh`` (``raw`` keeps everything).
"""

import json
import os
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSelection,
    AutomationCondition,
    DefaultScheduleStatus,
    define_asset_job,
)
from dagster_dbt import (
    DagsterDbtTranslator,
    DagsterDbtTranslatorSettings,
    DbtCliResource,
    DbtProject,
    dbt_assets,
)

from . import trino
from .landing import store
from .resources import LakeResource
from .schema_contract import assert_contract

_PACKAGE_DIR = Path(__file__).resolve().parent
_PROJECT_DIR = _PACKAGE_DIR.parents[1]  # pipelines/orchestration/dagster (source checkout)
DBT_PROJECT_DIR = Path(
    os.environ.get("TOHAKU_DBT_PROJECT_DIR") or _PACKAGE_DIR.parents[3] / "transform" / "dbt"
)
DBT_PROFILES_DIR = Path(os.environ.get("DBT_PROFILES_DIR") or _PROJECT_DIR / "dbt_profiles")

dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR, profiles_dir=DBT_PROFILES_DIR)


# Directories of the dbt project that hold dbt's own output, not sources.
_DBT_OUTPUT_DIRS = {"target", "logs", "dbt_packages"}


def manifest_is_stale(project_dir: Path, manifest_path: Path) -> bool:
    """True when the manifest is missing or older than any source file of the dbt project
    (models, macros, type maps, seeds, dbt_project.yml). The asset graph is built from the
    manifest, so a stale one would name nodes ``dbt build`` no longer has."""
    if not manifest_path.exists():
        return True
    built = manifest_path.stat().st_mtime
    for path in project_dir.rglob("*"):
        relative = path.relative_to(project_dir)
        if relative.parts[0] in _DBT_OUTPUT_DIRS or not path.is_file():
            continue
        if path.stat().st_mtime > built:
            return True
    return False


def _ensure_manifest(project: DbtProject) -> Path:
    """``dbt parse`` when the manifest is missing or stale. The image ships a manifest parsed at
    build time (Dockerfile), so this only parses where the project is edited in place (a host
    checkout, or the local-only bind mount of docker-compose.yml)."""
    if manifest_is_stale(project.project_dir, project.manifest_path):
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

    def get_automation_condition(
        self, dbt_resource_props: dict[str, Any]
    ) -> AutomationCondition | None:
        if dbt_resource_props["resource_type"] == "source":
            return None
        return AutomationCondition.eager()


# dbt tests still run inside ``dbt build`` (a failure fails the run); the Dagster checks are
# the ones in checks.py, so the UI is not flooded with one check per dbt test.
TRANSLATOR = LakeTranslator(settings=DagsterDbtTranslatorSettings(enable_asset_checks=False))


def dbt_vars(schema_prefix: str) -> dict[str, str]:
    """dbt ``--vars``: the namespace prefix (empty in production, ``test_<run_id>_`` in tests)."""
    return {"schema_prefix": schema_prefix}


DBT_POOL = "dbt_lake"


def ensure_landing_tables(lake: LakeResource) -> None:
    """core reads the landing tables; create them empty if landing_ingest never ran (fresh lake)."""
    catalog = store.rest_catalog(lakekeeper_url=lake.lakekeeper_url, warehouse=lake.warehouse)
    store.ensure_tables(catalog, lake.namespace("raw"))


@dbt_assets(
    manifest=_ensure_manifest(dbt_project),
    project=dbt_project,
    select="events core",
    # recon and fraud have their own assets: no dbt node may belong to two assets.
    # tag:perf: the performance current-state tables (core.attempt_current, intent_current) run in
    # perf_dbt, not in this eager loading path (spec 2026-12-10-perf-analytics, section 5.0).
    # tag:disp: the refund/dispute facts and marts run in disp_dbt (S12), likewise.
    exclude="tag:recon tag:fraud tag:perf tag:disp",
    name="lake_dbt",
    dagster_dbt_translator=TRANSLATOR,
    # Op-level guard for any run of these assets (UI launches carry no job tag): the pool's
    # limit is set in dagster.yaml.
    pool=DBT_POOL,
)
def lake_dbt(context: AssetExecutionContext, dbt: DbtCliResource, lake: LakeResource) -> Iterator:
    ensure_landing_tables(lake)
    variables = dbt_vars(lake.schema_prefix)
    context.log.info(f"dbt vars: {variables}")
    assert_contract(lake, DBT_PROJECT_DIR)  # raises SchemaContractError before dbt touches events
    yield from dbt.cli(["build", "--vars", json.dumps(variables)], context=context).stream()


VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")


def vn_today_iso(now: datetime | None = None) -> str:
    """Return today's date in Asia/Ho_Chi_Minh (UTC+7) as YYYY-MM-DD."""
    current = now if now is not None else datetime.now(UTC)
    if current.tzinfo is None or current.utcoffset() is None:
        raise ValueError("now must be timezone-aware UTC")
    return current.astimezone(VN_TZ).date().isoformat()


def recon_dbt_vars(
    schema_prefix: str, as_of: str | None = None, now: datetime | None = None
) -> dict[str, str]:
    """dbt ``--vars`` for recon models: namespace prefix and VN reporting date ``as_of``."""
    return {"schema_prefix": schema_prefix, "as_of": as_of or vn_today_iso(now)}


class ReconTranslator(LakeTranslator):
    """Keys ``core/<model>`` and ``raw/<table>``; triggers eagerly on landing updates, ignoring
    CDC updates on ``core/stg_payment_attempt`` (decision 010)."""

    def get_group_name(self, dbt_resource_props: dict[str, Any]) -> str:
        return "recon"

    def get_automation_condition(
        self, dbt_resource_props: dict[str, Any]
    ) -> AutomationCondition | None:
        if dbt_resource_props["resource_type"] == "source":
            return None
        return AutomationCondition.eager().ignore(AssetSelection.assets(*CDC_STAGING_KEYS))


# CDC staging views read by recon and fraud models. Their updates never trigger those assets
# (decision 010): recon runs on landing files and its daily schedule, and picks up CDC changes
# through its own watermarks.
CDC_STAGING_KEYS = tuple(
    AssetKey(["core", f"stg_{table}"])
    for table in ("payment_attempt", "merchant_connector_account", "captures", "refund", "dispute")
)


RECON_TRANSLATOR = ReconTranslator(settings=DagsterDbtTranslatorSettings(enable_asset_checks=False))
RECON_DBT_POOL = "dbt_recon"
RECON_DBT_CONCURRENCY_TAG = "tohaku/recon-dbt"
RECON_DBT_RUN_TAGS = {
    RECON_DBT_CONCURRENCY_TAG: "1",
    "dagster/max_runtime": "1800",
    "dagster/max_retries": "3",
    "dagster/retry_strategy": "FROM_FAILURE",
}


@dbt_assets(
    manifest=_ensure_manifest(dbt_project),
    project=dbt_project,
    select="tag:recon",
    name="recon_dbt",
    dagster_dbt_translator=RECON_TRANSLATOR,
    pool=RECON_DBT_POOL,
)
def recon_dbt(context: AssetExecutionContext, dbt: DbtCliResource, lake: LakeResource) -> Iterator:
    variables = recon_dbt_vars(lake.schema_prefix)
    context.log.info(f"recon dbt vars: {variables}")
    yield from dbt.cli(["build", "--vars", json.dumps(variables)], context=context).stream()


class FraudTranslator(ReconTranslator):
    """``core/fraud_report``: runs after ``landing_ingest`` brings fraud report files."""

    def get_group_name(self, dbt_resource_props: dict[str, Any]) -> str:
        return "fraud"


FRAUD_TRANSLATOR = FraudTranslator(settings=DagsterDbtTranslatorSettings(enable_asset_checks=False))


@dbt_assets(
    manifest=_ensure_manifest(dbt_project),
    project=dbt_project,
    select="tag:fraud",
    name="fraud_dbt",
    dagster_dbt_translator=FRAUD_TRANSLATOR,
    pool=DBT_POOL,
)
def fraud_dbt(context: AssetExecutionContext, dbt: DbtCliResource, lake: LakeResource) -> Iterator:
    variables = dbt_vars(lake.schema_prefix)
    context.log.info(f"fraud dbt vars: {variables}")
    yield from dbt.cli(["build", "--vars", json.dumps(variables)], context=context).stream()


recon_dbt_job = define_asset_job(
    "recon_dbt_job",
    selection=AssetSelection.assets(recon_dbt).without_checks(),
    tags=RECON_DBT_RUN_TAGS,
)


class FeeTranslator(LakeTranslator):
    """Keys ``marts/<model>``. No automation condition: the fee marts run after recon in
    ``recon_fee_dbt_job`` (spec 2026-12-08-fee-margin), never on their own."""

    def get_group_name(self, dbt_resource_props: dict[str, Any]) -> str:
        return "fee"

    def get_automation_condition(
        self, dbt_resource_props: dict[str, Any]
    ) -> AutomationCondition | None:
        return None


FEE_TRANSLATOR = FeeTranslator(settings=DagsterDbtTranslatorSettings(enable_asset_checks=False))


def recon_as_of(lake: LakeResource) -> str:
    """The ``as_of`` of the latest recon run (``core.recon_run_input``), so the fee marts use the
    very date recon used; the fee run never derives its own date from the clock.

    Only a run that ``record_recon_run`` committed counts: ``recon_run_input`` is rebuilt at the
    start of every recon run, so after a failed run it holds watermarks that ``recon_internal``
    never reached, and the marts would mix the new cut-off with the old file side."""
    rows = trino.query(
        f"SELECT max(i.as_of) FROM iceberg.{lake.namespace('core')}.recon_run_input i "
        f"JOIN iceberg.{lake.namespace('core')}.recon_run r ON r.run_id = i.run_id",
        lake.trino_url,
    )
    if not rows or rows[0][0] is None:
        raise RuntimeError(
            "core.recon_run_input has no committed run in core.recon_run: "
            "run recon_dbt successfully before fee_dbt"
        )
    return rows[0][0].isoformat()


@dbt_assets(
    manifest=_ensure_manifest(dbt_project),
    project=dbt_project,
    select="tag:fee",
    name="fee_dbt",
    dagster_dbt_translator=FEE_TRANSLATOR,
    pool=RECON_DBT_POOL,
)
def fee_dbt(context: AssetExecutionContext, dbt: DbtCliResource, lake: LakeResource) -> Iterator:
    variables = recon_dbt_vars(lake.schema_prefix, as_of=recon_as_of(lake))
    context.log.info(f"fee dbt vars: {variables}")
    yield from dbt.cli(["build", "--vars", json.dumps(variables)], context=context).stream()


class ReconMartTranslator(FeeTranslator):
    """Keys ``marts/<model>``, group ``recon_mart``. No automation condition: the recon marts run after
    recon in ``recon_fee_dbt_job`` (spec 2026-12-13-recon-analytics §5.5), never on their own."""

    def get_group_name(self, dbt_resource_props: dict[str, Any]) -> str:
        return "recon_mart"


RECON_MART_TRANSLATOR = ReconMartTranslator(
    settings=DagsterDbtTranslatorSettings(enable_asset_checks=False)
)


@dbt_assets(
    manifest=_ensure_manifest(dbt_project),
    project=dbt_project,
    select="tag:recon_mart",
    name="recon_mart_dbt",
    dagster_dbt_translator=RECON_MART_TRANSLATOR,
    pool=RECON_DBT_POOL,
)
def recon_mart_dbt(
    context: AssetExecutionContext, dbt: DbtCliResource, lake: LakeResource
) -> Iterator:
    # The as_of of the last committed recon run: every age and due flag of the marts is measured
    # against it, never against the clock or core's per-row as_of.
    variables = recon_dbt_vars(lake.schema_prefix, as_of=recon_as_of(lake))
    context.log.info(f"recon mart dbt vars: {variables}")
    yield from dbt.cli(["build", "--vars", json.dumps(variables)], context=context).stream()


# One run: recon first, then the fee marts. Dagster starts the fee step only when the recon step
# succeeded, and the marts have their own tag (not ``recon``), so a mart failure never stops
# ``record_recon_run`` (the S6 watermark).
recon_fee_dbt_job = define_asset_job(
    "recon_fee_dbt_job",
    selection=AssetSelection.assets(recon_dbt, fee_dbt, recon_mart_dbt).without_checks(),
    tags=RECON_DBT_RUN_TAGS,
)


def perf_as_of(now: datetime | None = None, fixed: str | None = None) -> str:
    """The VN date the performance marts report up to: yesterday, the last complete day. The cut-off
    for abandoned 3DS attempts is 00:00 VN of the day after it, so an attempt of today, whose 3DS may
    still be open, is ``pending`` and never counted as abandoned (spec 2026-12-10-perf-analytics).

    ``TOHAKU_PERF_AS_OF=YYYY-MM-DD`` (or ``fixed``) pins the date, to replay a day or to run the
    simulator's fixed window; it is unset in production and a malformed value raises."""
    pinned = (fixed if fixed is not None else os.environ.get("TOHAKU_PERF_AS_OF", "")).strip()
    if pinned:
        return date.fromisoformat(pinned).isoformat()
    current = now if now is not None else datetime.now(UTC)
    if current.tzinfo is None or current.utcoffset() is None:
        raise ValueError("now must be timezone-aware UTC")
    return (current.astimezone(VN_TZ).date() - timedelta(days=1)).isoformat()


class PerfTranslator(LakeTranslator):
    """Keys ``core/<model>`` and ``marts/<model>`` of the performance analytics. No automation
    condition: they run in ``perf_dbt_job`` (daily), never on a raw commit."""

    def get_group_name(self, dbt_resource_props: dict[str, Any]) -> str:
        return "perf"

    def get_automation_condition(
        self, dbt_resource_props: dict[str, Any]
    ) -> AutomationCondition | None:
        return None


PERF_TRANSLATOR = PerfTranslator(settings=DagsterDbtTranslatorSettings(enable_asset_checks=False))


@dbt_assets(
    manifest=_ensure_manifest(dbt_project),
    project=dbt_project,
    select="tag:perf",
    name="perf_dbt",
    dagster_dbt_translator=PERF_TRANSLATOR,
    pool=RECON_DBT_POOL,
)
def perf_dbt(context: AssetExecutionContext, dbt: DbtCliResource, lake: LakeResource) -> Iterator:
    variables = recon_dbt_vars(lake.schema_prefix, as_of=perf_as_of())
    context.log.info(f"perf dbt vars: {variables}")
    # The seed (error groups) first, then core.attempt_current / intent_current and the marts.
    yield from dbt.cli(["build", "--vars", json.dumps(variables)], context=context).stream()


perf_dbt_job = define_asset_job(
    "perf_dbt_job",
    selection=AssetSelection.assets(perf_dbt).without_checks(),
    tags=RECON_DBT_RUN_TAGS,
)


def dbt_resource() -> DbtCliResource:
    return DbtCliResource(project_dir=dbt_project)


# Run tag that dagster.yaml (DAGSTER_HOME) limits to one concurrent run: a manual run queues
# behind an automated one, so two dbt runs never load ``events`` at the same time (both would read
# the same snapshot range and append it twice).
DBT_CONCURRENCY_TAG = "tohaku/dbt-lake"
# Tags of every dbt run, whether launched by the automation sensor (definitions.py) or by hand
# through lake_dbt_job. ``eager`` requests a run only when raw changes, so a failed load (Trino
# blip, Iceberg commit conflict) would otherwise wait for the next sink commit: the run is retried
# (run_retries in dagster.yaml). A retry is safe because the events load is one Iceberg commit
# from the stored watermark. run_monitoring fails a run older than 30 minutes, so a hung run does
# not hold the tag and the pool forever.
DBT_RUN_TAGS = {
    DBT_CONCURRENCY_TAG: "1",
    "dagster/max_runtime": "1800",
    "dagster/max_retries": "3",
    "dagster/retry_strategy": "FROM_FAILURE",
}
lake_dbt_job = define_asset_job("lake_dbt_job", selection=[lake_dbt], tags=DBT_RUN_TAGS)
# Schedules and the automation sensor start STOPPED unless TOHAKU_DAGSTER_SCHEDULES=running: turn
# them on once the production raw tables exist (a dbt run on a missing source fails).
SCHEDULE_STATUS = (
    DefaultScheduleStatus.RUNNING
    if os.environ.get("TOHAKU_DAGSTER_SCHEDULES", "").strip().lower() == "running"
    else DefaultScheduleStatus.STOPPED
)


class DispTranslator(PerfTranslator):
    """Keys ``core/<model>`` and ``marts/<model>`` of the refund/dispute analytics (S12). No
    automation condition: they run in ``disp_dbt_job`` (daily), never on a raw commit."""

    def get_group_name(self, dbt_resource_props: dict[str, Any]) -> str:
        return "disp"


DISP_TRANSLATOR = DispTranslator(settings=DagsterDbtTranslatorSettings(enable_asset_checks=False))


@dbt_assets(
    manifest=_ensure_manifest(dbt_project),
    project=dbt_project,
    select="tag:disp",
    name="disp_dbt",
    dagster_dbt_translator=DISP_TRANSLATOR,
    pool=RECON_DBT_POOL,
)
def disp_dbt(context: AssetExecutionContext, dbt: DbtCliResource, lake: LakeResource) -> Iterator:
    # Same cut-off as perf: the last complete VN day.
    variables = recon_dbt_vars(lake.schema_prefix, as_of=perf_as_of())
    context.log.info(f"disp dbt vars: {variables}")
    yield from dbt.cli(["build", "--vars", json.dumps(variables)], context=context).stream()


disp_dbt_job = define_asset_job(
    "disp_dbt_job",
    selection=AssetSelection.assets(disp_dbt).without_checks(),
    tags=RECON_DBT_RUN_TAGS,
)
