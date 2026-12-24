"""Iceberg maintenance through Trino: optimize, snapshot expiry, orphan files.

The SQL builders are pure functions (unit-tested without a stack); the job runs them on the
``lake`` resource's namespaces. ``raw`` is never deleted from: it is the permanent record, and
``table_changes`` (which loads ``events``) cannot read snapshots that contain delete files.
Every time is UTC.

Trino 484 notes, found while building this:
- ``EXECUTE optimize WHERE`` only accepts a predicate the partitioning fully enforces. On
  ``day(kafka_ts)`` that is a day-aligned ``TIMESTAMP '... UTC'`` literal; ``DATE '...'`` or a
  mid-day timestamp fails with "Unexpected FilterNode found in plan".
- ``expire_snapshots`` / ``remove_orphan_files`` refuse a threshold below the catalog minimum
  (7 days). The retention of ``raw`` and ``events`` is exactly that minimum, so no session
  override is needed (and none is wanted: it would let a typo drop the watermark snapshot).
"""

import math
import re
from datetime import UTC, date, datetime, time, timedelta

from dagster import AssetKey, AssetObservation, Config, OpExecutionContext, job, op

from . import trino
from .landing.store import RAW_TABLES
from .resources import LakeResource
from .sources import SOURCE_TABLES, UNPARTITIONED_EVENTS_TABLES, qualified
from .sources import identifier as _identifier

SNAPSHOT_RETENTION = "7d"
# Performance analytics (spec 2026-12-10-perf-analytics, section 5.0). The current-state tables of
# core are merge targets: every merge writes position-delete files, so they are compacted (no
# predicate: Trino 484 only accepts one the partitioning fully enforces) and their snapshots expire.
# The marts are replaced on every run (CREATE OR REPLACE): compacting a table that is replaced
# anyway is useless and can conflict with the replace, so they only expire snapshots.
CURRENT_TABLES = ("attempt_current", "intent_current")
MART_TABLES = (
    "fct_payment_attempt",
    "fct_payment_order",
    "fee_cost",
    "fee_variance",
    "fee_revenue",
    "fee_margin_daily",
    "fct_recon_event",
    "fct_recon_file_line",
    "fct_refund",
    "fct_dispute",
)
# raw keeps every snapshot back to the events watermark (spec 2026-11-12 section 3.1): never
# below the catalog minimum, never above 30 days (past that, dbt has been down for a month and
# alerts fired long ago; the watermark is then expired and --full-refresh rebuilds events).
RAW_RETENTION_FLOOR_HOURS = 168
RAW_RETENTION_CAP_HOURS = 720

# Recon tables of core that merge every run, so each run leaves small files (spec 2026-12-10
# Lát A §9): table -> its month() partition column. Only the current and previous month are
# compacted; older months are not rewritten by recon any more.
CORE_RECON_PARTITIONS: dict[str, str] = {
    "money_event": "event_date_vn",
    "recon_internal": "due_date",
    "recon_file_line": "settlement_date",
    "recon_status_history": "computed_at",
}
_TIMESTAMP_PARTITIONS = frozenset({"computed_at"})

# Landing raw tables are unpartitioned: optimize only the files ingested in the last N days.
# Unverified on Trino 484 (the note above says optimize WHERE must be partition-enforced): the
# first run against a real stack decides; if it is refused, drop the WHERE (tables are small).
LANDING_OPTIMIZE_DAYS = 2

_DURATION = re.compile(r"\d+(\.\d+)?(ms|s|m|h|d)")


def _utc_literal(moment: datetime) -> str:
    return f"TIMESTAMP '{moment.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S')} UTC'"


def _midnight(day: date) -> datetime:
    return datetime.combine(day, time(), tzinfo=UTC)


# -- SQL builders ---------------------------------------------------------------------------------


def optimize_sql(layer: str, table: str, before_day: date, prefix: str = "") -> str:
    """Compact the partitions strictly before ``before_day``: ``kafka_ts`` (day partition of the
    sink, with zone) for ``raw``, ``source_ts`` (timestamp without zone, UTC) for ``events``.
    For the ``core`` recon tables: the month of ``before_day`` and the month before it."""
    if layer == "landing":
        # Raw landing tables are append-only: only the last 2 days of ingests are small files.
        cutoff = _midnight(before_day) - timedelta(days=LANDING_OPTIMIZE_DAYS)
        return (
            f"ALTER TABLE {qualified('raw', table, prefix)} EXECUTE optimize "
            f"WHERE ingested_at >= {_utc_literal(cutoff)}"
        )
    target = qualified(layer, table, prefix)
    if layer == "raw":
        return (
            f"ALTER TABLE {target} EXECUTE optimize "
            f"WHERE kafka_ts < {_utc_literal(_midnight(before_day))}"
        )
    if layer == "events":
        if table in UNPARTITIONED_EVENTS_TABLES:
            return f"ALTER TABLE {target} EXECUTE optimize"
        return (
            f"ALTER TABLE {target} EXECUTE optimize "
            f"WHERE source_ts < TIMESTAMP '{before_day.isoformat()} 00:00:00'"
        )
    if layer == "core" and table in CURRENT_TABLES:
        return f"ALTER TABLE {target} EXECUTE optimize"
    if layer == "core" and table in CORE_RECON_PARTITIONS:
        column = CORE_RECON_PARTITIONS[table]
        prev = date(before_day.year - (before_day.month == 1), (before_day.month - 2) % 12 + 1, 1)
        bound = (
            _utc_literal(_midnight(prev))
            if column in _TIMESTAMP_PARTITIONS
            else f"DATE '{prev.isoformat()}'"
        )
        return f"ALTER TABLE {target} EXECUTE optimize WHERE {column} >= {bound}"
    raise ValueError(f"no optimize for layer {layer!r} table {table!r}")


def expire_sql(layer: str, table: str, retention: str, prefix: str = "") -> list[str]:
    """Expire snapshots older than ``retention`` (Trino duration, e.g. ``7d``), then delete files
    no snapshot references."""
    if not _DURATION.fullmatch(retention or ""):
        raise ValueError(f"retention must be a Trino duration like 7d, got {retention!r}")
    target = qualified(layer, table, prefix)
    return [
        f"ALTER TABLE {target} EXECUTE expire_snapshots(retention_threshold => '{retention}')",
        f"ALTER TABLE {target} EXECUTE remove_orphan_files(retention_threshold => '{retention}')",
    ]


def raw_retention_hours(watermark_committed_at: datetime | None, now: datetime) -> int:
    """Expiry threshold of ``raw.<table>`` in hours: old enough to keep the snapshot the next dbt
    load starts from. No watermark (events empty) or a watermark ahead of ``now`` (clock skew)
    gives the floor."""
    if watermark_committed_at is None:
        return RAW_RETENTION_FLOOR_HOURS
    age_hours = (now - watermark_committed_at).total_seconds() / 3600
    wanted = math.ceil(age_hours) + 1 if age_hours > 0 else 0
    return min(RAW_RETENTION_CAP_HOURS, max(RAW_RETENTION_FLOOR_HOURS, wanted))


def watermark_committed_at_sql(table: str, prefix: str = "") -> str:
    """Commit time of the raw snapshot the newest events row was loaded from."""
    return f"SELECT max(raw_committed_at) FROM {qualified('events', table, prefix)}"


# -- job ------------------------------------------------------------------------------------------


MAINTENANCE_MAX_RUN_TIME = "2h"


class MaintenanceFailed(Exception):
    """Raised at the end of the op when any step of any table failed; lists every failure."""


def _existing_tables(lake: LakeResource, layer: str) -> set[str]:
    rows = trino.query(
        "SELECT table_name FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{_identifier(lake.namespace(layer))}'",
        lake.trino_url,
        max_run_time=MAINTENANCE_MAX_RUN_TIME,
    )
    return {row[0] for row in rows}


def _today() -> date:
    return datetime.now(UTC).date()


class MaintenanceConfig(Config):
    # ISO day; partitions strictly before it are compacted. Default: today (UTC).
    before_day: str | None = None
    snapshot_retention: str = SNAPSHOT_RETENTION


# No output: the op yields one AssetObservation per raw table (expiry threshold).
@op(out={})
def maintenance_tables(context: OpExecutionContext, config: MaintenanceConfig, lake: LakeResource):
    """Compact the past-day partitions of ``raw`` and ``events`` (today's partition belongs to
    the sink and to the running load), then expire their snapshots and orphan files.

    Each step of each table runs on its own: a failure (a commit conflict with the sink or a
    load, a timeout) is logged, the other tables still run, and the op fails at the end so the
    run is retried (job tags). A raw table whose watermark cannot be read is not expired."""
    day = date.fromisoformat(config.before_day) if config.before_day else _today()
    failures: list[str] = []
    loaded = _existing_tables(lake, "events")
    for layer in ("raw", "events"):
        existing = _existing_tables(lake, layer)
        for table in SOURCE_TABLES:
            if table not in existing:
                context.log.info(f"{layer}.{table}: not created yet, skipped")
                continue
            name = f"{layer}.{table}"
            try:
                sql = optimize_sql(layer, table, day, lake.schema_prefix)
                result = trino.query(sql, lake.trino_url, max_run_time=MAINTENANCE_MAX_RUN_TIME)
                context.log.info(f"{sql} -> {result}")
            except Exception as error:  # noqa: BLE001 - every failure is reported at the end
                failures.append(f"{name}: optimize: {error}")
                context.log.error(failures[-1])
            if layer == "raw":
                try:
                    retention = f"{_raw_retention(lake, table, table in loaded)}h"
                except Exception as error:  # noqa: BLE001
                    failures.append(f"{name}: watermark read failed, not expired: {error}")
                    context.log.error(failures[-1])
                    continue
            else:
                retention = config.snapshot_retention
            try:
                results = trino.execute_all(
                    expire_sql(layer, table, retention, lake.schema_prefix),
                    lake.trino_url,
                    max_run_time=MAINTENANCE_MAX_RUN_TIME,
                )
                context.log.info(f"{name}: expired snapshots ({retention}), orphans {results[-1]}")
            except Exception as error:  # noqa: BLE001
                failures.append(f"{name}: expire: {error}")
                context.log.error(failures[-1])
                continue
            if layer == "raw":
                yield AssetObservation(
                    asset_key=AssetKey(["raw", table]),
                    metadata={"expire_retention_hours": int(retention[:-1])},
                )
    _maintain_analytics(context, lake, day, config.snapshot_retention, failures)
    _maintain_landing_raw(context, lake, day, config.snapshot_retention, failures)
    _maintain_core_recon(context, lake, day, config.snapshot_retention, failures)
    if failures:
        raise MaintenanceFailed("; ".join(failures))


def _maintain_analytics(
    context: OpExecutionContext,
    lake: LakeResource,
    before_day: date,
    retention: str,
    failures: list[str],
) -> None:
    """Optimize and expire the current-state tables; only expire the marts (see CURRENT_TABLES)."""
    for layer, tables, optimize in (
        ("core", CURRENT_TABLES, True),
        ("marts", MART_TABLES, False),
    ):
        existing = _existing_tables(lake, layer)
        for table in tables:
            if table not in existing:
                continue
            name = f"{layer}.{table}"
            if optimize:
                try:
                    trino.query(
                        optimize_sql(layer, table, before_day, lake.schema_prefix),
                        lake.trino_url,
                        max_run_time=MAINTENANCE_MAX_RUN_TIME,
                    )
                except Exception as error:  # noqa: BLE001 - every failure is reported at the end
                    failures.append(f"{name}: optimize: {error}")
                    context.log.error(failures[-1])
            try:
                trino.execute_all(
                    expire_sql(layer, table, retention, lake.schema_prefix),
                    lake.trino_url,
                    max_run_time=MAINTENANCE_MAX_RUN_TIME,
                )
            except Exception as error:  # noqa: BLE001
                failures.append(f"{name}: expire: {error}")
                context.log.error(failures[-1])


def _maintain_landing_raw(
    context: OpExecutionContext,
    lake: LakeResource,
    day: date,
    retention: str,
    failures: list[str],
) -> None:
    """Layer ``landing``: compact recent ingests and expire snapshots; never deletes rows."""
    existing_raw = _existing_tables(lake, "raw")
    for table in RAW_TABLES:
        if table not in existing_raw:
            continue
        try:
            sqls = [optimize_sql("landing", table, day, lake.schema_prefix)]
            sqls += expire_sql("raw", table, retention, lake.schema_prefix)
            trino.execute_all(sqls, lake.trino_url, max_run_time=MAINTENANCE_MAX_RUN_TIME)
            context.log.info(f"landing.{table}: optimized and expired ({retention})")
        except Exception as error:  # noqa: BLE001
            failures.append(f"raw.{table}: landing maintenance: {error}")
            context.log.error(failures[-1])


def _maintain_core_recon(
    context: OpExecutionContext, lake: LakeResource, day: date, retention: str, failures: list[str]
) -> None:
    existing = _existing_tables(lake, "core")
    for table in CORE_RECON_PARTITIONS:
        if table not in existing:
            continue
        sqls = [optimize_sql("core", table, day, lake.schema_prefix)]
        sqls += expire_sql("core", table, retention, lake.schema_prefix)
        try:
            trino.execute_all(sqls, lake.trino_url, max_run_time=MAINTENANCE_MAX_RUN_TIME)
            context.log.info(f"core.{table}: optimized and expired ({retention})")
        except Exception as error:  # noqa: BLE001 - e.g. a commit conflict with a recon run
            failures.append(f"core.{table}: {error}")
            context.log.error(failures[-1])


def _raw_retention(lake: LakeResource, table: str, events_exists: bool) -> int:
    """Threshold for raw.<table>; a failed watermark read raises (fail closed: no expiry)."""
    watermark = None
    if events_exists:
        watermark = trino.query(
            watermark_committed_at_sql(table, lake.schema_prefix),
            lake.trino_url,
            max_run_time=MAINTENANCE_MAX_RUN_TIME,
        )[0][0]
    return raw_retention_hours(watermark, datetime.now(UTC))


# Retried from the failed step (a commit conflict is transient); bounded at 3 hours.
@job(
    tags={
        "dagster/max_runtime": "10800",
        "dagster/max_retries": "2",
        "dagster/retry_strategy": "FROM_FAILURE",
    }
)
def maintenance():
    maintenance_tables()
