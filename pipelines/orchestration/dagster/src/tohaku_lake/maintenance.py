"""Iceberg maintenance through Trino: optimize, snapshot expiry, orphan files, raw retention.

The SQL builders are pure functions (unit-tested without a stack); the jobs run them on the
``lake`` resource's namespace. Every time is UTC.

Trino 484 notes, found while building this:
- ``EXECUTE optimize WHERE`` only accepts a predicate the partitioning fully enforces. On
  ``day(received_at)`` that is a day-aligned ``TIMESTAMP '... UTC'`` literal; ``DATE '...'`` or
  a mid-day timestamp fails with "Unexpected FilterNode found in plan".
- ``expire_snapshots`` / ``remove_orphan_files`` refuse a threshold below the catalog minimum
  (7 days) unless the session minimum is lowered on the same connection.
"""

import re
from datetime import UTC, date, datetime, time, timedelta

from dagster import AssetKey, Config, OpExecutionContext, job, op

from . import trino
from .resources import LakeResource

# Source table -> composite business key (both columns matter: snapshot rows share one lsn).
SOURCE_TABLES: dict[str, tuple[str, ...]] = {
    "payment_intent": ("payment_id", "merchant_id"),
    "payment_attempt": ("attempt_id", "merchant_id"),
}
RAW_SNAPSHOT_RETENTION = "3d"
BRONZE_SNAPSHOT_RETENTION = "7d"
RAW_ROW_RETENTION_DAYS = 3

_IDENTIFIER = re.compile(r"[a-z][a-z0-9_]*")
_DURATION = re.compile(r"\d+(\.\d+)?(ms|s|m|h|d)")


class RawRetentionBlocked(RuntimeError):
    """Deleting old ``_raw`` rows would lose changes the clean table does not have yet."""


# -- naming ---------------------------------------------------------------------------------------


def _identifier(value: str) -> str:
    if not _IDENTIFIER.fullmatch(value or ""):
        raise ValueError(f"not a plain lower-case identifier: {value!r}")
    return value


def qualified(table: str, schema: str = "bronze") -> str:
    return f'iceberg.{_identifier(schema)}."{_identifier(table)}"'


def raw_table(source: str) -> str:
    return f"cdc_{source}_raw"


def clean_table(source: str) -> str:
    return f"cdc_{source}"


def _source_of(table: str) -> str:
    source = table.removeprefix("cdc_").removesuffix("_raw")
    if source not in SOURCE_TABLES or table not in (raw_table(source), clean_table(source)):
        raise ValueError(f"unknown table {table!r}")
    return source


def _utc_literal(moment: datetime) -> str:
    return f"TIMESTAMP '{moment.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S')} UTC'"


def _midnight(day: date) -> datetime:
    return datetime.combine(day, time(), tzinfo=UTC)


# -- SQL builders ---------------------------------------------------------------------------------


def optimize_sql(table: str, before_day: date, schema: str = "bronze") -> str:
    """Compact the partitions strictly before ``before_day``: ``received_at`` (day partition of
    the sink) for ``_raw``, ``source_ts_ms`` (timestamp without zone, UTC) for the clean table.
    """
    target = qualified(table, schema)
    if table.endswith("_raw"):
        bound = _utc_literal(_midnight(before_day))
        return f"ALTER TABLE {target} EXECUTE optimize WHERE received_at < {bound}"
    bound = f"TIMESTAMP '{before_day.isoformat()} 00:00:00'"
    return f"ALTER TABLE {target} EXECUTE optimize WHERE source_ts_ms < {bound}"


def expire_sql(table: str, retention: str, schema: str = "bronze") -> list[str]:
    """Expire snapshots older than ``retention`` (Trino duration, e.g. ``7d``), then delete files
    no snapshot references. Must run on one connection (session properties)."""
    if not _DURATION.fullmatch(retention or ""):
        raise ValueError(f"retention must be a Trino duration like 7d, got {retention!r}")
    target = qualified(table, schema)
    return [
        f"SET SESSION iceberg.expire_snapshots_min_retention = '{retention}'",
        f"SET SESSION iceberg.remove_orphan_files_min_retention = '{retention}'",
        f"ALTER TABLE {target} EXECUTE expire_snapshots(retention_threshold => '{retention}')",
        f"ALTER TABLE {target} EXECUTE remove_orphan_files(retention_threshold => '{retention}')",
    ]


def raw_retention_cutoff(now: datetime, days: int = RAW_ROW_RETENTION_DAYS) -> datetime:
    """Midnight UTC ``days`` days back: day-aligned on the ``day(received_at)`` partitions, so
    whole old days go (as row-level deletes; ``optimize``/``expire`` reclaim the files)."""
    return _midnight(now.astimezone(UTC).date() - timedelta(days=days))


def raw_retention_sql(table: str, cutoff: datetime, schema: str = "bronze") -> str:
    """Delete ``_raw`` rows received before ``cutoff`` whose (pk, source_lsn) is already in the
    clean table. The membership test is in the DELETE itself, so a row the sink commits between
    the guard's check and this statement is never removed unmerged. (An uncorrelated row IN
    subquery: Trino 484 rejects the correlated EXISTS form.)"""
    if not table.endswith("_raw"):
        raise ValueError(f"raw retention only applies to _raw tables, got {table!r}")
    source = _source_of(table)
    key = SOURCE_TABLES[source]
    raw_key = ",\n       ".join(
        f"CASE WHEN op = 'd' THEN before.{column} ELSE after.{column} END" for column in key
    )
    return (
        f"DELETE FROM {qualified(table, schema)}\n"
        f"WHERE received_at < {_utc_literal(cutoff)}\n"
        f"  AND ({raw_key},\n       source.lsn) IN (\n"
        f"    SELECT {', '.join(key)}, source_lsn FROM {qualified(clean_table(source), schema)}\n"
        f"  )"
    )


def newest_doomed_sql(table: str, cutoff: datetime, schema: str = "bronze") -> str:
    """Newest ``received_at`` among the rows ``raw_retention_sql`` would delete (NULL: none)."""
    return (
        f"SELECT max(received_at) FROM {qualified(table, schema)} "
        f"WHERE received_at < {_utc_literal(cutoff)}"
    )


def unloaded_raw_sql(
    table: str, before: datetime, schema: str = "bronze", clean_exists: bool = True
) -> str:
    """``count(*), min(received_at)`` of the ``_raw`` rows received before ``before`` whose
    (pk, source_lsn) is not in the clean table. ``clean_exists=False``: the clean table is not
    created yet, so every such row counts.

    A LEFT JOIN, not NOT EXISTS: Trino 484 rejects the correlated subquery over the CASE
    expressions ("Given correlated subquery is not supported")."""
    source = _source_of(table)
    key = SOURCE_TABLES[source]
    raw = qualified(raw_table(source), schema)
    if not clean_exists:
        return (
            f"SELECT count(*), min(received_at) FROM {raw} "
            f"WHERE received_at < {_utc_literal(before)}"
        )
    keys = ",\n    ".join(
        f"CASE WHEN op = 'd' THEN before.{column} ELSE after.{column} END AS {column}"
        for column in key
    )
    matches = " AND ".join(f"c.{column} = r.{column}" for column in key)
    return (
        f"SELECT count(*), min(r.received_at) FROM (\n"
        f"  SELECT\n    {keys},\n    source.lsn AS source_lsn,\n    received_at\n"
        f"  FROM {raw}\n"
        f"  WHERE received_at < {_utc_literal(before)}\n"
        f") r\n"
        f"LEFT JOIN {qualified(clean_table(source), schema)} c\n"
        f"  ON {matches} AND c.source_lsn = r.source_lsn\n"
        f"WHERE c.source_lsn IS NULL"
    )


def check_raw_retention(
    table: str,
    newest_doomed: datetime | None,
    last_dbt_success: datetime | None,
    unmerged_rows: int,
) -> None:
    """Raise ``RawRetentionBlocked`` unless deleting the old rows of ``table`` is safe: the dbt
    asset succeeded after the newest row to delete, and every such row is in the clean table."""
    if newest_doomed is None:
        return  # nothing to delete
    if last_dbt_success is None or last_dbt_success <= newest_doomed:
        last = "never" if last_dbt_success is None else last_dbt_success.isoformat()
        raise RawRetentionBlocked(
            f"refusing to delete old rows of {table}: the last successful dbt run ({last}) is not "
            f"after the newest row to delete (received_at {newest_doomed.isoformat()}). "
            "Fix and run (or backfill) the dbt bronze asset first."
        )
    if unmerged_rows:
        raise RawRetentionBlocked(
            f"refusing to delete old rows of {table}: {unmerged_rows} row(s) are not in "
            f"{clean_table(_source_of(table))} yet. Backfill the dbt partitions of those days first."
        )


# -- jobs -----------------------------------------------------------------------------------------


def _existing_tables(lake: LakeResource) -> set[str]:
    rows = trino.query(
        "SELECT table_name FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{_identifier(lake.schema_name)}'",
        lake.trino_url,
    )
    return {row[0] for row in rows}


def _today() -> date:
    return datetime.now(UTC).date()


class OptimizeConfig(Config):
    # ISO day; partitions strictly before it are compacted. Default: today (UTC).
    before_day: str | None = None


def _optimize(context: OpExecutionContext, lake: LakeResource, tables: list[str], day: date):
    existing = _existing_tables(lake)
    for table in tables:
        if table not in existing:
            context.log.info(f"{table}: not created yet, skipped")
            continue
        sql = optimize_sql(table, day, lake.schema_name)
        result = trino.query(sql, lake.trino_url)
        context.log.info(f"{sql} -> {result}")


@op
def optimize_raw_tables(context: OpExecutionContext, config: OptimizeConfig, lake: LakeResource):
    """Compact ``_raw`` partitions of past days only: today's partition is the sink's."""
    day = date.fromisoformat(config.before_day) if config.before_day else _today()
    _optimize(context, lake, [raw_table(s) for s in SOURCE_TABLES], day)


@op
def optimize_bronze_tables(context: OpExecutionContext, config: OptimizeConfig, lake: LakeResource):
    """Compact clean-table partitions (business day) before today."""
    day = date.fromisoformat(config.before_day) if config.before_day else _today()
    _optimize(context, lake, [clean_table(s) for s in SOURCE_TABLES], day)


@job
def optimize_raw():
    optimize_raw_tables()


@job
def optimize_bronze():
    optimize_bronze_tables()


class ExpireConfig(Config):
    raw_snapshot_retention: str = RAW_SNAPSHOT_RETENTION
    bronze_snapshot_retention: str = BRONZE_SNAPSHOT_RETENTION
    raw_row_retention_days: int = RAW_ROW_RETENTION_DAYS
    # ISO-8601 instant of the last successful dbt run. Unset: read from the Dagster instance
    # (latest materialization of both dbt assets). Set only to test or to override knowingly.
    last_dbt_success: str | None = None


def dbt_asset_keys() -> list[AssetKey]:
    return [AssetKey(["bronze", clean_table(source)]) for source in SOURCE_TABLES]


def last_dbt_success_from_instance(context: OpExecutionContext) -> datetime | None:
    """Oldest of the latest successful materializations of the two dbt assets (both must have
    succeeded); None if either never did."""
    moments = []
    for key in dbt_asset_keys():
        event = context.instance.get_latest_materialization_event(key)
        if event is None:
            return None
        moments.append(datetime.fromtimestamp(event.timestamp, UTC))
    return min(moments)


@op
def expire_tables(context: OpExecutionContext, config: ExpireConfig, lake: LakeResource):
    """Expire snapshots and orphan files of the four tables, then drop ``_raw`` rows older than
    the retention, but only when the clean table already has them (``check_raw_retention``)."""
    existing = _existing_tables(lake)
    for source in SOURCE_TABLES:
        for table, retention in (
            (raw_table(source), config.raw_snapshot_retention),
            (clean_table(source), config.bronze_snapshot_retention),
        ):
            if table not in existing:
                context.log.info(f"{table}: not created yet, skipped")
                continue
            results = trino.execute_all(
                expire_sql(table, retention, lake.schema_name), lake.trino_url
            )
            context.log.info(f"{table}: expired snapshots ({retention}), orphans {results[-1]}")

    if config.last_dbt_success is not None:
        last_success = datetime.fromisoformat(config.last_dbt_success)
    else:
        last_success = last_dbt_success_from_instance(context)
    cutoff = raw_retention_cutoff(datetime.now(UTC), config.raw_row_retention_days)
    blocked: list[str] = []
    for source in SOURCE_TABLES:
        table = raw_table(source)
        if table not in existing:
            continue
        newest = trino.query(newest_doomed_sql(table, cutoff, lake.schema_name), lake.trino_url)[0][
            0
        ]
        if newest is None:
            context.log.info(f"{table}: no row received before {cutoff.isoformat()}")
            continue
        # No clean table at all: every old row is unmerged.
        check = unloaded_raw_sql(
            table, cutoff, lake.schema_name, clean_exists=clean_table(source) in existing
        )
        unmerged = int(trino.query(check, lake.trino_url)[0][0])
        try:
            check_raw_retention(table, newest, last_success, unmerged)
        except RawRetentionBlocked as error:
            context.log.error(str(error))
            blocked.append(str(error))
            continue
        trino.execute(raw_retention_sql(table, cutoff, lake.schema_name), lake.trino_url)
        context.log.info(f"{table}: deleted rows received before {cutoff.isoformat()}")
    if blocked:
        raise RawRetentionBlocked(" | ".join(blocked))


@job
def expire():
    expire_tables()
