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

import re
from datetime import UTC, date, datetime, time

from dagster import Config, OpExecutionContext, job, op

from . import trino
from .resources import LakeResource

# Source table -> composite business key (both columns matter: snapshot rows share one lsn).
SOURCE_TABLES: dict[str, tuple[str, ...]] = {
    "payment_intent": ("payment_id", "merchant_id"),
    "payment_attempt": ("attempt_id", "merchant_id"),
}
LAYERS = ("raw", "events", "core")
SNAPSHOT_RETENTION = "7d"

_IDENTIFIER = re.compile(r"[a-z][a-z0-9_]*")
_PREFIX = re.compile(r"([a-z][a-z0-9_]*)?")
_DURATION = re.compile(r"\d+(\.\d+)?(ms|s|m|h|d)")


# -- naming ---------------------------------------------------------------------------------------


def _identifier(value: str) -> str:
    if not _IDENTIFIER.fullmatch(value or ""):
        raise ValueError(f"not a plain lower-case identifier: {value!r}")
    return value


def qualified(layer: str, table: str, prefix: str = "") -> str:
    """``iceberg.<prefix><layer>."<table>"``; every part is validated."""
    if layer not in LAYERS:
        raise ValueError(f"unknown layer {layer!r}")
    if not _PREFIX.fullmatch(prefix):
        raise ValueError(f"not a valid namespace prefix: {prefix!r}")
    return f'iceberg.{prefix}{layer}."{_identifier(table)}"'


def _utc_literal(moment: datetime) -> str:
    return f"TIMESTAMP '{moment.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S')} UTC'"


def _midnight(day: date) -> datetime:
    return datetime.combine(day, time(), tzinfo=UTC)


# -- SQL builders ---------------------------------------------------------------------------------


def optimize_sql(layer: str, table: str, before_day: date, prefix: str = "") -> str:
    """Compact the partitions strictly before ``before_day``: ``kafka_ts`` (day partition of the
    sink, with zone) for ``raw``, ``source_ts`` (timestamp without zone, UTC) for ``events``."""
    target = qualified(layer, table, prefix)
    if layer == "raw":
        return (
            f"ALTER TABLE {target} EXECUTE optimize "
            f"WHERE kafka_ts < {_utc_literal(_midnight(before_day))}"
        )
    if layer == "events":
        return (
            f"ALTER TABLE {target} EXECUTE optimize "
            f"WHERE source_ts < TIMESTAMP '{before_day.isoformat()} 00:00:00'"
        )
    raise ValueError(f"no optimize for layer {layer!r}")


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


# -- job ------------------------------------------------------------------------------------------


def _existing_tables(lake: LakeResource, layer: str) -> set[str]:
    rows = trino.query(
        "SELECT table_name FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{_identifier(lake.namespace(layer))}'",
        lake.trino_url,
    )
    return {row[0] for row in rows}


def _today() -> date:
    return datetime.now(UTC).date()


class MaintenanceConfig(Config):
    # ISO day; partitions strictly before it are compacted. Default: today (UTC).
    before_day: str | None = None
    snapshot_retention: str = SNAPSHOT_RETENTION


@op
def maintenance_tables(context: OpExecutionContext, config: MaintenanceConfig, lake: LakeResource):
    """Compact the past-day partitions of ``raw`` and ``events`` (today's partition belongs to
    the sink and to the running load), then expire their snapshots and orphan files."""
    day = date.fromisoformat(config.before_day) if config.before_day else _today()
    for layer in ("raw", "events"):
        existing = _existing_tables(lake, layer)
        for table in SOURCE_TABLES:
            if table not in existing:
                context.log.info(f"{layer}.{table}: not created yet, skipped")
                continue
            sql = optimize_sql(layer, table, day, lake.schema_prefix)
            context.log.info(f"{sql} -> {trino.query(sql, lake.trino_url)}")
            results = trino.execute_all(
                expire_sql(layer, table, config.snapshot_retention, lake.schema_prefix),
                lake.trino_url,
            )
            context.log.info(
                f"{layer}.{table}: expired snapshots ({config.snapshot_retention}), "
                f"orphans {results[-1]}"
            )


@job
def maintenance():
    maintenance_tables()
