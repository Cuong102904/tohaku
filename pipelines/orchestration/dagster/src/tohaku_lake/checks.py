"""Asset checks on the two clean tables (spec section 6, plus ``raw_unloaded``): one check
definition per rule, each evaluated for both ``bronze/cdc_payment_intent`` and
``bronze/cdc_payment_attempt``.

A table that does not exist yet passes with a note: there is nothing wrong in it.
"""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetKey,
    multi_asset_check,
)

from . import kafka_admin, trino
from .maintenance import SOURCE_TABLES, clean_table, qualified, raw_table, unloaded_raw_sql
from .resources import LakeResource

RAW_TO_BRONZE_MAX_LAG = timedelta(minutes=20)
# _raw rows younger than this may legitimately wait for the next 10-minute dbt tick.
RAW_UNLOADED_GRACE = timedelta(hours=1)
SINK_LAG_THRESHOLD = 1000  # messages


def _key_columns(source: str) -> tuple[str, ...]:
    if source not in SOURCE_TABLES:
        raise ValueError(f"unknown source table {source!r}")
    return SOURCE_TABLES[source]


# -- SQL ------------------------------------------------------------------------------------------


def no_duplicate_key_sql(source: str, schema: str = "bronze") -> str:
    columns = ", ".join((*_key_columns(source), "source_lsn"))
    return (
        f"SELECT count(*), count(distinct ({columns})) "
        f"FROM {qualified(clean_table(source), schema)}"
    )


def delete_has_payload_sql(source: str, schema: str = "bronze") -> str:
    missing = " OR ".join(f"{column} IS NULL" for column in _key_columns(source))
    return (
        f"SELECT count(*) FROM {qualified(clean_table(source), schema)} "
        f"WHERE is_deleted AND ({missing})"
    )


def raw_to_bronze_lag_sql(source: str, schema: str = "bronze") -> str:
    return (
        f"SELECT (SELECT max(received_at) FROM {qualified(raw_table(source), schema)}), "
        f"(SELECT max(received_at) FROM {qualified(clean_table(source), schema)})"
    )


def raw_unloaded_sql(
    source: str, now: datetime, schema: str = "bronze", clean_exists: bool = True
) -> str:
    """``count(*), min(received_at)`` of the ``_raw`` rows received more than an hour before
    ``now`` whose (pk, source_lsn) is not in ``cdc_<table>`` (anti-join, every received day)."""
    _key_columns(source)
    return unloaded_raw_sql(raw_table(source), now - RAW_UNLOADED_GRACE, schema, clean_exists)


def raw_offsets_sql(source: str, schema: str = "bronze") -> str:
    """Newest Kafka offset the sink wrote to ``_raw``, per partition."""
    _key_columns(source)
    return (
        f'SELECT "_kafka".partition, max("_kafka".offset) '
        f"FROM {qualified(raw_table(source), schema)} GROUP BY 1"
    )


def clean_offset_sql(source: str, schema: str = "bronze") -> str:
    """Newest Kafka offset loaded into ``cdc_<table>`` (kept forever, unlike ``_raw``)."""
    _key_columns(source)
    return f"SELECT max(kafka_offset) FROM {qualified(clean_table(source), schema)}"


def newest_consumed(
    raw_offsets: dict[int, int], clean_offset: int | None, partitions: list[int]
) -> dict[int, int]:
    """Newest offset the sink is known to have written, per partition: max over ``_raw`` (3 days)
    and ``cdc_`` (forever), so an idle table whose ``_raw`` was emptied by retention still has
    one. ``cdc_`` has no partition column, so its offset only counts for a single-partition
    topic (the fixed topology, infra/services/kafka/init-topics.sh)."""
    consumed = dict(raw_offsets)
    if clean_offset is not None and len(partitions) == 1:
        partition = partitions[0]
        consumed[partition] = max(consumed.get(partition, -1), clean_offset)
    return consumed


def sink_lag_violations(
    lag: dict[tuple[str, int], int],
    ends: dict[tuple[str, int], int],
    consumed: dict[int, int],
    threshold: int = SINK_LAG_THRESHOLD,
    *,
    topic: str | None = None,
    topic_exists: bool = True,
    raw_exists: bool = False,
) -> list[str]:
    """The rules of ``sink_lag``.

    0. The topic is gone while its ``_raw`` table exists: the sink has nothing to read, which
       must not look like "no lag".
    1. The group's committed lag is above ``threshold``.
    2. Only while the group still lags: the newest offset written (``consumed``, see
       ``newest_consumed``) is more than ``threshold`` behind the end. Compares offsets, not
       counts: transaction markers leave gaps in offsets. Skipped at lag 0, where the group has
       committed everything (an idle table after ``_raw`` retention).
    """
    if not topic_exists:
        return [f"{topic}: topic does not exist but its _raw table does"] if raw_exists else []
    violations = []
    for (name_topic, partition), end in sorted(ends.items()):
        name = f"{name_topic}[{partition}]"
        group_lag = lag.get((name_topic, partition), 0)
        if group_lag > threshold:
            violations.append(f"{name}: consumer lag {group_lag} > {threshold}")
        if group_lag == 0 or end == 0:
            continue  # all committed, or an empty partition
        newest = consumed.get(partition, -1)
        if newest < end - 1 - threshold:
            violations.append(
                f"{name}: newest offset written {newest} < end {end} - 1 - {threshold}"
            )
    return violations


# -- checks ---------------------------------------------------------------------------------------


def _asset(source: str) -> AssetKey:
    return AssetKey(["bronze", clean_table(source)])


def _specs(name: str, description: str) -> list[AssetCheckSpec]:
    return [
        AssetCheckSpec(name, asset=_asset(source), description=description)
        for source in SOURCE_TABLES
    ]


def _existing(lake: LakeResource) -> set[str]:
    rows = trino.query(
        "SELECT table_name FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{lake.schema_name}'",
        lake.trino_url,
    )
    return {row[0] for row in rows}


def _missing(source: str, name: str, table: str) -> AssetCheckResult:
    return AssetCheckResult(
        asset_key=_asset(source),
        check_name=name,
        passed=True,
        metadata={"note": f"{table} does not exist yet"},
    )


@multi_asset_check(
    specs=_specs("no_duplicate_key", "count(*) = count(distinct (pk, source_lsn))"),
)
def no_duplicate_key(
    context: AssetCheckExecutionContext, lake: LakeResource
) -> Iterator[AssetCheckResult]:
    existing = _existing(lake)
    for source in SOURCE_TABLES:
        if clean_table(source) not in existing:
            yield _missing(source, "no_duplicate_key", clean_table(source))
            continue
        total, distinct = trino.query(
            no_duplicate_key_sql(source, lake.schema_name), lake.trino_url
        )[0]
        yield AssetCheckResult(
            asset_key=_asset(source),
            check_name="no_duplicate_key",
            passed=total == distinct,
            metadata={"rows": total, "distinct_keys": distinct, "duplicates": total - distinct},
        )


@multi_asset_check(
    specs=_specs("delete_has_payload", "no is_deleted row has a null key column"),
)
def delete_has_payload(
    context: AssetCheckExecutionContext, lake: LakeResource
) -> Iterator[AssetCheckResult]:
    existing = _existing(lake)
    for source in SOURCE_TABLES:
        if clean_table(source) not in existing:
            yield _missing(source, "delete_has_payload", clean_table(source))
            continue
        empty = trino.query(delete_has_payload_sql(source, lake.schema_name), lake.trino_url)[0][0]
        yield AssetCheckResult(
            asset_key=_asset(source),
            check_name="delete_has_payload",
            passed=empty == 0,
            metadata={"deletes_without_key": empty},
        )


@multi_asset_check(
    specs=_specs("raw_to_bronze_lag", "max(received_at) of _raw minus that of cdc_ < 20 min"),
)
def raw_to_bronze_lag(
    context: AssetCheckExecutionContext, lake: LakeResource
) -> Iterator[AssetCheckResult]:
    existing = _existing(lake)
    for source in SOURCE_TABLES:
        if raw_table(source) not in existing:
            yield _missing(source, "raw_to_bronze_lag", raw_table(source))
            continue
        if clean_table(source) not in existing:
            sql = f"SELECT max(received_at), NULL FROM {qualified(raw_table(source), lake.schema_name)}"
        else:
            sql = raw_to_bronze_lag_sql(source, lake.schema_name)
        raw_max, clean_max = trino.query(sql, lake.trino_url)[0]
        if raw_max is None:
            lag = timedelta(0)
        elif clean_max is None:
            lag = None  # rows in _raw, none loaded
        else:
            lag = max(timedelta(0), raw_max - clean_max)
        passed = lag is not None and lag < RAW_TO_BRONZE_MAX_LAG
        yield AssetCheckResult(
            asset_key=_asset(source),
            check_name="raw_to_bronze_lag",
            passed=passed,
            metadata={
                "lag_seconds": None if lag is None else lag.total_seconds(),
                "raw_max_received_at": str(raw_max),
                "clean_max_received_at": str(clean_max),
            },
        )


@multi_asset_check(
    specs=_specs(
        "raw_unloaded",
        "no _raw row received more than 1 hour ago is missing from cdc_ (pk, source_lsn)",
    ),
)
def raw_unloaded(
    context: AssetCheckExecutionContext, lake: LakeResource
) -> Iterator[AssetCheckResult]:
    """The schedule only loads the last 3 received days: a row older than that (sink stopped,
    Kafka replay, a failed day) stays in _raw unloaded until someone backfills its day. This
    check is the signal for it."""
    existing = _existing(lake)
    now = datetime.now(UTC)
    for source in SOURCE_TABLES:
        if raw_table(source) not in existing:
            yield _missing(source, "raw_unloaded", raw_table(source))
            continue
        sql = raw_unloaded_sql(
            source, now, lake.schema_name, clean_exists=clean_table(source) in existing
        )
        count, oldest = trino.query(sql, lake.trino_url)[0]
        count = int(count)
        oldest_text = "none" if oldest is None else oldest.astimezone(UTC).isoformat()
        yield AssetCheckResult(
            asset_key=_asset(source),
            check_name="raw_unloaded",
            passed=count == 0,
            description=(
                None
                if count == 0
                else f"{count} _raw row(s) not in {clean_table(source)}, oldest received_at "
                f"{oldest_text}: backfill the bronze_dbt partitions of those days"
            ),
            metadata={"unloaded_rows": count, "oldest_received_at": oldest_text},
        )


@multi_asset_check(
    specs=_specs(
        "sink_lag",
        "topic present; sink consumer lag, and newest offset written while lagging, within 1000 "
        "messages of the end",
    ),
)
def sink_lag(context: AssetCheckExecutionContext, lake: LakeResource) -> Iterator[AssetCheckResult]:
    existing = _existing(lake)
    for source in SOURCE_TABLES:
        topic = lake.topic(source)
        raw_exists = raw_table(source) in existing
        topic_exists = topic in kafka_admin.existing_topics([topic], lake.kafka_bootstrap)
        lag = kafka_admin.consumer_lag(lake.sink_group, [topic], lake.kafka_bootstrap)
        ends = kafka_admin.end_offsets([topic], lake.kafka_bootstrap)
        raw_offsets: dict[int, int] = {}
        if raw_exists:
            rows = trino.query(raw_offsets_sql(source, lake.schema_name), lake.trino_url)
            raw_offsets = {int(partition): int(offset) for partition, offset in rows}
        clean_offset = None
        if clean_table(source) in existing:
            value = trino.query(clean_offset_sql(source, lake.schema_name), lake.trino_url)[0][0]
            clean_offset = None if value is None else int(value)
        consumed = newest_consumed(raw_offsets, clean_offset, [p for _, p in ends])
        violations = sink_lag_violations(
            lag, ends, consumed, topic=topic, topic_exists=topic_exists, raw_exists=raw_exists
        )
        yield AssetCheckResult(
            asset_key=_asset(source),
            check_name="sink_lag",
            passed=not violations,
            severity=AssetCheckSeverity.ERROR,
            metadata={
                "group": lake.sink_group,
                "topic": topic,
                "topic_exists": topic_exists,
                "consumer_lag": sum(lag.values()),
                "end_offsets": str({p: e for (_, p), e in ends.items()}),
                "raw_max_offsets": str(raw_offsets),
                "clean_max_offset": "none" if clean_offset is None else clean_offset,
                "violations": "; ".join(violations) or "none",
            },
        )


ALL_CHECKS = [no_duplicate_key, delete_has_payload, raw_to_bronze_lag, raw_unloaded, sink_lag]
