"""Asset checks on the two clean tables (spec section 6): one check definition per rule, each
evaluated for both ``bronze/cdc_payment_intent`` and ``bronze/cdc_payment_attempt``.

A table that does not exist yet passes with a note: there is nothing wrong in it.
"""

from collections.abc import Iterator
from datetime import timedelta

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetKey,
    multi_asset_check,
)

from . import kafka_admin, trino
from .maintenance import SOURCE_TABLES, clean_table, qualified, raw_table
from .resources import LakeResource

RAW_TO_BRONZE_MAX_LAG = timedelta(minutes=20)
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


def raw_offsets_sql(source: str, schema: str = "bronze") -> str:
    """Newest Kafka offset the sink wrote to ``_raw``, per partition."""
    _key_columns(source)
    return (
        f'SELECT "_kafka".partition, max("_kafka".offset) '
        f"FROM {qualified(raw_table(source), schema)} GROUP BY 1"
    )


def sink_lag_violations(
    lag: dict[tuple[str, int], int],
    ends: dict[tuple[str, int], int],
    raw_offsets: dict[int, int],
    threshold: int = SINK_LAG_THRESHOLD,
) -> list[str]:
    """Both rules of ``sink_lag``: the group's lag, and how far ``_raw`` is behind the end.

    The second rule compares offsets, not counts: transaction markers leave gaps in offsets.
    """
    violations = []
    for (topic, partition), end in sorted(ends.items()):
        name = f"{topic}[{partition}]"
        group_lag = lag.get((topic, partition), 0)
        if group_lag > threshold:
            violations.append(f"{name}: consumer lag {group_lag} > {threshold}")
        if end == 0:
            continue  # empty partition
        newest = raw_offsets.get(partition, -1)
        if newest < end - 1 - threshold:
            violations.append(
                f"{name}: newest offset in _raw {newest} < end {end} - 1 - {threshold}"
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
    specs=_specs("sink_lag", "sink consumer lag and _raw offsets within 1000 messages of the end"),
)
def sink_lag(context: AssetCheckExecutionContext, lake: LakeResource) -> Iterator[AssetCheckResult]:
    existing = _existing(lake)
    for source in SOURCE_TABLES:
        topic = lake.topic(source)
        lag = kafka_admin.consumer_lag(lake.sink_group, [topic], lake.kafka_bootstrap)
        ends = kafka_admin.end_offsets([topic], lake.kafka_bootstrap)
        raw_offsets: dict[int, int] = {}
        if raw_table(source) in existing:
            rows = trino.query(raw_offsets_sql(source, lake.schema_name), lake.trino_url)
            raw_offsets = {int(partition): int(offset) for partition, offset in rows}
        violations = sink_lag_violations(lag, ends, raw_offsets)
        yield AssetCheckResult(
            asset_key=_asset(source),
            check_name="sink_lag",
            passed=not violations,
            severity=AssetCheckSeverity.ERROR,
            metadata={
                "group": lake.sink_group,
                "topic": topic,
                "consumer_lag": sum(lag.values()),
                "end_offsets": str({p: e for (_, p), e in ends.items()}),
                "raw_max_offsets": str(raw_offsets),
                "violations": "; ".join(violations) or "none",
            },
        )


ALL_CHECKS = [no_duplicate_key, delete_has_payload, raw_to_bronze_lag, sink_lag]
