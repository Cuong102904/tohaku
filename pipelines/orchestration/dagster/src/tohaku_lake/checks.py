"""Asset checks on ``raw``, ``events`` and ``core`` (spec section 6): one check definition per
rule, each evaluated for both source tables.

A table that does not exist yet passes with a note: there is nothing wrong in it.
"""

from collections.abc import Iterable, Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetKey,
    asset_check,
    multi_asset_check,
)

from . import kafka_admin, schema_contract, trino
from .landing.contracts import CONTRACTS, Cadence, SourceContract
from .landing.store import require_aware_utc
from .recon_verify import recon_incremental_matches_full_refresh
from .resources import LakeResource
from .sources import DEFAULT_DBT_PROJECT_DIR, NULLABLE_KEY_COLUMNS, SOURCE_TABLES, qualified

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")

RAW_TO_EVENTS_MAX_LAG = timedelta(minutes=20)
SINK_LAG_THRESHOLD = 1000  # messages
# Share of events rows that core.stg_ collapses; a replay is normal, a steady stream is not.
DUPLICATE_RATE_WARN = 0.01


def _key_columns(source: str) -> tuple[str, ...]:
    if source not in SOURCE_TABLES:
        raise ValueError(f"unknown source table {source!r}")
    return SOURCE_TABLES[source]


# -- SQL ------------------------------------------------------------------------------------------


def delete_has_payload_sql(source: str, prefix: str = "") -> str:
    nullable = NULLABLE_KEY_COLUMNS.get(source, frozenset())
    required = [column for column in _key_columns(source) if column not in nullable]
    missing = " OR ".join(f"{column} IS NULL" for column in required)
    return (
        f"SELECT count(*) FROM {qualified('events', source, prefix)} "
        f"WHERE is_deleted AND ({missing})"
    )


def raw_to_events_lag_sql(source: str, prefix: str = "") -> str:
    """(newest raw data commit, newest raw commit already loaded into events); compaction's
    "replace" snapshots add no rows, never move the watermark, and are left out."""
    return (
        f"SELECT (SELECT max(committed_at) FROM {_snapshots(source, prefix)} "
        "WHERE operation <> 'replace'), "
        f"(SELECT max(raw_committed_at) FROM {qualified('events', source, prefix)})"
    )


def _snapshots(source: str, prefix: str) -> str:
    """The ``$snapshots`` metadata table of ``raw.<table>``."""
    _key_columns(source)
    table = qualified("raw", source, prefix)
    return table[:-1] + '$snapshots"'


def events_watermark_valid_sql(source: str, prefix: str = "") -> str:
    """(watermark snapshot id of events, how many snapshots of raw still have that id). A count
    of 0 means the next dbt run fails: the watermark snapshot was expired. No row: events is
    empty, nothing to protect."""
    return (
        "SELECT w.raw_snapshot_id, "
        f"(SELECT count(*) FROM {_snapshots(source, prefix)} s "
        "WHERE s.snapshot_id = w.raw_snapshot_id) "
        f"FROM (SELECT raw_snapshot_id FROM {qualified('events', source, prefix)} "
        "ORDER BY raw_committed_at DESC LIMIT 1) w"
    )


def raw_has_no_delete_files_sql(source: str, prefix: str = "") -> str:
    """Number of non-data files (position or equality deletes) in raw: ``table_changes`` cannot
    read a range with delete files, and raw must never be deleted from."""
    _key_columns(source)
    table = qualified("raw", source, prefix)
    return f'SELECT count(*) FROM {table[:-1]}$files" WHERE content <> 0'


def duplicate_rate_sql(source: str, prefix: str = "") -> str:
    """(rows of events, rows of core.stg_<table>): the difference is the technical duplicates."""
    _key_columns(source)
    return (
        f"SELECT (SELECT count(*) FROM {qualified('events', source, prefix)}), "
        f"(SELECT count(*) FROM {qualified('core', 'stg_' + source, prefix)})"
    )


def raw_offsets_sql(source: str, prefix: str = "") -> str:
    """Newest Kafka offset the sink wrote to ``raw``, per partition."""
    _key_columns(source)
    return (
        f'SELECT "_kafka".partition, max("_kafka".offset) '
        f"FROM {qualified('raw', source, prefix)} GROUP BY 1"
    )


def events_offset_sql(source: str, prefix: str = "") -> str:
    """Newest Kafka offset loaded into ``events``."""
    _key_columns(source)
    return f"SELECT max(kafka_offset) FROM {qualified('events', source, prefix)}"


def newest_consumed(
    raw_offsets: dict[int, int], events_offset: int | None, partitions: list[int]
) -> dict[int, int]:
    """Newest offset the sink is known to have written, per partition: max over ``raw`` and
    ``events``. ``events`` has no partition column, so its offset only counts for a
    single-partition topic (the fixed topology, infra/services/kafka/init-topics.sh)."""
    consumed = dict(raw_offsets)
    if events_offset is not None and len(partitions) == 1:
        partition = partitions[0]
        consumed[partition] = max(consumed.get(partition, -1), events_offset)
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

    0. The topic is gone while its ``raw`` table exists: the sink has nothing to read, which
       must not look like "no lag".
    1. The group's committed lag is above ``threshold``.
    2. Only while the group still lags: the newest offset written (``consumed``, see
       ``newest_consumed``) is more than ``threshold`` behind the end. Compares offsets, not
       counts: transaction markers leave gaps in offsets. Skipped at lag 0, where the group has
       committed everything (an idle topic).
    """
    if not topic_exists:
        return [f"{topic}: topic does not exist but its raw table does"] if raw_exists else []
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


def _asset(layer: str, source: str) -> AssetKey:
    return AssetKey([layer, "stg_" + source if layer == "core" else source])


def _specs(name: str, description: str, layer: str = "events") -> list[AssetCheckSpec]:
    return [
        AssetCheckSpec(name, asset=_asset(layer, source), description=description)
        for source in SOURCE_TABLES
    ]


def _existing(lake: LakeResource, layer: str) -> set[str]:
    rows = trino.query(
        "SELECT table_name FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{lake.namespace(layer)}'",
        lake.trino_url,
    )
    return {row[0] for row in rows}


def _missing(layer: str, source: str, name: str, table: str) -> AssetCheckResult:
    return AssetCheckResult(
        asset_key=_asset(layer, source),
        check_name=name,
        passed=True,
        metadata={"note": f"{table} does not exist yet"},
    )


@multi_asset_check(
    specs=_specs("delete_has_payload", "no is_deleted row of events has a null key column"),
)
def delete_has_payload(
    context: AssetCheckExecutionContext, lake: LakeResource
) -> Iterator[AssetCheckResult]:
    existing = _existing(lake, "events")
    for source in SOURCE_TABLES:
        if source not in existing:
            yield _missing("events", source, "delete_has_payload", source)
            continue
        empty = trino.query(delete_has_payload_sql(source, lake.schema_prefix), lake.trino_url)[0][
            0
        ]
        yield AssetCheckResult(
            asset_key=_asset("events", source),
            check_name="delete_has_payload",
            passed=empty == 0,
            metadata={"deletes_without_key": empty},
        )


@multi_asset_check(
    specs=_specs(
        "raw_to_events_lag",
        "newest raw commit minus the newest raw commit loaded into events < 20 min",
    ),
)
def raw_to_events_lag(
    context: AssetCheckExecutionContext, lake: LakeResource
) -> Iterator[AssetCheckResult]:
    raw_tables, events_tables = _existing(lake, "raw"), _existing(lake, "events")
    for source in SOURCE_TABLES:
        if source not in raw_tables:
            yield _missing("events", source, "raw_to_events_lag", f"raw.{source}")
            continue
        if source not in events_tables:
            sql = (
                f"SELECT max(committed_at), NULL FROM {_snapshots(source, lake.schema_prefix)} "
                "WHERE operation <> 'replace'"
            )
        else:
            sql = raw_to_events_lag_sql(source, lake.schema_prefix)
        raw_max, events_max = trino.query(sql, lake.trino_url)[0]
        if raw_max is None:
            lag = timedelta(0)
        elif events_max is None:
            lag = None  # commits in raw, none loaded
        else:
            lag = max(timedelta(0), raw_max - events_max)
        yield AssetCheckResult(
            asset_key=_asset("events", source),
            check_name="raw_to_events_lag",
            passed=lag is not None and lag < RAW_TO_EVENTS_MAX_LAG,
            metadata={
                "lag_seconds": None if lag is None else lag.total_seconds(),
                "raw_newest_commit": str(raw_max),
                "events_newest_commit": str(events_max),
            },
        )


@multi_asset_check(
    specs=_specs(
        "events_watermark_valid",
        "the raw snapshot events was loaded up to still exists (else dbt needs --full-refresh)",
    ),
)
def events_watermark_valid(
    context: AssetCheckExecutionContext, lake: LakeResource
) -> Iterator[AssetCheckResult]:
    raw_tables, events_tables = _existing(lake, "raw"), _existing(lake, "events")
    for source in SOURCE_TABLES:
        if source not in raw_tables or source not in events_tables:
            yield _missing("events", source, "events_watermark_valid", f"raw/events {source}")
            continue
        rows = trino.query(events_watermark_valid_sql(source, lake.schema_prefix), lake.trino_url)
        watermark, matching = rows[0] if rows else (None, 1)
        passed = int(matching) > 0
        yield AssetCheckResult(
            asset_key=_asset("events", source),
            check_name="events_watermark_valid",
            passed=passed,
            description=(
                None
                if passed
                else f"snapshot {watermark} is gone from raw.{source}: run `dbt run --full-refresh`"
            ),
            metadata={"watermark_snapshot_id": str(watermark), "matching_snapshots": matching},
        )


@multi_asset_check(
    specs=_specs(
        "raw_has_no_delete_files",
        "raw has no delete files: table_changes cannot read them and raw is never deleted from",
    ),
)
def raw_has_no_delete_files(
    context: AssetCheckExecutionContext, lake: LakeResource
) -> Iterator[AssetCheckResult]:
    raw_tables = _existing(lake, "raw")
    for source in SOURCE_TABLES:
        if source not in raw_tables:
            yield _missing("events", source, "raw_has_no_delete_files", f"raw.{source}")
            continue
        deletes = int(
            trino.query(raw_has_no_delete_files_sql(source, lake.schema_prefix), lake.trino_url)[0][
                0
            ]
        )
        yield AssetCheckResult(
            asset_key=_asset("events", source),
            check_name="raw_has_no_delete_files",
            passed=deletes == 0,
            metadata={"delete_files": deletes},
        )


@multi_asset_check(
    specs=_specs(
        "duplicate_rate",
        "share of events rows collapsed by core.stg_ stays under 1% (warning only)",
    ),
)
def duplicate_rate(
    context: AssetCheckExecutionContext, lake: LakeResource
) -> Iterator[AssetCheckResult]:
    events_tables, core_tables = _existing(lake, "events"), _existing(lake, "core")
    for source in SOURCE_TABLES:
        if source not in events_tables or f"stg_{source}" not in core_tables:
            yield _missing("events", source, "duplicate_rate", f"events/core {source}")
            continue
        total, distinct = trino.query(
            duplicate_rate_sql(source, lake.schema_prefix), lake.trino_url
        )[0]
        total, distinct = int(total), int(distinct)
        rate = 0.0 if total == 0 else (total - distinct) / total
        yield AssetCheckResult(
            asset_key=_asset("events", source),
            check_name="duplicate_rate",
            passed=rate <= DUPLICATE_RATE_WARN,
            severity=AssetCheckSeverity.WARN,
            metadata={"events_rows": total, "stg_rows": distinct, "duplicate_rate": rate},
        )


@multi_asset_check(
    specs=_specs(
        "sink_lag",
        "topic present; sink consumer lag, and newest offset written while lagging, within 1000 "
        "messages of the end",
    ),
)
def sink_lag(context: AssetCheckExecutionContext, lake: LakeResource) -> Iterator[AssetCheckResult]:
    raw_tables, events_tables = _existing(lake, "raw"), _existing(lake, "events")
    for source in SOURCE_TABLES:
        topic = lake.topic(source)
        raw_exists = source in raw_tables
        topic_exists = topic in kafka_admin.existing_topics([topic], lake.kafka_bootstrap)
        lag = kafka_admin.consumer_lag(lake.sink_group, [topic], lake.kafka_bootstrap)
        ends = kafka_admin.end_offsets([topic], lake.kafka_bootstrap)
        raw_offsets: dict[int, int] = {}
        if raw_exists:
            rows = trino.query(raw_offsets_sql(source, lake.schema_prefix), lake.trino_url)
            raw_offsets = {int(partition): int(offset) for partition, offset in rows}
        events_offset = None
        if source in events_tables:
            value = trino.query(events_offset_sql(source, lake.schema_prefix), lake.trino_url)[0][0]
            events_offset = None if value is None else int(value)
        consumed = newest_consumed(raw_offsets, events_offset, [p for _, p in ends])
        violations = sink_lag_violations(
            lag, ends, consumed, topic=topic, topic_exists=topic_exists, raw_exists=raw_exists
        )
        yield AssetCheckResult(
            asset_key=_asset("events", source),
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
                "events_max_offset": "none" if events_offset is None else events_offset,
                "violations": "; ".join(violations) or "none",
            },
        )


def schema_check_severity(findings: list[schema_contract.Finding]) -> AssetCheckSeverity | None:
    """ERROR if any finding is an ERROR, WARN if there are only warnings, None when clean."""
    if any(finding.severity == "ERROR" for finding in findings):
        return AssetCheckSeverity.ERROR
    return AssetCheckSeverity.WARN if findings else None


@multi_asset_check(
    specs=_specs(
        "raw_schema_matches_type_map",
        "raw and events columns match the dbt type map and the newest registry schema: removed "
        "or retyped column is an error (dbt is blocked), a new unmapped column a warning",
    ),
)
def raw_schema_matches_type_map(
    context: AssetCheckExecutionContext, lake: LakeResource
) -> Iterator[AssetCheckResult]:
    findings = schema_contract.contract_findings(lake, DEFAULT_DBT_PROJECT_DIR)
    raw_tables = _existing(lake, "raw")
    for source in SOURCE_TABLES:
        if source not in raw_tables:
            yield _missing("events", source, "raw_schema_matches_type_map", f"raw.{source}")
            continue
        table_findings = findings[source]
        severity = schema_check_severity(table_findings)
        yield AssetCheckResult(
            asset_key=_asset("events", source),
            check_name="raw_schema_matches_type_map",
            passed=severity is None,
            severity=severity or AssetCheckSeverity.ERROR,
            metadata={
                "findings": "; ".join(
                    f"{f.severity} {f.column}: {f.message}" for f in table_findings
                )
                or "none",
            },
        )


def landing_rejected_24h_sql(prefix: str = "", cutoff: datetime | None = None) -> str:
    """Count rejected landing files ingested at or after ``cutoff`` (default: 24h ago)."""
    table = qualified("raw", "landing_file", prefix)
    if cutoff is None:
        predicate = "ingested_at >= current_timestamp - INTERVAL '24' HOUR"
    else:
        utc_cutoff = require_aware_utc(cutoff, "cutoff").strftime("%Y-%m-%d %H:%M:%S.%f")
        predicate = f"ingested_at >= TIMESTAMP '{utc_cutoff} UTC'"
    return f"SELECT count(*) FROM {table} WHERE status = 'rejected' AND {predicate}"


def newest_source_file_sql(contract: SourceContract, prefix: str = "") -> str:
    """``delivered_at`` of the newest loaded file of one landing source."""
    table = qualified("raw", "landing_file", prefix)
    return (
        f"SELECT max(delivered_at) FROM {table} "
        f"WHERE {contract.landing_predicate()} AND status = 'loaded'"
    )


def latest_calendar_snapshot_sql(prefix: str = "") -> str:
    """Rows of the business calendar snapshot with the newest ``delivered_at``."""
    table = qualified("raw", "ref_business_calendar", prefix)
    return (
        f"SELECT date, is_business_day FROM {table} "
        f"WHERE file_hash = (SELECT file_hash FROM {table} "
        "ORDER BY delivered_at DESC, ingested_at DESC LIMIT 1)"
    )


def _parse_calendar(calendar_rows: Iterable[Mapping[str, Any]]) -> dict[date, bool]:
    calendar: dict[date, bool] = {}
    for row in calendar_rows:
        raw_date = row["date"]
        day = (
            raw_date
            if isinstance(raw_date, date) and not isinstance(raw_date, datetime)
            else date.fromisoformat(str(raw_date))
        )
        raw_biz = row["is_business_day"]
        is_biz = raw_biz if isinstance(raw_biz, bool) else str(raw_biz).strip().lower() == "true"
        calendar[day] = is_biz
    return calendar


def file_age_days(
    now: datetime,
    newest_file: datetime,
    cadence: Cadence,
    calendar_rows: Iterable[Mapping[str, Any]] = (),
) -> int:
    """Days in VN timezone (UTC+7) strictly after ``newest_file`` up to ``now``: calendar days, or
    business days (missing calendar dates fall back to Monday to Friday)."""
    now_vn = require_aware_utc(now, "now").astimezone(VN_TZ).date()
    newest_vn = require_aware_utc(newest_file, "newest_file").astimezone(VN_TZ).date()
    if now_vn <= newest_vn:
        return 0
    if cadence == "calendar_day":
        return (now_vn - newest_vn).days
    calendar = _parse_calendar(calendar_rows)
    business_days = 0
    cursor = newest_vn + timedelta(days=1)
    while cursor <= now_vn:
        is_biz = calendar[cursor] if cursor in calendar else (cursor.weekday() < 5)
        if is_biz:
            business_days += 1
        cursor += timedelta(days=1)
    return business_days


def freshness_result(
    contract: SourceContract,
    newest: datetime | None,
    now: datetime,
    calendar_rows: Iterable[Mapping[str, Any]] = (),
) -> AssetCheckResult:
    """ERROR when the newest loaded file is older than the contract's SLA; ``now`` is a parameter
    so tests can fix the clock. A source that never delivered passes with a note (local stacks)."""
    if newest is None:
        return AssetCheckResult(
            passed=True, metadata={"note": f"no loaded {contract.source} file yet"}
        )
    age = file_age_days(now, newest, contract.cadence, calendar_rows)
    return AssetCheckResult(
        passed=age <= contract.sla_days,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "age_days": age,
            "sla_days": contract.sla_days,
            "cadence": contract.cadence,
            "newest_delivered_at": str(newest),
        },
    )


@asset_check(
    asset=AssetKey(["raw", "landing_file"]),
    description="no landing file was rejected in the last 24 hours (warning only)",
)
def landing_no_rejected_24h(
    context: AssetCheckExecutionContext, lake: LakeResource
) -> AssetCheckResult:
    if "landing_file" not in _existing(lake, "raw"):
        return AssetCheckResult(
            passed=True,
            severity=AssetCheckSeverity.WARN,
            metadata={"note": "raw.landing_file does not exist yet"},
        )
    cutoff = datetime.now(UTC) - timedelta(hours=24)
    rejected = int(
        trino.query(landing_rejected_24h_sql(lake.schema_prefix, cutoff), lake.trino_url)[0][0]
    )
    return AssetCheckResult(
        passed=rejected == 0,
        severity=AssetCheckSeverity.WARN,
        metadata={"rejected_last_24h": rejected},
    )


def _landing_fresh_check(contract: SourceContract):
    @asset_check(
        name=f"landing_fresh_{contract.source}",
        asset=AssetKey(["raw", "landing_file"]),
        description=(
            f"newest loaded {contract.source} file is at most {contract.sla_days} "
            f"{contract.cadence} days old"
        ),
    )
    def landing_fresh(context: AssetCheckExecutionContext, lake: LakeResource) -> AssetCheckResult:
        if "landing_file" not in _existing(lake, "raw"):
            return AssetCheckResult(
                passed=True, metadata={"note": "raw.landing_file does not exist yet"}
            )
        rows = trino.query(newest_source_file_sql(contract, lake.schema_prefix), lake.trino_url)
        newest = rows[0][0] if rows else None
        calendar: list[dict[str, Any]] = []
        if newest is not None and contract.cadence == "business_day":
            if "ref_business_calendar" in _existing(lake, "raw"):
                calendar = [
                    {"date": d, "is_business_day": b}
                    for d, b in trino.query(
                        latest_calendar_snapshot_sql(lake.schema_prefix), lake.trino_url
                    )
                ]
        return freshness_result(contract, newest, datetime.now(UTC), calendar)

    return landing_fresh


def bank_batch_missing_sql(prefix: str = "") -> str:
    """Batches past their due date with no statement line (core.recon_bank_batch)."""
    table = qualified("core", "recon_bank_batch", prefix)
    return f"SELECT count(*) FROM {table} WHERE status = 'missing_in_bank'"


@asset_check(
    asset=AssetKey(["core", "recon_bank_batch"]),
    name="bank_batch_missing",
    description="no payout batch is missing_in_bank (feeds tohaku_bank_batch_missing)",
)
def bank_batch_missing(context: AssetCheckExecutionContext, lake: LakeResource) -> AssetCheckResult:
    if "recon_bank_batch" not in _existing(lake, "core"):
        return AssetCheckResult(
            passed=True, metadata={"note": "core.recon_bank_batch does not exist yet"}
        )
    missing = int(trino.query(bank_batch_missing_sql(lake.schema_prefix), lake.trino_url)[0][0])
    return AssetCheckResult(
        passed=missing == 0,
        severity=AssetCheckSeverity.WARN,
        metadata={"missing_in_bank": missing},
    )


LANDING_FRESH_CHECKS = [_landing_fresh_check(c) for c in CONTRACTS]


ALL_CHECKS = [
    delete_has_payload,
    raw_to_events_lag,
    events_watermark_valid,
    raw_has_no_delete_files,
    duplicate_rate,
    sink_lag,
    raw_schema_matches_type_map,
    landing_no_rejected_24h,
    *LANDING_FRESH_CHECKS,
    bank_batch_missing,
    recon_incremental_matches_full_refresh,
]
