"""Rebuild the final state of each table topic from Kafka and compare it row by row with PostgreSQL."""

import calendar
import hashlib
import json
import time
import uuid
from collections import Counter
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, TopicPartition

from .avro import AvroDecoder
from .events import consumer_config, decode_event
from .policy import ColumnPolicy, converter_columns, effective_keys, normalize_pg_type
from .settings import CdcError, Event, Settings

SAMPLE_LIMIT = 20
_TIMESTAMP = "timestamp without time zone"


def normalize_pg_value(pg_type: str, value):
    """PostgreSQL value as Debezium emits it (time.precision.mode=adaptive, naive timestamps as UTC)."""
    if (
        value is not None
        and normalize_pg_type(pg_type) == _TIMESTAMP
        and isinstance(value, datetime)
    ):
        return calendar.timegm(value.timetuple()) * 1_000_000 + value.microsecond
    return value


def _json_default(value):
    # Avro and PostgreSQL both return Decimal for NUMERIC, with possibly different scales.
    if isinstance(value, Decimal):
        return format(value.normalize(), "f")
    raise TypeError("Unsupported value type in row digest")


def row_digest(values: list) -> bytes:
    return hashlib.blake2b(
        json.dumps(values, separators=(",", ":"), default=_json_default).encode(), digest_size=16
    ).digest()


def included_columns(policy: ColumnPolicy, table: str) -> tuple[str, ...]:
    return tuple(c.name for c in policy.tables[table] if c.include)


class TopicState:
    """Final row digests of one table topic, plus duplicate and ordering counters."""

    def __init__(self, policy: ColumnPolicy, table: str) -> None:
        self.columns = included_columns(policy, table)
        self.key_columns = effective_keys(policy, table)
        self.rows: dict[tuple, bytes] = {}
        self.ops: Counter = Counter()
        self.duplicate_ops: Counter = Counter()
        self.duplicates = 0
        self.order_violations = 0
        self._lsns: dict[tuple, list[int]] = {}  # change LSNs already applied per key

    def apply(self, event: Event) -> None:
        if event.tombstone:
            return
        key = tuple(event.key[c] for c in self.key_columns)
        self.ops[event.op] += 1
        if event.op != "r":
            lsn = int(event.source["lsn"])
            seen = self._lsns.setdefault(key, [])
            if lsn in seen:
                self.duplicates += 1
                self.duplicate_ops[event.op] += 1
                return
            if seen and lsn < max(seen):
                self.order_violations += 1
            seen.append(lsn)
        if event.op == "d":
            self.rows.pop(key, None)
        else:
            self.rows[key] = row_digest([event.after[c] for c in self.columns])


def _sample_sort_key(row_key) -> tuple:
    # Blocklist keys contain nullable profile_id; avoid comparing str against None during sorting.
    parts = row_key if isinstance(row_key, tuple) else (row_key,)
    return tuple((0, "") if v is None else (1, str(v)) for v in parts)


def compare(kafka: dict, pg: dict) -> dict:
    missing = [k for k in pg if k not in kafka]
    extra = [k for k in kafka if k not in pg]
    mismatched = [k for k in pg if k in kafka and kafka[k] != pg[k]]
    return {
        "missing": len(missing),
        "extra": len(extra),
        "mismatched": len(mismatched),
        "samples": {
            name: [repr(k) for k in sorted(keys, key=_sample_sort_key)[:SAMPLE_LIMIT]]
            for name, keys in (("missing", missing), ("extra", extra), ("mismatched", mismatched))
        },
    }


def evaluate(result: dict, expect: dict) -> list[str]:
    """FAIL reasons; duplicates and LSN regressions are findings, not failures (spec §7.2)."""
    reasons = []
    reads, changes = expect.get("reads"), expect.get("changes")
    for table, r in result["tables"].items():
        for kind in ("missing", "extra", "mismatched"):
            if r[kind]:
                reasons.append(f"{table}: {r[kind]} {kind} rows")
        ops, dups = r.get("ops", {}), r.get("duplicate_ops", {})
        if reads is not None and table in reads and ops.get("r", 0) != reads[table]:
            reasons.append(f"{table}: {ops.get('r', 0)} snapshot reads, expected {reads[table]}")
        if changes is not None and table in changes:
            for op, n in changes[table].items():
                got = ops.get(op, 0) - dups.get(op, 0)
                if got != n:
                    reasons.append(f"{table}: {got} '{op}' events without duplicates, expected {n}")
    return reasons


def _read_topic(
    settings: Settings, topic: str, state: TopicState, timeout_s: float, decoder
) -> None:
    consumer = Consumer(
        consumer_config(settings.kafka_bootstrap, f"tohaku-reconcile-{uuid.uuid4().hex}")
    )
    try:
        partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
        if not partitions:
            raise CdcError("DEPENDENCY", "Topic not found")
        # High watermarks taken once: events written after this point belong to the next reconcile.
        bounds = {
            p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            for p in partitions
        }
        ends = {p: high for p, (low, high) in bounds.items() if high > low}
        assigned = [TopicPartition(topic, p, 0) for p in ends]
        if not assigned:
            return
        consumer.assign(assigned)
        deadline = time.monotonic() + timeout_s
        while any(tp.offset < ends[tp.partition] for tp in consumer.position(assigned)):
            if time.monotonic() > deadline:
                raise CdcError("TIMEOUT", "Kafka topic not read to its end in time")
            for message in consumer.consume(10000, 1.0):
                if message.error():
                    raise CdcError("DEPENDENCY", "Kafka message error")
                state.apply(
                    decode_event(
                        message.topic(),
                        message.partition(),
                        message.offset(),
                        message.key(),
                        message.value(),
                        0,
                        decoder,
                    )
                )
    except KafkaException:
        raise CdcError("DEPENDENCY", "Kafka read failed") from None
    finally:
        consumer.close()


# Independent of the Java converter: what PostgreSQL says the scalar must be.
_CONVERTER_SQL = {
    "card_issuing_country": (
        "CASE WHEN \"{c}\"->'card'->>'card_issuing_country_code' ~ '^[A-Z]{{2}}$' "
        "THEN \"{c}\"->'card'->>'card_issuing_country_code' END AS \"{c}\""
    ),
}


def _select_expr(column: str, converted: dict[str, str]) -> str:
    if column in converted:
        return _CONVERTER_SQL[converted[column]].format(c=column)
    return f'"{column}"'


def _read_table(conn, policy: ColumnPolicy, table: str) -> dict:
    columns = included_columns(policy, table)
    types = {c.name: c.pg_type for c in policy.tables[table]}
    keys = effective_keys(policy, table)
    converted = converter_columns(policy).get(table, {})
    schema, name = table.split(".")
    select = ", ".join(_select_expr(c, converted) for c in columns)
    rows = {}
    with conn.cursor(name=f"reconcile_{name}") as cur:
        cur.itersize = 10000
        cur.execute(f'SELECT {select} FROM "{schema}"."{name}"')
        for row in cur:
            rows[tuple(row[k] for k in keys)] = row_digest(
                [normalize_pg_value(types[c], row[c]) for c in columns]
            )
    return rows


def run_reconcile(
    settings: Settings, policy: ColumnPolicy, expect: dict, output: Path, timeout_s: float = 1800
) -> dict:
    from .source import connect_source

    tables = [t for t in policy.tables if t != "cdc.heartbeat"]
    result: dict = {"tables": {}, "findings": []}
    decoder = AvroDecoder(settings.registry_url)  # one schema cache for every topic
    for table in tables:
        state = TopicState(policy, table)
        _read_topic(settings, f"{settings.topic_prefix}.{table}", state, timeout_s, decoder)
        with connect_source(settings) as conn:
            pg = _read_table(conn, policy, table)
        result["tables"][table] = {
            **compare(state.rows, pg),
            "ops": dict(state.ops),
            "duplicate_ops": dict(state.duplicate_ops),
            "duplicates": state.duplicates,
            "order_violations": state.order_violations,
            "kafka_rows": len(state.rows),
            "pg_rows": len(pg),
        }
        if state.duplicates:
            result["findings"].append(f"{table}: {state.duplicates} duplicate (key, LSN) events")
        if state.order_violations:
            result["findings"].append(f"{table}: {state.order_violations} LSN regressions per key")
    result["expect"] = expect
    result["fail_reasons"] = evaluate(result, expect)
    result["passed"] = not result["fail_reasons"]
    output.mkdir(parents=True, exist_ok=True)
    (output / "reconcile.json").write_text(json.dumps(result, indent=2, sort_keys=True))
    return result
