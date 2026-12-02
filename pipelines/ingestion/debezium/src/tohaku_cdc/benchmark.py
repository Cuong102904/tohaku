"""Reproducible snapshot/streaming benchmark on a guarded test namespace.

Workload SQL belongs to this module (no tests or simulator imports). Latency is the
Debezium source commit timestamp to consumer observation; business timestamps such as
created_at/modified_at are never used. Missing, duplicate and clock-error samples stay
visible instead of being clamped or dropped.
"""

import math
import os
import platform
import threading
import time
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

import httpx
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic
from prometheus_client.parser import text_string_to_metric_families
from psycopg import sql

from .avro import AvroDecoder
from .bootstrap import bootstrap_source
from .connect_api import ConnectClient
from .connector import output_topics, register, render_connector
from .events import consumer_config, decode_event
from .registry import make_client
from .settings import CdcError, Settings, assert_test_target
from .source import connect_source
from .status import wait_ready

TXN_SIZE = 10
_INSERT_INTENT = """INSERT INTO public.payment_intent
(payment_id, merchant_id, status, amount, created_at, modified_at, profile_id, organization_id, updated_by, active_attempt_id, attempt_count)
VALUES (%(id)s, %(merchant)s, 'requires_payment_method', 1000, now(), now(), %(run)s, %(run)s, 'cdc_bench', %(id)s, 1)"""
_INSERT_ATTEMPT = """INSERT INTO public.payment_attempt
(attempt_id, payment_id, merchant_id, status, amount, confirm, created_at, modified_at,
 profile_id, organization_id, amount_capturable, updated_by)
VALUES (%(id)s, %(id)s, %(merchant)s, 'started', 1000, false, now(), now(), %(run)s, %(run)s, 1000, 'cdc_bench')"""


@dataclass(frozen=True)
class BenchmarkConfig:
    mode: Literal["snapshot", "stream", "recovery"]
    rates: tuple[int, ...] = (10, 100, 500)
    warmup_s: int = 30
    duration_s: int = 120
    catchup_timeout_s: int = 300
    snapshot_pairs: int = 10_000
    stream_pairs: int = 1_000

    def __post_init__(self):
        if (
            not self.rates
            or any(rate <= 0 for rate in self.rates)
            or min(self.warmup_s, self.duration_s) < 0
        ):
            raise CdcError("CONFIG", "Benchmark rates and durations must be positive")


def _nearest_rank(ordered: list[float], q: float) -> float:
    return ordered[max(0, math.ceil(q * len(ordered)) - 1)]


def summarize(samples_ms: list[float], expected: int, received: int, duplicates: int) -> dict:
    """Nearest-rank p50/p95 over non-negative samples; negatives are clock errors."""
    valid = sorted(s for s in samples_ms if s >= 0)
    return {
        "expected": expected,
        "received": received,
        "missing": max(0, expected - received),
        "duplicates": duplicates,
        "clock_errors": len(samples_ms) - len(valid),
        "p50_ms": _nearest_rank(valid, 0.5) if valid else None,
        "p95_ms": _nearest_rank(valid, 0.95) if valid else None,
        "min_ms": valid[0] if valid else None,
        "max_ms": valid[-1] if valid else None,
        "complete": expected > 0 and received >= expected,
    }


def source_latency_ms(event) -> float | None:
    """Source commit (Debezium source.ts_us/ts_ms) to consumer observation."""
    source = event.source or {}
    # Subtract in integer nanoseconds; epoch floats lose sub-millisecond precision.
    if source.get("ts_us") is not None:
        return (event.observed_ns - int(source["ts_us"]) * 1_000) / 1e6
    if source.get("ts_ms") is not None:
        return (event.observed_ns - int(source["ts_ms"]) * 1_000_000) / 1e6
    return None


def match_changes(events, expected: set[tuple[str, int]]) -> tuple[list[float], int, int]:
    """Latency of the first arrival of each expected update; repeats counted as duplicates."""
    seen, samples, duplicates = set(), [], 0
    for e in events:
        if e.op != "u" or not e.after:
            continue
        change = (e.after.get("attempt_id"), e.after.get("amount"))
        if change not in expected:
            continue
        if change in seen:
            duplicates += 1
            continue
        seen.add(change)
        latency = source_latency_ms(e)
        if latency is not None:
            samples.append(latency)
    return samples, len(seen), duplicates


def pace_schedule(rate: int, duration_s: float, txn_size: int = TXN_SIZE) -> list[float]:
    """Start offsets (seconds) of transactions of txn_size changes at rate changes/s."""
    count = int(rate * duration_s // txn_size)
    return [round(i * txn_size / rate, 9) for i in range(count)]


def run_namespace(settings: Settings, run_id: str) -> Settings:
    return replace(
        settings,
        test_run_id=run_id,
        connector_name="tohaku-payments-cdc-" + run_id,
        slot_name="tohaku_payments_cdc_" + run_id,
        publication_name="tohaku_payments_pub_" + run_id,
        topic_prefix="tohaku.oltp." + run_id,
    )


def _slim(event):
    """Keep only what the benchmark measures; full envelopes of a snapshot exhaust the tools memory limit."""
    after = (
        {k: event.after[k] for k in ("attempt_id", "amount") if k in event.after}
        if event.after
        else None
    )
    source = {k: event.source[k] for k in ("ts_us", "ts_ms") if k in event.source}
    return replace(
        event,
        before=None,
        after=after,
        source=source,
        transaction=None,
        raw_key=None,
        raw_value=None,
    )


class _Collector(threading.Thread):
    """Concurrent consumer keeping only decoded events and their value sizes."""

    def __init__(self, settings: Settings, topics: list[str], decoder):
        super().__init__(daemon=True)
        self.decoder = decoder
        self.consumer = Consumer(
            consumer_config(settings.kafka_bootstrap, "cdc-bench-" + settings.test_run_id)
        )
        self.consumer.subscribe(topics)
        self.events, self.bytes, self.stop_flag, self.error = [], 0, threading.Event(), None

    def run(self):
        try:
            while not self.stop_flag.is_set():
                message = self.consumer.poll(0.2)
                if message is None or message.error():
                    continue
                self.bytes += len(message.value() or b"")
                self.events.append(
                    _slim(
                        decode_event(
                            message.topic(),
                            message.partition(),
                            message.offset(),
                            message.key(),
                            message.value(),
                            time.time_ns(),
                            self.decoder,
                        )
                    )
                )
        except CdcError as error:
            self.error = error
        finally:
            self.consumer.close()

    def wait_for(self, done, timeout_s: float) -> bool:
        deadline = time.monotonic() + timeout_s
        while not done(self.events):
            if self.error or time.monotonic() >= deadline:
                return False
            time.sleep(0.2)
        return True


def _jmx_sample(settings: Settings, client: httpx.Client) -> dict:
    host = urlsplit(settings.connect_url).hostname
    try:
        text = client.get(f"http://{host}:9404/metrics", timeout=5).text
    except httpx.HTTPError:
        return {}
    wanted = {
        "tohaku_cdc_queue_remaining",
        "tohaku_cdc_queue_capacity",
        "tohaku_jvm_heap_used_bytes",
    }
    return {
        s.name: s.value
        for f in text_string_to_metric_families(text)
        for s in f.samples
        if s.name in wanted
        and s.labels.get("server", settings.topic_prefix) == settings.topic_prefix
    }


def _wal_lsn(conn) -> str:
    return conn.execute("SELECT pg_current_wal_lsn()::text AS lsn").fetchone()["lsn"]


def _wal_bytes(conn, before: str) -> int:
    return int(
        conn.execute(
            "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), %s::pg_lsn) AS d", (before,)
        ).fetchone()["d"]
    )


def _insert_pairs(conn, run_id: str, count: int) -> list[str]:
    ids = [f"{run_id}_b{i}" for i in range(count)]
    merchant = run_id + "_m"
    for start in range(0, count, 500):
        with conn.transaction():
            for pair_id in ids[start : start + 500]:
                params = {"id": pair_id, "merchant": merchant, "run": run_id}
                conn.execute(_INSERT_INTENT, params)
                conn.execute(_INSERT_ATTEMPT, params)
    return ids


def _paced_updates(
    conn, ids: list[str], merchant: str, rate: int, duration_s: float, first_amount: int
):
    """Commit transactions of TXN_SIZE amount updates at the target pace; return expected changes."""
    expected, commits, amount = set(), {}, first_amount
    started = time.monotonic()
    for offset in pace_schedule(rate, duration_s):
        delay = started + offset - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        with conn.transaction():
            for _ in range(TXN_SIZE):
                attempt_id = ids[amount % len(ids)]
                conn.execute(
                    "UPDATE public.payment_attempt SET amount=%s WHERE attempt_id=%s AND merchant_id=%s",
                    (amount, attempt_id, merchant),
                )
                expected.add((attempt_id, amount))
                amount += 1
        commits[amount - 1] = time.time_ns()
    elapsed = time.monotonic() - started
    return expected, commits, (len(expected) / elapsed if elapsed > 0 else None)


def _cleanup(conn, api: ConnectClient, settings: Settings):
    """Release everything the run owns; each step runs even if an earlier one failed."""
    merchant = settings.test_run_id + "_m"
    errors = []

    def step(action):
        try:
            action()
        except CdcError as error:
            errors.append(error)

    def wait_inactive():
        deadline = time.monotonic() + 30
        while conn.execute(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s AND active",
            (settings.slot_name,),
        ).fetchone():
            if time.monotonic() >= deadline:
                raise CdcError(
                    "TIMEOUT", "Benchmark slot remains active; retained for investigation"
                )
            time.sleep(0.2)
        conn.execute(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=%s",
            (settings.slot_name,),
        )

    step(lambda: api._request("DELETE", "/connectors/" + settings.connector_name))
    # Delete by the run's merchant so rows of a partially failed insert are covered too.
    step(
        lambda: conn.execute("DELETE FROM public.payment_attempt WHERE merchant_id=%s", (merchant,))
    )
    step(
        lambda: conn.execute("DELETE FROM public.payment_intent WHERE merchant_id=%s", (merchant,))
    )
    step(wait_inactive)
    step(
        lambda: conn.execute(
            sql.SQL("DROP PUBLICATION IF EXISTS {}").format(
                sql.Identifier(settings.publication_name)
            )
        )
    )
    if errors:
        raise errors[0]


def run_benchmark(settings: Settings, config: BenchmarkConfig, output: Path, policy) -> dict:
    from .report import write_report

    run_id = settings.test_run_id or ""
    assert_test_target(settings, run_id)  # before any mutation
    topics = [settings.topic_prefix + ".public." + t for t in ("payment_intent", "payment_attempt")]
    result = {
        "mode": config.mode,
        "run_id": run_id,
        "workload": "module SQL (tohaku_cdc.benchmark)",
        "config": {
            "rates": config.rates,
            "warmup_s": config.warmup_s,
            "duration_s": config.duration_s,
            "txn_size": TXN_SIZE,
            "catchup_timeout_s": config.catchup_timeout_s,
            "connector": {
                k: v
                for k, v in render_connector(settings, policy).items()
                if k.startswith(("snapshot.", "max.", "poll.", "exactly"))
            },
        },
        "environment": {
            "python": platform.python_version(),
            "machine": platform.machine(),
            "cpus": os.cpu_count(),
            "topology": "single host, one partition, RF 1",
        },
    }
    output = Path(output)
    with (
        connect_source(settings, admin=True, autocommit=True) as conn,
        httpx.Client(timeout=10) as client,
    ):
        api = ConnectClient(settings.connect_url, client)
        # Never adopt (or later clean up) resources this run did not create.
        if (
            api.get_config(settings.connector_name) is not None
            or conn.execute(
                "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s UNION ALL SELECT 1 FROM pg_publication WHERE pubname=%s",
                (settings.slot_name, settings.publication_name),
            ).fetchone()
        ):
            raise CdcError("OWNERSHIP", "Benchmark namespace already exists")
        collector = _Collector(settings, topics, AvroDecoder(settings.registry_url))
        try:
            # Auto-create is off; the run namespace needs every connector output topic.
            admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
            new = [
                NewTopic(t, 1, 1, config={"cleanup.policy": "delete", "retention.ms": "604800000"})
                for t in output_topics(settings.topic_prefix, policy)
            ]
            for future in admin.create_topics(new, request_timeout=15).values():
                future.result(20)
            if not bootstrap_source(settings, policy, make_client(settings)).ok:
                raise CdcError("CONFIG", "Source bootstrap preflight failed")
            if config.mode == "snapshot":
                ids = _insert_pairs(conn, run_id, config.snapshot_pairs)
                collector.start()
                started = time.monotonic()
                register(settings, policy, api)

                def own(es):
                    return [
                        e for e in es if e.op == "r" and e.key.get("merchant_id") == run_id + "_m"
                    ]

                done = collector.wait_for(
                    lambda es: len(own(es)) >= 2 * len(ids), config.catchup_timeout_s
                )
                duration = time.monotonic() - started
                rows = len(own(collector.events))
                result["snapshot"] = {
                    "rows_expected": 2 * len(ids),
                    "rows": rows,
                    "complete": done,
                    "bytes": collector.bytes,
                    "duration_s": duration,
                    "rows_per_second": rows / duration if duration else None,
                }
            else:
                ids = _insert_pairs(conn, run_id, config.stream_pairs)
                register(settings, policy, api)
                collector.start()
                wait_ready(settings, api)
                rates = config.rates[:1] if config.mode == "recovery" else config.rates
                result["levels"] = []
                for level, rate in enumerate(rates):
                    base = 10_000_000 * (level + 1)
                    _paced_updates(conn, ids, run_id + "_m", rate, config.warmup_s, base)
                    before_jmx, before_lsn, events_before = (
                        _jmx_sample(settings, client),
                        _wal_lsn(conn),
                        len(collector.events),
                    )
                    # Marker for the wrapper: the measured window starts now (recovery outage sync).
                    output.mkdir(parents=True, exist_ok=True)
                    (output / "measuring").touch()
                    expected, commits, achieved = _paced_updates(
                        conn, ids, run_id + "_m", rate, config.duration_s, base + 5_000_000
                    )
                    last_commit = time.monotonic()
                    done = collector.wait_for(
                        lambda es, expected=expected: match_changes(es, expected)[1]
                        >= len(expected),
                        config.catchup_timeout_s,
                    )
                    catchup = time.monotonic() - last_commit
                    samples, received, duplicates = match_changes(collector.events, expected)
                    window = collector.events[events_before:]
                    commit_samples = [
                        (e.observed_ns - commits[e.after["amount"]]) / 1e6
                        for e in window
                        if e.op == "u" and e.after and e.after.get("amount") in commits
                    ]
                    result["levels"].append(
                        {
                            "target_rate": rate,
                            "achieved_rate": achieved,
                            "complete": done,
                            "catchup_s": catchup,
                            "summary": summarize(samples, len(expected), received, duplicates),
                            "commit_return_summary": summarize(
                                commit_samples, len(commits), len(commit_samples), 0
                            ),
                            "events_observed": len(window),
                            "bytes_per_event": collector.bytes / max(1, len(collector.events)),
                            "wal_bytes": _wal_bytes(conn, before_lsn),
                            "jmx_before": before_jmx,
                            "jmx_after": _jmx_sample(settings, client),
                        }
                    )
        finally:
            collector.stop_flag.set()
            _cleanup(conn, api, settings)
    write_report(result, output)
    return result
