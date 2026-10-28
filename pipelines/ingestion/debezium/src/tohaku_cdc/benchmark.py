"""Measure how fast CDC moves data on a TEST source. It reports what was achieved and where the
bottleneck was; it is not a production throughput promise.

Latency is measured from the moment the commit returned to the workload until the consumer saw the
event, using real wall-clock times of this run. The simulated business timestamps of the generated
rows (created_at and friends) are never used: they describe invented history, not this run.
"""

from __future__ import annotations

import json
import math
import os
import platform
import threading
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Literal

import httpx
from psycopg import sql

from tohaku_cdc.bootstrap import bootstrap_source
from tohaku_cdc.connect_api import ConnectClient
from tohaku_cdc.connector import connector_owns_slot, register
from tohaku_cdc.events import decode_event
from tohaku_cdc.policy import load_policy
from tohaku_cdc.settings import CdcError, Settings, assert_test_target
from tohaku_cdc.source import connect_source
from tohaku_cdc.status import lsn_to_int, parse_metrics, wait_ready

POLICY = Path(__file__).resolve().parents[2] / "connectors" / "column-policy.yaml"
JMX_PORT = 9404


@dataclass(frozen=True)
class BenchmarkConfig:
    mode: Literal["snapshot", "stream"]
    rates: tuple[int, ...] = (10, 100, 500)
    warmup_s: int = 30
    duration_s: int = 120
    catchup_timeout_s: int = 300
    snapshot_pairs: int = 10_000
    stream_pairs: int = 1_000
    tx_size: int = 10  # changes per source transaction: many small ones, never one huge one


def nearest_rank(samples: list[float], percentile: float) -> float | None:
    if not samples:
        return None
    ordered = sorted(samples)
    return ordered[max(1, math.ceil(percentile / 100 * len(ordered))) - 1]


def summarize(samples_ms: list[float], expected: int, received: int, duplicates: int) -> dict:
    """Latency percentiles plus what is missing or repeated. Missing events keep a result incomplete."""
    unique = received - duplicates
    return {
        "p50_ms": nearest_rank(samples_ms, 50),
        "p95_ms": nearest_rank(samples_ms, 95),
        "min_ms": min(samples_ms) if samples_ms else None,
        "max_ms": max(samples_ms) if samples_ms else None,
        "clock_errors": sum(1 for s in samples_ms if s < 0),
        "expected": expected,
        "received": received,
        "duplicates": duplicates,
        "missing": max(0, expected - unique),
        "complete": expected > 0 and unique >= expected,
    }


def schedule(rate: int, duration_s: float, tx_size: int) -> list[float]:
    """Start offsets (seconds) of the transactions that deliver `rate` changes per second."""
    count = math.ceil(rate * duration_s / tx_size)
    interval = tx_size / rate
    return [i * interval for i in range(count)]


def match_changes(expected: dict[tuple, int], observed: dict[tuple, list[int]]) -> dict:
    """Pair every change the workload made (key, amount -> commit-return ns) with what the consumer saw."""
    samples, missing, duplicates, received = [], [], 0, 0
    for key, committed_ns in expected.items():
        seen = observed.get(key)
        if not seen:
            missing.append(key)
            continue
        received += 1
        duplicates += len(seen) - 1
        samples.append((min(seen) - committed_ns) / 1e6)
    return {"samples_ms": samples, "received": received, "duplicates": duplicates, "missing_keys": missing}


def write_report(result: dict, output: Path) -> None:
    """Raw JSON plus a short Markdown summary. Neither may contain credentials."""
    output.mkdir(parents=True, exist_ok=True)
    (output / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True, default=str), encoding="utf-8")
    env = result.get("environment", {})
    lines = [f"# CDC benchmark ({result.get('mode')})", "", f"Provenance: {env.get('provenance', 'unknown')}", ""]
    levels = result.get("levels", [])
    if levels:
        cols = [c for c in levels[0] if not isinstance(levels[0][c], (dict, list))]
        lines += ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
        lines += ["| " + " | ".join(str(level.get(c)) for c in cols) + " |" for level in levels]
    lines += ["", "```json", json.dumps({k: v for k, v in result.items() if k != "levels"}, indent=2, default=str), "```", ""]
    (output / "report.md").write_text("\n".join(lines), encoding="utf-8")


# --- running a benchmark -------------------------------------------------------------------------

def _environment() -> dict:
    return {"cpu_count": os.cpu_count(), "platform": platform.platform(), "python": platform.python_version(),
            "provenance": os.environ.get("TOHAKU_BENCH_PROVENANCE", "not stated"),
            "images": os.environ.get("TOHAKU_BENCH_IMAGES", "not stated"),
            "topology": os.environ.get("TOHAKU_BENCH_TOPOLOGY", "not stated")}


def _jmx_selected(settings: Settings) -> dict:
    """A few gauges at one moment: JVM heap, Debezium queue, lag. They show pressure, not throughput."""
    try:
        url = f"http://{settings.connect_url.split('//')[1].split(':')[0]}:{JMX_PORT}/metrics"
        samples = parse_metrics(httpx.get(url, timeout=5).text)
    except (OSError, httpx.HTTPError, IndexError):
        return {}
    wanted = {"jvm_memory_used_bytes": "heap_used_bytes", "tohaku_cdc_queue_remaining": "queue_remaining",
              "tohaku_cdc_queue_capacity": "queue_capacity", "tohaku_cdc_source_lag_seconds": "source_lag_s"}
    picked = {}
    for name, labels, value in samples:
        if name in wanted and (name != "jvm_memory_used_bytes" or labels.get("area") == "heap"):
            picked[wanted[name]] = value
    return picked


class _Pipeline:
    """This run's own connector. Names come from the settings, which must carry the run id."""

    def __init__(self, settings: Settings) -> None:
        assert_test_target(settings, settings.test_run_id or "")
        self.settings, self.policy = settings, load_policy(POLICY)
        self._http = httpx.Client()
        self.api = ConnectClient(settings.connect_url, self._http)
        self.prefix = f"{settings.test_run_id}_bench"
        self.started = False

    def sql(self, statements) -> None:
        conn = connect_source(self.settings, as_admin=True)
        try:
            with conn.transaction():
                for query, params in statements:
                    conn.execute(query, params)
        finally:
            conn.close()

    def seed(self, pairs: int) -> None:
        now = "now() AT TIME ZONE 'utc'"
        params = {"p": self.prefix, "n": pairs}
        self.sql([
            (f"INSERT INTO public.payment_intent (payment_id, merchant_id, status, amount, created_at, modified_at) "
             f"SELECT %(p)s || g, 'm_bench', 'requires_payment_method', 100, {now}, {now} FROM generate_series(1, %(n)s) g", params),
            (f"INSERT INTO public.payment_attempt (attempt_id, payment_id, merchant_id, status, amount, confirm, created_at, modified_at) "
             f"SELECT %(p)s || g || '_1', %(p)s || g, 'm_bench', 'started', 100, false, {now}, {now} FROM generate_series(1, %(n)s) g", params),
        ])

    def start(self) -> None:
        self.started = True
        bootstrap_source(self.settings, self.policy,
                         slot_owner_verified=lambda: connector_owns_slot(self.settings, self.api))
        register(self.settings, self.policy, self.api)

    def stop(self) -> None:
        try:
            if self.started:
                httpx.delete(f"{self.api._base}/connectors/{self.settings.connector_name}", timeout=30)
                conn = connect_source(self.settings, as_admin=True)
                try:
                    for _ in range(30):
                        row = conn.execute("SELECT active FROM pg_replication_slots WHERE slot_name = %s",
                                           (self.settings.slot_name,)).fetchone()
                        if not row or not row[0]:
                            break
                        time.sleep(1)
                    conn.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = %s",
                                 (self.settings.slot_name,))
                    conn.execute(sql.SQL("DROP PUBLICATION IF EXISTS {}").format(sql.Identifier(self.settings.publication_name)))
                finally:
                    conn.close()
        finally:
            try:
                self.sql([("DELETE FROM public.payment_attempt WHERE merchant_id = 'm_bench' AND payment_id LIKE %s", (self.prefix + "%",)),
                          ("DELETE FROM public.payment_intent WHERE merchant_id = 'm_bench' AND payment_id LIKE %s", (self.prefix + "%",))])
            finally:
                self._http.close()


def _consumer(settings: Settings):
    from confluent_kafka import Consumer

    consumer = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": f"bench-{time.time_ns()}",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False,
                         "isolation.level": "read_committed", "fetch.min.bytes": 1})
    consumer.subscribe([f"{settings.topic_prefix}.public.payment_intent", f"{settings.topic_prefix}.public.payment_attempt"])
    return consumer


def _wal_position(settings: Settings) -> int:
    """Current WAL position, read with the admin login (the runtime role may not exist yet)."""
    conn = connect_source(settings, as_admin=True)
    try:
        return lsn_to_int(conn.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0])
    finally:
        conn.close()


def _fail_if_failed(p: _Pipeline) -> None:
    try:
        status = p.api.get_status(p.settings.connector_name)
    except CdcError:
        return  # Connect answers 404 for a moment after creation
    if "FAILED" in (status.connector_state, *status.task_states):
        raise CdcError("CONNECTOR_FAILED", "The connector failed during the benchmark; see the Connect logs")


def _run_snapshot(p: _Pipeline, config: BenchmarkConfig) -> list[dict]:
    p.seed(config.snapshot_pairs)
    consumer, rows, nbytes = _consumer(p.settings), 0, 0
    wal0, started = _wal_position(p.settings), time.monotonic()
    p.start()
    deadline = started + 1800
    snapshot_done = None
    last_check = time.monotonic()
    while time.monotonic() < deadline:
        if time.monotonic() - last_check > 5:  # fail fast instead of waiting for rows a dead connector will never send
            last_check = time.monotonic()
            _fail_if_failed(p)
        message = consumer.poll(0.2)
        if message is not None and not message.error() and message.value() is not None:
            event = decode_event(message.topic(), 0, 0, message.key(), message.value(), 0)
            if event.op == "r" and (event.key or {}).get("merchant_id") == "m_bench":
                rows += 1
                nbytes += len(message.value())
        if rows >= config.snapshot_pairs * 2 and snapshot_done is None:
            snapshot_done = time.monotonic()
            break
    consumer.close()
    if snapshot_done is None:
        raise CdcError("READY_TIMEOUT", f"Snapshot benchmark read only {rows} of {config.snapshot_pairs * 2} rows")
    duration = snapshot_done - started
    return [{"rows": rows, "bytes": nbytes, "duration_s": round(duration, 2), "rows_per_second": round(rows / duration, 1),
             "bytes_per_row": round(nbytes / rows, 1), "wal_bytes_generated": _wal_position(p.settings) - wal0,
             "snapshot_pairs": config.snapshot_pairs, **_jmx_selected(p.settings)}]


def _run_stream(p: _Pipeline, config: BenchmarkConfig) -> list[dict]:
    p.seed(config.stream_pairs)
    p.start()
    wait_ready(p.settings, p.api, timeout_s=300)
    observed: dict[tuple, list[int]] = {}
    source_ts: dict[tuple, int] = {}
    sizes: list[int] = []
    stop = threading.Event()

    def consume() -> None:
        consumer = _consumer(p.settings)
        try:
            while not stop.is_set():
                message = consumer.poll(0.1)
                if message is None or message.error() or message.value() is None:
                    continue
                now = time.time_ns()
                event = decode_event(message.topic(), 0, 0, message.key(), message.value(), now)
                if event.op == "u" and event.topic.endswith("payment_attempt") and event.after:
                    key = (event.key["attempt_id"], event.after["amount"])
                    observed.setdefault(key, []).append(now)
                    source_ts.setdefault(key, event.source.get("ts_ms"))
                    sizes.append(len(message.value()))
        finally:
            consumer.close()

    thread = threading.Thread(target=consume, daemon=True)
    thread.start()
    time.sleep(5)  # let the consumer reach the end of the snapshot events
    levels = []
    conn = connect_source(p.settings, as_admin=True)
    try:
        for index, rate in enumerate(config.rates):
            levels.append(_run_level(p, conn, config, rate, index, observed, source_ts, sizes))
    finally:
        conn.close()
        stop.set()
        thread.join(timeout=10)
    return levels


def _run_level(p, conn, config, rate, index, observed, source_ts, sizes) -> dict:
    total_s = config.warmup_s + config.duration_s
    offsets = schedule(rate, total_s, config.tx_size)
    base = (index + 1) * 10_000_000  # every change gets an amount no other change uses
    expected: dict[tuple, int] = {}
    wal0, seq, started = _wal_position(p.settings), 0, time.monotonic()
    for offset in offsets:
        delay = started + offset - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        batch = []
        with conn.transaction():
            for _ in range(config.tx_size):
                pair = seq % config.stream_pairs + 1
                amount = base + seq
                conn.execute("UPDATE public.payment_attempt SET amount = %s, modified_at = now() AT TIME ZONE 'utc' "
                             "WHERE attempt_id = %s AND merchant_id = 'm_bench'", (amount, f"{p.prefix}{pair}_1"))
                batch.append(((f"{p.prefix}{pair}_1", amount), seq))
                seq += 1
        committed = time.time_ns()
        if offset >= config.warmup_s:  # warm-up changes are written but not measured
            for key, _ in batch:
                expected[key] = committed
    writing_s = time.monotonic() - started
    achieved = seq / writing_s
    drain_started = time.monotonic()
    deadline = drain_started + config.catchup_timeout_s
    while time.monotonic() < deadline and not all(k in observed for k in expected):
        time.sleep(0.2)
    catchup_s = time.monotonic() - drain_started
    matched = match_changes(expected, {k: observed[k] for k in expected if k in observed})
    summary = summarize(matched["samples_ms"], len(expected), matched["received"] + matched["duplicates"], matched["duplicates"])
    lag = [(observed[k][0] / 1e6 - source_ts[k]) for k in expected if k in observed and source_ts.get(k)]
    avg_bytes = sum(sizes[-1000:]) / max(1, len(sizes[-1000:]))
    return {"rate": rate, "achieved_rate": round(achieved, 1), "changes_written": seq, "catchup_after_stop_s": round(catchup_s, 2),
            "source_to_consumer_p50_ms": nearest_rank(lag, 50), "source_to_consumer_p95_ms": nearest_rank(lag, 95),
            "bytes_per_event": round(avg_bytes, 1), "wal_bytes_generated": _wal_position(p.settings) - wal0,
            **summary, **_jmx_selected(p.settings)}


def run_benchmark(settings: Settings, config: BenchmarkConfig, output: Path) -> dict:
    """Run one benchmark mode end to end, write raw and summary reports, and return the result."""
    pipeline = _Pipeline(settings)
    result: dict = {"mode": config.mode, "config": asdict(config), "environment": _environment()}
    try:
        result["levels"] = _run_snapshot(pipeline, config) if config.mode == "snapshot" else _run_stream(pipeline, config)
    finally:
        pipeline.stop()
    write_report(result, output)
    return result
