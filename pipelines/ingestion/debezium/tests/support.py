"""Test-only helper: writes fake rows into the TEST source and reads the resulting events from Kafka.

Every write first proves the target is a test namespace, and only rows this context created can be
changed or deleted. Column names are checked against the reviewed manifest and values are bound.
"""

from __future__ import annotations

import dataclasses
import json
import os
import re
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import httpx
from psycopg import sql

from tohaku_cdc.bootstrap import bootstrap_source
from tohaku_cdc.connect_api import ConnectClient
from tohaku_cdc.connector import connector_owns_slot, register, render_connector
from tohaku_cdc.status import wait_ready as wait_until_ready
from tohaku_cdc.events import Event, collect_events
from tohaku_cdc.policy import ColumnPolicy, load_policy
from tohaku_cdc.settings import CdcError, Settings, assert_test_target
from tohaku_cdc.source import connect_source

POLICY = Path(__file__).resolve().parents[1] / "connectors" / "column-policy.yaml"
FIXTURES = Path(__file__).resolve().parent / "fixtures" / "payments.sql"
INTENT, ATTEMPT = "public.payment_intent", "public.payment_attempt"


class _Rollback(Exception):
    pass


def _state_path(run_id: str, scenario: str) -> Path:
    base = Path(os.environ.get("TOHAKU_EVIDENCE_DIR", "/app/.data/cdc/tests"))
    return base / run_id / f"{scenario}.json"


def save_state(run_id: str, scenario: str, data: dict) -> None:
    """Remember what an earlier phase did, so a later pytest process can check the outcome."""
    path = _state_path(run_id, scenario)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, sort_keys=True), encoding="utf-8")


def load_state(run_id: str, scenario: str) -> dict:
    path = _state_path(run_id, scenario)
    if not path.is_file():
        raise CdcError("CONFIG_INVALID", f"No saved state for {scenario}: run its prepare phase first")
    return json.loads(path.read_text(encoding="utf-8"))


def _fixture_queries() -> dict[str, str]:
    queries = {}
    for block in re.split(r"^-- name: ", FIXTURES.read_text(encoding="utf-8"), flags=re.M)[1:]:
        name, _, body = block.partition("\n")
        queries[name.strip()] = body.strip().rstrip(";").strip()
    return queries


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)  # the source stores UTC in timestamp without time zone


def _table(qualified: str) -> sql.Identifier:
    return sql.Identifier(*qualified.split("."))


class TestContext:
    __test__ = False  # not a pytest test class

    def __init__(self, settings: Settings, run_id: str, *, policy: ColumnPolicy | None = None,
                 connect: Callable[..., object] = connect_source) -> None:
        self.settings, self.run_id = settings, run_id
        self.policy = policy or load_policy(POLICY)
        self._connect = connect
        self._created: set[tuple[str, str]] = set()
        self._bulk_prefixes: list[str] = []
        self._events: list[Event] = []
        self._consumer = None

    def assert_safe(self) -> None:
        assert_test_target(self.settings, self.run_id)
        if not self.settings.admin_user:
            raise CdcError("CONFIG_MISSING", "TOHAKU_ADMIN_USER is required to write test rows")

    def _check_columns(self, table: str, names) -> None:
        known = {c.name for c in self.policy.tables[table]}
        for name in names:
            if name not in known:
                raise CdcError("UNSAFE_TARGET", f"{name} is not a reviewed column of {table}")

    def _owned(self, payment_id: str, merchant_id: str) -> None:
        if (payment_id, merchant_id) not in self._created:
            raise CdcError("UNSAFE_TARGET", f"Row {payment_id}/{merchant_id} was not created by this test run")

    def _run(self, statements, *, rollback: bool = False) -> None:
        conn = self._connect(self.settings, as_admin=True)
        try:
            try:
                with conn.transaction():
                    for query, params in statements:
                        conn.execute(query, params)
                    if rollback:
                        raise _Rollback
            except _Rollback:
                pass
        finally:
            conn.close()

    def _insert(self, table: str, values: dict):
        columns = sql.SQL(", ").join(sql.Identifier(c) for c in values)
        marks = sql.SQL(", ").join(sql.SQL("%s") for _ in values)
        return sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(_table(table), columns, marks), list(values.values())

    def _pair_statements(self, payment_id, merchant_id, intent_extra, attempt_extra):
        now = _now()
        intent = {"payment_id": payment_id, "merchant_id": merchant_id, "status": "requires_payment_method",
                  "amount": 1000, "created_at": now, "modified_at": now, **(intent_extra or {})}
        attempt = {"attempt_id": f"{payment_id}_1", "payment_id": payment_id, "merchant_id": merchant_id,
                   "status": "started", "amount": 1000, "confirm": False, "created_at": now, "modified_at": now,
                   **(attempt_extra or {})}
        self._check_columns(INTENT, intent)
        self._check_columns(ATTEMPT, attempt)
        return [self._insert(INTENT, intent), self._insert(ATTEMPT, attempt)]

    def adopt(self, pairs) -> None:
        """Take over rows a previous phase created, so this phase may change and clean them up."""
        self._created.update((p, m) for p, m in pairs)

    def adopt_bulk(self, prefix: str) -> None:
        self._bulk_prefixes.append(prefix)

    def _require_wal_fault_flag(self) -> None:
        self.assert_safe()
        if os.environ.get("TOHAKU_ALLOW_WAL_FAULT") != "1":
            raise CdcError("UNSAFE_TARGET", "TOHAKU_ALLOW_WAL_FAULT=1 is required: this fills the WAL of a dedicated test instance")

    def generate_wal(self, *, max_bytes: int, timeout_s: float = 120, chunk_bytes: int = 1_000_000) -> int:
        """Write WAL without touching any table, until max_bytes or timeout. Returns the bytes requested."""
        self._require_wal_fault_flag()
        conn = self._connect(self.settings, as_admin=True)
        written, deadline = 0, time.monotonic() + timeout_s
        try:
            while written < max_bytes and time.monotonic() < deadline:
                conn.execute("SELECT pg_logical_emit_message(true, 'tohaku_test', repeat('x', %s))", (chunk_bytes,))
                written += chunk_bytes
        finally:
            conn.close()
        return written

    def checkpoint(self) -> None:
        """Let the source recycle old WAL now (needs a login allowed to run CHECKPOINT)."""
        self._require_wal_fault_flag()
        conn = self._connect(self.settings, as_admin=True)
        try:
            conn.execute("CHECKPOINT")
        finally:
            conn.close()

    def insert_pair(self, payment_id: str, merchant_id: str, *, intent_extra=None, attempt_extra=None) -> None:
        self.assert_safe()
        self._run(self._pair_statements(payment_id, merchant_id, intent_extra, attempt_extra))
        self._created.add((payment_id, merchant_id))

    def insert_pair_then_rollback(self, payment_id: str, merchant_id: str) -> None:
        """Write a pair inside a transaction that is rolled back, so nothing is ever committed."""
        self.assert_safe()
        self._run(self._pair_statements(payment_id, merchant_id, None, None), rollback=True)

    def _update(self, attempt_id: str, merchant_id: str, values: dict):
        payment_id = attempt_id.rsplit("_", 1)[0]
        self._owned(payment_id, merchant_id)
        values = {**values, "modified_at": values.get("modified_at", _now())}
        self._check_columns(ATTEMPT, values)
        assignments = sql.SQL(", ").join(sql.SQL("{} = %s").format(sql.Identifier(c)) for c in values)
        query = sql.SQL("UPDATE {} SET {} WHERE {} = %s AND {} = %s").format(
            _table(ATTEMPT), assignments, sql.Identifier("attempt_id"), sql.Identifier("merchant_id"))
        return query, [*values.values(), attempt_id, merchant_id]

    def update_attempt(self, attempt_id: str, merchant_id: str, **values) -> None:
        self.assert_safe()
        self._run([self._update(attempt_id, merchant_id, values)])

    def update_attempts_in_transaction(self, updates: list[tuple[str, str, dict]]) -> None:
        """Several updates committed together, to produce several events in one source transaction."""
        self.assert_safe()
        self._run([self._update(a, m, v) for a, m, v in updates])

    def _deletes(self, payment_id: str, merchant_id: str):
        where = sql.SQL(" WHERE {} = %s AND {} = %s")
        attempt = sql.SQL("DELETE FROM {}").format(_table(ATTEMPT)) + where.format(
            sql.Identifier("attempt_id"), sql.Identifier("merchant_id"))
        intent = sql.SQL("DELETE FROM {}").format(_table(INTENT)) + where.format(
            sql.Identifier("payment_id"), sql.Identifier("merchant_id"))
        return [(attempt, [f"{payment_id}_1", merchant_id]), (intent, [payment_id, merchant_id])]

    def delete_pair(self, payment_id: str, merchant_id: str) -> None:
        self.assert_safe()
        self._owned(payment_id, merchant_id)
        self._run(self._deletes(payment_id, merchant_id))
        self._created.discard((payment_id, merchant_id))

    def seed_bulk(self, prefix: str, n: int) -> None:
        """Insert n intents and attempts under merchant 'm_bulk' with a run-specific prefix."""
        self.assert_safe()
        queries = _fixture_queries()
        params = {"prefix": prefix, "n": n}
        self._run([(queries["seed_bulk_intents"], params), (queries["seed_bulk_attempts"], params)])
        self._bulk_prefixes.append(prefix)

    def cleanup(self) -> None:
        """Delete exactly the rows this context created. Never truncates, never drops."""
        if not self._created and not self._bulk_prefixes:
            return
        self.assert_safe()
        statements = []
        for payment_id, merchant_id in sorted(self._created):
            statements += self._deletes(payment_id, merchant_id)
        queries = _fixture_queries()
        for prefix in self._bulk_prefixes:
            statements += [(queries["delete_bulk_attempts"], {"prefix": prefix}),
                           (queries["delete_bulk_intents"], {"prefix": prefix})]
        self._run(statements)
        self._created.clear()
        self._bulk_prefixes.clear()

    def _topics(self) -> list[str]:
        prefix = self.settings.topic_prefix
        return [f"{prefix}.public.payment_intent", f"{prefix}.public.payment_attempt"]

    def read(self, query: str, params=()) -> list[tuple]:
        """Run a read-only query on the test source."""
        self.assert_safe()
        if not query.lstrip().upper().startswith("SELECT"):
            raise CdcError("UNSAFE_TARGET", "read() only runs SELECT statements")
        conn = self._connect(self.settings, as_admin=True)
        try:
            return conn.execute(query, params).fetchall()
        finally:
            conn.close()

    def events_until(self, predicate: Callable[[list[Event]], bool], timeout_s: float = 120,
                     *, keep: Callable[[Event], bool] | None = None) -> list[Event]:
        """Read the business topics until the predicate holds over everything kept so far."""
        if self._consumer is None:
            from confluent_kafka import Consumer

            self._consumer = Consumer({
                "bootstrap.servers": self.settings.kafka_bootstrap, "group.id": f"tests-{uuid.uuid4().hex[:8]}",
                "auto.offset.reset": "earliest", "enable.auto.commit": False, "isolation.level": "read_committed",
            })
            self._consumer.subscribe(self._topics())
        collect_events(self._consumer, predicate, timeout_s, into=self._events, keep=keep)
        return list(self._events)

    def close(self) -> None:
        if self._consumer is not None:
            self._consumer.close()
            self._consumer = None




def output_topics(settings: Settings) -> list[str]:
    prefix = settings.topic_prefix
    return [f"{prefix}.public.payment_intent", f"{prefix}.public.payment_attempt", f"{prefix}.cdc.heartbeat",
            f"{prefix}.transaction", f"__debezium-heartbeat.{prefix}"]


def create_output_topics(settings: Settings) -> None:
    """Create this run's output topics with the spec's settings (the broker has auto-create disabled)."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    config = {"cleanup.policy": "delete", "retention.ms": "604800000"}
    for name, future in admin.create_topics(
            [NewTopic(t, num_partitions=1, replication_factor=1, config=config) for t in output_topics(settings)]).items():
        future.result(timeout=30)


def delete_output_topics(settings: Settings) -> None:
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    for future in admin.delete_topics(output_topics(settings)).values():
        try:
            future.result(timeout=30)
        except Exception:  # noqa: BLE001 - best-effort cleanup of this run's own topics
            pass


def read_topic(settings: Settings, topic: str, predicate, timeout_s: float = 60) -> list[Event]:
    """Read one topic from the start, e.g. the heartbeat topic that the business reader does not subscribe to."""
    from confluent_kafka import Consumer

    consumer = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": f"tests-{uuid.uuid4().hex[:8]}",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False,
                         "isolation.level": "read_committed"})
    consumer.subscribe([topic])
    try:
        return collect_events(consumer, predicate, timeout_s)
    finally:
        consumer.close()


class CdcEnv:
    """One isolated CDC pipeline for a single test: its own role, slot, publication, connector and topics."""

    def __init__(self, base: Settings, *, policy: ColumnPolicy | None = None, suffix: str | None = None) -> None:
        # A suffix gives a stable name so a later pytest process can attach to the same environment.
        run_id = f"{base.test_run_id}_{suffix or uuid.uuid4().hex[:5]}"[:24]
        self.run_id = run_id
        self.settings = dataclasses.replace(
            base, source_user=f"tohaku_{run_id}", slot_name=f"tohaku_{run_id}_cdc",
            publication_name=f"tohaku_{run_id}_pub", connector_name=f"tohaku-{run_id}-cdc",
            topic_prefix=f"tohaku.{run_id}", test_run_id=run_id,
        )
        self.policy = policy or load_policy(POLICY)
        self._http = httpx.Client()
        self.api = ConnectClient(self.settings.connect_url, self._http)
        self.ctx = TestContext(self.settings, run_id, policy=self.policy)
        self.ctx.assert_safe()
        self._started = False

    def attach(self) -> None:
        """Adopt an environment a previous phase started, so stop() can clean it up."""
        self._started = True

    def start(self, overrides: dict[str, str] | None = None) -> None:
        create_output_topics(self.settings)
        self._started = True
        bootstrap_source(self.settings, self.policy,
                         slot_owner_verified=lambda: connector_owns_slot(self.settings, self.api))
        if overrides:  # test-only tuning, e.g. a slow snapshot; the demo configuration is never changed
            config = {**render_connector(self.settings, self.policy), **overrides}
            errors = self.api.validate({"name": self.settings.connector_name, **config})
            assert not errors, errors
            self.api.put_config(self.settings.connector_name, config)
        else:
            assert register(self.settings, self.policy, self.api) == "created"

    def wait_ready(self, timeout_s: float = 240):
        return wait_until_ready(self.settings, self.api, timeout_s=timeout_s)

    def stop(self) -> None:
        """Remove only what this environment created."""
        self.ctx.close()
        try:
            if self._started:
                httpx.delete(f"{self.api._base}/connectors/{self.settings.connector_name}", timeout=30)
                conn = connect_source(self.settings, as_admin=True)
                try:
                    deadline = time.monotonic() + 30
                    while time.monotonic() < deadline:  # the slot is released a moment after the connector stops
                        row = conn.execute("SELECT active FROM pg_replication_slots WHERE slot_name = %s",
                                           (self.settings.slot_name,)).fetchone()
                        if not row or not row[0]:
                            break
                        time.sleep(1)
                    conn.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                                 "WHERE slot_name = %s", (self.settings.slot_name,))
                    conn.execute(sql.SQL("DROP PUBLICATION IF EXISTS {}").format(sql.Identifier(self.settings.publication_name)))
                finally:
                    conn.close()
                delete_output_topics(self.settings)
        finally:
            try:
                self.ctx.cleanup()
            finally:
                self._http.close()
