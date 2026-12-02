"""Writes Debezium-shaped Avro events to Kafka for tests, no source database needed.

Schemas are the .avsc files exported from a registry populated by the real Debezium connector
(tests/fixtures/avro). They are registered under run_id-prefixed subjects before producing, so a
run never touches another run's subjects. Wire format (copied in spirit from
pipelines/ingestion/debezium/src/tohaku_cdc/avro.py, no cross-import per decision 007 section 8):
0x00 + 4-byte big-endian schema id (Apicurio contentId, as-confluent mode) + Avro binary.
"""

import io
import json
import time
from pathlib import Path
from typing import Literal

import fastavro

from tohaku_lake.registry import fetch_latest, register_schema
from tohaku_lake.sources import SOURCE_TABLES

from .runid import require_run_id

AVRO_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "avro"
TABLES = tuple(SOURCE_TABLES)
_SOURCE_TYPE = "io.debezium.connector.postgresql.Source"
_BLOCK_TYPE = "event.block"
_OPS = ("r", "c", "u", "d")

Op = Literal["r", "c", "u", "d"]


def _fixture(name: str) -> dict:
    return json.loads((AVRO_DIR / name).read_text())


def _full_name(schema: dict) -> str:
    namespace = schema.get("namespace")
    return f"{namespace}.{schema['name']}" if namespace else schema["name"]


class DebeziumFixtureProducer:
    def __init__(self, bootstrap: str, registry_url: str, topic_prefix: str, run_id: str) -> None:
        self.run_id = require_run_id(run_id)
        self._bootstrap = bootstrap
        self._registry_url = registry_url
        self._run_prefix = f"{topic_prefix}.{self.run_id}"
        self._ids: dict[str, tuple[int, int]] = {}  # table -> (key schema id, value schema id)
        self._parsed: dict[str, tuple] = {}
        self._errors: list[str] = []
        self._producer = None

    # -- naming ---------------------------------------------------------------------------------

    def topic(self, table: str) -> str:
        return f"{self._run_prefix}.public.{table}"

    # -- schemas --------------------------------------------------------------------------------

    def register_schemas(self) -> None:
        """Register the fixtures of both tables under run-prefixed subjects (idempotent)."""
        source, block = _fixture("Source.avsc"), _fixture("event.block.avsc")
        source_subject = f"{self._run_prefix}.{_SOURCE_TYPE}"
        block_subject = f"{self._run_prefix}.{_BLOCK_TYPE}"
        register_schema(source_subject, source, registry_url=self._registry_url)
        register_schema(block_subject, block, registry_url=self._registry_url)
        for table in TABLES:
            topic = self.topic(table)
            value = _fixture(f"{table}.Value.avsc")
            register_schema(f"{topic}.Value", value, registry_url=self._registry_url)
            references = [
                self._reference(_SOURCE_TYPE, source_subject),
                self._reference(_BLOCK_TYPE, block_subject),
                self._reference(_full_name(value), f"{topic}.Value"),
            ]
            value_id = register_schema(
                f"{topic}-value",
                _fixture(f"{table}-value.avsc"),
                references=references,
                registry_url=self._registry_url,
            )
            key_id = register_schema(
                f"{topic}-key", _fixture(f"{table}-key.avsc"), registry_url=self._registry_url
            )
            self._ids[table] = (key_id, value_id)

    def evolve_value_schema(self, table: str, value: dict) -> None:
        """Register a new version of the table's Value schema (and of the envelope that references
        it) and encode the following events with it. The registry's compatibility rule applies:
        adding a nullable field passes, retyping a field is rejected unless the test relaxed the
        rule for its own subjects."""
        topic = self.topic(table)
        self._table_ids(table)  # registers the fixtures first
        envelope = _fixture(f"{table}-value.avsc")
        register_schema(f"{topic}.Value", value, registry_url=self._registry_url)
        references = [
            self._reference(_SOURCE_TYPE, f"{self._run_prefix}.{_SOURCE_TYPE}"),
            self._reference(_BLOCK_TYPE, f"{self._run_prefix}.{_BLOCK_TYPE}"),
            self._reference(_full_name(value), f"{topic}.Value"),
        ]
        value_id = register_schema(
            f"{topic}-value", envelope, references=references, registry_url=self._registry_url
        )
        named: dict = {}
        for name in ("Source.avsc", "event.block.avsc"):
            fastavro.parse_schema(_fixture(name), named_schemas=named)
        fastavro.parse_schema(value, named_schemas=named)
        self._ids[table] = (self._ids[table][0], value_id)
        self._parsed[table] = (
            self._schemas(table)[0],
            fastavro.parse_schema(envelope, named_schemas=named),
        )

    def _reference(self, type_name: str, subject: str) -> dict:
        version = fetch_latest(subject, self._registry_url)["version"]
        return {"name": type_name, "subject": subject, "version": version}

    def _schemas(self, table: str) -> tuple:
        """(parsed key schema, parsed envelope schema); shared types are parsed first."""
        if table not in self._parsed:
            named: dict = {}
            for name in ("Source.avsc", "event.block.avsc", f"{table}.Value.avsc"):
                fastavro.parse_schema(_fixture(name), named_schemas=named)
            envelope = fastavro.parse_schema(_fixture(f"{table}-value.avsc"), named_schemas=named)
            key = fastavro.parse_schema(_fixture(f"{table}-key.avsc"))
            self._parsed[table] = (key, envelope)
        return self._parsed[table]

    def _table_ids(self, table: str) -> tuple[int, int]:
        if table not in TABLES:
            raise ValueError(f"unknown table {table!r}")
        if table not in self._ids:
            self.register_schemas()
        return self._ids[table]

    # -- encoding -------------------------------------------------------------------------------

    @staticmethod
    def _frame(schema_id: int, schema, record: dict) -> bytes:
        buffer = io.BytesIO()
        buffer.write(b"\x00" + schema_id.to_bytes(4, "big"))
        fastavro.schemaless_writer(buffer, schema, record)
        return buffer.getvalue()

    def _encode_key(self, table: str, key: dict) -> bytes:
        key_id, _ = self._table_ids(table)
        return self._frame(key_id, self._schemas(table)[0], key)

    def _encode(
        self,
        table: str,
        op: Op,
        key: dict,
        before: dict | None,
        after: dict | None,
        lsn: int,
        txid: int,
        ts_ms: int,
        snapshot: str = "false",
    ) -> tuple[bytes, bytes]:
        """Key bytes and value bytes of one change event (both with the 5-byte header)."""
        if op not in _OPS:
            raise ValueError(f"op must be one of {_OPS}")
        _, value_id = self._table_ids(table)
        event = {
            "before": before,
            "after": after,
            "source": {
                "version": "3.3.2.Final",
                "connector": "postgresql",
                "name": self._run_prefix,
                "ts_ms": ts_ms,
                "snapshot": snapshot,
                "db": "oltp_test",
                "schema": "public",
                "table": table,
                "txId": txid,
                "lsn": lsn,
                "ts_us": ts_ms * 1000,
            },
            "transaction": None,
            "op": op,
            "ts_ms": ts_ms,
            "ts_us": ts_ms * 1000,
        }
        envelope = self._schemas(table)[1]
        return self._encode_key(table, key), self._frame(value_id, envelope, event)

    # -- producing ------------------------------------------------------------------------------

    def ensure_topics(self) -> None:
        """Create this run's topics (the broker does not auto-create them); idempotent."""
        from confluent_kafka import KafkaException
        from confluent_kafka.admin import AdminClient, NewTopic

        admin = AdminClient({"bootstrap.servers": self._bootstrap})
        futures = admin.create_topics(
            [NewTopic(self.topic(t), num_partitions=1, replication_factor=1) for t in TABLES]
        )
        for future in futures.values():
            try:
                future.result(30)
            except KafkaException as error:
                if error.args[0].name() != "TOPIC_ALREADY_EXISTS":
                    raise

    def delete_topics(self) -> None:
        """Delete only this run's topics (names carry the validated run id)."""
        from confluent_kafka.admin import AdminClient

        admin = AdminClient({"bootstrap.servers": self._bootstrap})
        for future in admin.delete_topics([self.topic(t) for t in TABLES]).values():
            try:
                future.result(30)
            except Exception:  # already gone is fine
                pass

    def _kafka(self):
        if self._producer is None:
            from confluent_kafka import Producer

            self.ensure_topics()
            self._producer = Producer(
                {"bootstrap.servers": self._bootstrap, "acks": "all", "enable.idempotence": True}
            )
        return self._producer

    def _on_delivery(self, error, _message) -> None:
        if error is not None:
            self._errors.append(str(error))

    def emit(
        self,
        table: str,
        op: Op,
        key: dict,
        before: dict | None,
        after: dict | None,
        lsn: int,
        txid: int,
        ts_ms: int,
        snapshot: str = "false",
        timestamp_ms: int | None = None,
    ) -> None:
        """``timestamp_ms``: Kafka record timestamp (default: now). The sink copies it into
        ``kafka_ts``, so an old value models a record the sink commits late."""
        key_bytes, value_bytes = self._encode(
            table, op, key, before, after, lsn, txid, ts_ms, snapshot
        )
        extra = {} if timestamp_ms is None else {"timestamp": timestamp_ms}
        self._kafka().produce(
            self.topic(table),
            key=key_bytes,
            value=value_bytes,
            on_delivery=self._on_delivery,
            **extra,
        )

    def emit_tombstone(self, table: str, key: dict) -> None:
        """Key with a null value, as Debezium writes after a delete (tombstones.on.delete)."""
        self._kafka().produce(
            self.topic(table),
            key=self._encode_key(table, key),
            value=None,
            on_delivery=self._on_delivery,
        )

    def emit_in_aborted_transaction(self, table: str, rows: list[dict]) -> None:
        """Write create events inside a Kafka transaction and abort it (IC-15, read_committed).

        Each row is ``{"key": {...}, "after": {...}}`` with optional ``lsn``, ``txid``, ``ts_ms``.
        """
        from confluent_kafka import Producer

        self.ensure_topics()
        transactional = Producer(
            {
                "bootstrap.servers": self._bootstrap,
                "transactional.id": f"fixture-{self.run_id}",
                "acks": "all",
            }
        )
        transactional.init_transactions()
        transactional.begin_transaction()
        now_ms = int(time.time() * 1000)
        for index, row in enumerate(rows):
            key_bytes, value_bytes = self._encode(
                table,
                "c",
                row["key"],
                None,
                row["after"],
                row.get("lsn", 1 + index),
                row.get("txid", 1),
                row.get("ts_ms", now_ms),
            )
            transactional.produce(
                self.topic(table), key=key_bytes, value=value_bytes, on_delivery=self._on_delivery
            )
        transactional.flush()
        transactional.abort_transaction()
        self._raise_delivery_errors()

    def flush(self) -> None:
        self._kafka().flush(30)
        self._raise_delivery_errors()

    def _raise_delivery_errors(self) -> None:
        if self._errors:
            errors, self._errors = self._errors, []
            raise RuntimeError(f"Kafka delivery failed: {errors[0]} (+{len(errors) - 1} more)")
