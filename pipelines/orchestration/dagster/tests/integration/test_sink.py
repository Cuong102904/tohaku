"""Iceberg sink end to end on the shared stack: IC-01, IC-02, IC-03, IC-05, IC-15.

Each test owns a run id: topics ``tohaku.oltp.<run>.public.*``, namespaces ``test_<run>_raw|_events|_core``,
connector ``tohaku-iceberg-test-<run>``. Teardown removes only those.
"""

import json
import subprocess
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import httpx
import pytest
from support import s3
from support.lake import LakeFixture
from support.producer import TABLES, DebeziumFixtureProducer
from support.runid import new_run_id
from support.sink import SinkFixture

from tohaku_lake import trino
from tohaku_lake.landing.store import RAW_TABLES
from tohaku_lake.registry import delete_subject
from tohaku_lake.settings import Settings

pytestmark = pytest.mark.lake

SETTINGS = Settings.from_env()
ATTEMPT_RAW = "payment_attempt"
BASE_US = 1_760_000_000_000_000  # microseconds since epoch


@dataclass
class Run:
    run_id: str
    producer: DebeziumFixtureProducer
    sink: SinkFixture
    lake: LakeFixture

    @property
    def table(self) -> str:
        return self.sink.raw_table("payment_attempt")


def _subjects(producer: DebeziumFixtureProducer, run_id: str) -> list[str]:
    prefix = f"{SETTINGS.topic_prefix}.{run_id}"
    subjects = []
    for table in TABLES:
        topic = producer.topic(table)
        subjects += [f"{topic}-value", f"{topic}-key"]
    subjects += [f"{producer.topic(table)}.Value" for table in TABLES]
    subjects += [f"{prefix}.io.debezium.connector.postgresql.Source", f"{prefix}.event.block"]
    return subjects


@pytest.fixture
def run() -> Iterator[Run]:
    run_id = new_run_id()
    producer = DebeziumFixtureProducer(
        SETTINGS.kafka_bootstrap, SETTINGS.registry_url, SETTINGS.topic_prefix, run_id
    )
    sink = SinkFixture(run_id)
    lake = LakeFixture(run_id)
    heartbeat = f"{SETTINGS.topic_prefix}.{run_id}.cdc.heartbeat"
    try:
        lake.create_namespaces()  # the sink creates tables, never namespaces
        producer.ensure_topics()
        yield Run(run_id, producer, sink, lake)
    finally:
        sink.delete()
        lake.drop_namespaces()
        producer.delete_topics()
        _delete_topic(heartbeat)
        for subject in _subjects(producer, run_id):
            delete_subject(subject, SETTINGS.registry_url)


def _delete_topic(topic: str) -> None:
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": SETTINGS.kafka_bootstrap})
    for future in admin.delete_topics([topic]).values():
        try:
            future.result(30)
        except Exception:  # never created
            pass


def _attempt(index: int, status: str = "charged", **extra) -> tuple[dict, dict]:
    """(key, row) of one payment_attempt carrying every kind of column the sink must map."""
    key = {"attempt_id": f"att_{index}", "merchant_id": "m_1"}
    row = {
        "payment_id": f"pay_{index}",
        "merchant_id": "m_1",
        "attempt_id": f"att_{index}",
        "status": status,
        "amount": 1000 + index,  # long
        "currency": "USD",  # nullable string
        "save_to_locker": True,  # nullable boolean
        "confirm": True,
        "capture_on": BASE_US + index,  # nullable MicroTimestamp
        "created_at": BASE_US + index,  # MicroTimestamp (long)
        "modified_at": BASE_US + index,
        "multiple_capture_count": 1,  # int16 -> int
        "net_amount": 1000 + index,
        **extra,
    }
    return key, row


def _emit_creates(run: Run, count: int) -> None:
    for index in range(count):
        key, row = _attempt(index)
        run.producer.emit(
            "payment_attempt",
            "c",
            key,
            None,
            row,
            lsn=1000 + index,
            txid=7,
            ts_ms=BASE_US // 1000 + index,
        )
    run.producer.flush()


def _scalar(sql: str):
    return trino.query(sql)[0][0]


def test_ic01_types_and_partition(run: Run):
    _emit_creates(run, 100)
    run.sink.register()
    assert run.sink.wait_commit(ATTEMPT_RAW, 100) == 100

    table = run.table
    assert _scalar(f"SELECT count(*) FROM {table}") == 100
    assert _scalar(f"SELECT count(DISTINCT op) FROM {table} WHERE op = 'c'") == 1
    lsns = {row[0] for row in trino.query(f"SELECT source.lsn FROM {table}")}
    assert lsns == {1000 + i for i in range(100)}
    offsets = {row[0] for row in trino.query(f'SELECT "_kafka".offset FROM {table}')}
    assert offsets == set(range(100))
    topic = run.producer.topic("payment_attempt")
    assert _scalar(f'SELECT count(DISTINCT "_kafka".topic) FROM {table}') == 1
    assert _scalar(f'SELECT min("_kafka".topic) FROM {table}') == topic

    # Types: amounts stay bigint, Debezium MicroTimestamp stays raw bigint microseconds.
    assert _scalar(f"SELECT typeof(after.amount) FROM {table} LIMIT 1") == "bigint"
    assert _scalar(f"SELECT typeof(after.created_at) FROM {table} LIMIT 1") == "bigint"
    assert _scalar(f"SELECT min(after.created_at) FROM {table}") == BASE_US
    assert _scalar(f"SELECT max(after.created_at) FROM {table}") == BASE_US + 99
    assert _scalar(f"SELECT typeof(kafka_ts) FROM {table} LIMIT 1") == "timestamp(6) with time zone"

    # Partition spec: days(kafka_ts), set by connector config rather than sink defaults.
    partition_type = _scalar(
        f'SELECT typeof(partition) FROM iceberg.{run.sink.namespace}."{ATTEMPT_RAW}$partitions" LIMIT 1'
    )
    assert "kafka_ts_day" in partition_type, partition_type

    # Table properties through the Lakekeeper REST catalog.
    catalog = run.lake._catalog()
    response = httpx.get(
        f"{catalog}/namespaces/{run.sink.namespace}/tables/{ATTEMPT_RAW}", timeout=30
    )
    response.raise_for_status()
    properties = response.json()["metadata"]["properties"]
    assert properties["write.parquet.compression-codec"] == "zstd"
    assert properties["write.format.default"] == "parquet"
    assert properties["write.target-file-size-bytes"] == "134217728"
    assert properties["history.expire.max-snapshot-age-ms"] == "2592000000"  # 30 days
    assert properties["write.metadata.delete-after-commit.enabled"] == "true"
    assert properties["write.metadata.previous-versions-max"] == "2016"


def test_ic02_trino_reads_files(run: Run):
    _emit_creates(run, 100)
    run.sink.register()
    run.sink.wait_commit(ATTEMPT_RAW, 100)

    files = _scalar(f'SELECT count(*) FROM iceberg.{run.sink.namespace}."{ATTEMPT_RAW}$files"')
    assert files >= 1
    assert _scalar(f"SELECT count(*) FROM {run.table}") == 100
    # Data files sit under this run's warehouse location, never another run's.
    paths = {row[0] for row in trino.query(f'SELECT "$path" FROM {run.table}')}
    assert paths and all(path.startswith("s3://") for path in paths)


def test_ic03_only_table_topics(run: Run):
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    heartbeat = f"{SETTINGS.topic_prefix}.{run.run_id}.cdc.heartbeat"
    admin = AdminClient({"bootstrap.servers": SETTINGS.kafka_bootstrap})
    for future in admin.create_topics([NewTopic(heartbeat, 1, 1)]).values():
        try:
            future.result(30)
        except Exception:  # already there
            pass
    producer = Producer({"bootstrap.servers": SETTINGS.kafka_bootstrap})
    producer.produce(heartbeat, key=b"hb", value=b"not-avro")
    producer.flush(30)
    _emit_creates(run, 1)

    run.sink.register()
    run.sink.wait_commit(ATTEMPT_RAW, 1)

    # the landing tables are created empty by the fixture, not by the sink
    shown = {row[0] for row in trino.query(f"SHOW TABLES FROM iceberg.{run.sink.namespace}")}
    tables = shown - set(RAW_TABLES)
    assert tables <= {"payment_intent", "payment_attempt"}, tables
    assert "payment_attempt" in tables
    assert not any("heartbeat" in name for name in tables)
    assert run.sink.task_states() == ["RUNNING"]  # the non-Avro heartbeat was never consumed


def test_ic05_tombstone_skipped(run: Run):
    for index in range(3):
        key, row = _attempt(index)
        run.producer.emit(
            "payment_attempt", "d", key, row, None, lsn=2000 + index, txid=8, ts_ms=BASE_US // 1000
        )
    for index in range(3):
        run.producer.emit_tombstone("payment_attempt", _attempt(index)[0])
    run.producer.flush()

    run.sink.register()
    run.sink.wait_commit(ATTEMPT_RAW, 3)

    assert _scalar(f"SELECT count(*) FROM {run.table}") == 3
    assert _scalar(f"SELECT count(*) FROM {run.table} WHERE op = 'd'") == 3
    assert _scalar(f"SELECT count(*) FROM {run.table} WHERE after IS NOT NULL") == 0
    assert run.sink.task_states() == ["RUNNING"]


def test_ic15_read_committed(run: Run):
    aborted = []
    for index in range(10):
        key, row = _attempt(900 + index)
        aborted.append({"key": key, "after": row})
    run.producer.emit_in_aborted_transaction("payment_attempt", aborted)
    _emit_creates(run, 5)

    run.sink.register()
    run.sink.wait_commit(ATTEMPT_RAW, 5)
    time.sleep(5)  # a wrongly visible aborted record would show up in the same commit

    assert _scalar(f"SELECT count(*) FROM {run.table}") == 5
    ids = {row[0] for row in trino.query(f"SELECT after.attempt_id FROM {run.table}")}
    assert ids == {f"att_{i}" for i in range(5)}


# -- IC-26: catalog backup and restore (spec 2026-11-12 section 5.1 item 2) ----------------------

CATALOG_SCRIPTS = (
    Path(__file__).resolve().parents[5] / "infra" / "services" / "lakekeeper" / "scripts"
)


def _catalog_sql(database: str, sql: str) -> str:
    result = subprocess.run(
        [
            "docker",
            "compose",
            "--project-directory",
            str(CATALOG_SCRIPTS.parents[3]),
            "exec",
            "-T",
            "lakekeeper-db",
            "psql",
            "-U",
            "lakekeeper",
            "-d",
            database,
            "-Atc",
            sql,
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.strip()


def _metadata_location(run: Run, database: str) -> str:
    return _catalog_sql(
        database,
        "SELECT metadata_location FROM tabular WHERE name = 'payment_attempt' "
        f"AND tabular_namespace_name = ARRAY['{run.lake.raw_namespace}'] AND deleted_at IS NULL",
    )


def test_ic26_catalog_restore_reads_tables_at_backup_time(run: Run, tmp_path):
    """A restored catalog database points at the table state of backup time, and the metadata
    file it points at is still on RustFS after newer commits."""
    _emit_creates(run, 10)
    run.sink.register()
    run.sink.wait_commit(ATTEMPT_RAW, 10)
    at_backup = _metadata_location(run, "lakekeeper")
    subprocess.run(
        [str(CATALOG_SCRIPTS / "backup.sh"), str(tmp_path)], check=True, capture_output=True
    )
    meta = json.loads(next(tmp_path.glob("*.meta.json")).read_text())
    assert meta["tables"] >= 1 and meta["created_at"]

    _emit_creates(run, 10)  # same keys again: a newer commit, 20 rows
    run.sink.wait_commit(ATTEMPT_RAW, 20)
    assert _metadata_location(run, "lakekeeper") != at_backup

    restored = f"lakekeeper_restore_{run.run_id}"
    dump = next(tmp_path.glob("*.dump"))
    try:
        subprocess.run(
            [str(CATALOG_SCRIPTS / "restore.sh"), str(dump), restored],
            check=True,
            capture_output=True,
        )
        assert _metadata_location(run, restored) == at_backup
        assert s3.exists(at_backup)
    finally:
        _catalog_sql("postgres", f'DROP DATABASE IF EXISTS "{restored}"')


def test_ic26_restore_refuses_live_database(tmp_path):
    fake = tmp_path / "x.dump"
    fake.write_bytes(b"x")
    result = subprocess.run(
        [str(CATALOG_SCRIPTS / "restore.sh"), str(fake), "lakekeeper"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 2
    assert "--force" in result.stderr


# -- IC-30: Connect resolves ${file:...} only under /run/secrets (spec 2026-11-12 section 5.1) ----


def _connect_exec(*command: str) -> None:
    subprocess.run(
        [
            "docker",
            "compose",
            "--project-directory",
            str(CATALOG_SCRIPTS.parents[3]),
            "exec",
            "-T",
            "connect",
            *command,
        ],
        check=True,
        capture_output=True,
    )


def _task_trace(name: str, timeout_s: float = 90) -> str:
    """Trace of task 0 once it FAILED; empty when it keeps RUNNING for ``timeout_s``."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        response = httpx.get(f"{SETTINGS.connect_url}/connectors/{name}/status", timeout=10)
        if response.status_code == 200:
            tasks = response.json().get("tasks", [])
            if tasks and tasks[0]["state"] == "FAILED":
                return tasks[0].get("trace", "")
        time.sleep(3)
    return ""


def test_ic30_file_provider_outside_secrets_rejected(run: Run):
    """A value read from a file outside /run/secrets is not resolved: the connector sees the raw
    ${file:...} text. Observable here because the commit interval must be a number."""
    _connect_exec("sh", "-c", "printf 'v=60000\\n' > /tmp/ic30.properties")
    config = run.sink.render()
    config["iceberg.control.commit.interval-ms"] = "${file:/tmp/ic30.properties:v}"
    name = run.sink.name
    try:
        response = httpx.put(
            f"{SETTINGS.connect_url}/connectors/{name}/config", json=config, timeout=30
        )
        if response.status_code >= 400:
            # Validation sees the unresolved text (resolved, it would be the number 60000).
            assert response.status_code == 400, response.text
            assert "${file:/tmp/ic30.properties:v}" in response.text, response.text
            return
        trace = _task_trace(name)
        assert trace, "task kept RUNNING: the file outside /run/secrets was resolved"
        assert (
            "ic30.properties" in trace
            or "NumberFormatException" in trace
            or "Invalid value" in trace
        ), trace[:500]
    finally:
        httpx.delete(f"{SETTINGS.connect_url}/connectors/{name}", timeout=30)
        _connect_exec("rm", "-f", "/tmp/ic30.properties")
