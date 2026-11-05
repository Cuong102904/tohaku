"""Dagster over the shared lake stack: IC-07, IC-09, IC-11, IC-12, IC-14 and the two
review-focus cases (late sink commit, raw retention while dbt is stale).

Assets, checks and jobs run in-process (``materialize`` / ``execute_in_process``) with the
``lake`` resource pointed at this run's namespace ``test_<run_id>``, its topics and its sink
connector; the dagster container is not needed. One run id serves the module (every sink commit
takes a minute), so the tests run in file order and build on the same data. The multipart case
has its own run id and connector. Set ``TOHAKU_EVIDENCE_DIR`` to keep the replay transcript.

IC-07 (SIGKILL of the shared Connect worker) and IC-12 (restart of the shared Lakekeeper)
interrupt the production sink and Debezium too: they are skipped unless
``TOHAKU_ALLOW_DISRUPTIVE_TESTS=1``. Every other test is self-contained.
"""

import os
import secrets
import subprocess
import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from dagster import AssetSelection, DagsterInstance, RunRequest, materialize
from support.disruptive import requires_disruptive
from support.lake import LakeFixture
from support.producer import TABLES, DebeziumFixtureProducer
from support.runid import new_run_id
from support.sink import COMMIT_MS, SinkFixture

from tohaku_lake import kafka_admin, trino
from tohaku_lake.assets_dbt import (
    RANGE_END_TAG,
    RANGE_START_TAG,
    bronze_dbt,
    dbt_resource,
    evaluate_bronze_schedule,
)
from tohaku_lake.checks import ALL_CHECKS
from tohaku_lake.maintenance import expire, optimize_bronze, optimize_raw, raw_retention_cutoff
from tohaku_lake.registry import delete_subject
from tohaku_lake.resources import LakeResource
from tohaku_lake.settings import Settings

pytestmark = pytest.mark.lake

SETTINGS = Settings.from_env()
REPO = Path(__file__).resolve().parents[5]
REPLAY = REPO / "pipelines" / "ingestion" / "iceberg-sink" / "scripts" / "replay.sh"
SINK_SECRET = REPO / ".secrets" / "iceberg-sink.properties"
ATTEMPT_RAW = "cdc_payment_attempt_raw"
INTENT_RAW = "cdc_payment_intent_raw"
ATTEMPT = "cdc_payment_attempt"
INTENT = "cdc_payment_intent"
ALL_TABLES = (ATTEMPT_RAW, INTENT_RAW, ATTEMPT, INTENT)
COMMIT_S = COMMIT_MS / 1000
MB = 1024 * 1024


@dataclass
class World:
    run_id: str
    producer: DebeziumFixtureProducer
    sink: SinkFixture
    lake: LakeFixture
    instance: DagsterInstance

    @property
    def namespace(self) -> str:
        return self.sink.namespace

    @property
    def resource(self) -> LakeResource:
        return LakeResource(
            trino_url=SETTINGS.trino_url,
            kafka_bootstrap=SETTINGS.kafka_bootstrap,
            topic_prefix=self.sink.topic_prefix,
            sink_connector=self.sink.name,
            schema_name=self.namespace,
        )

    @property
    def resources(self) -> dict:
        return {"lake": self.resource, "dbt": dbt_resource()}

    def table(self, name: str) -> str:
        return f'iceberg.{self.namespace}."{name}"'

    def count(self, name: str, where: str = "TRUE") -> int:
        return _scalar(f"SELECT count(*) FROM {self.table(name)} WHERE {where}")


def _scalar(sql: str):
    return trino.query(sql)[0][0]


def _subjects(producer: DebeziumFixtureProducer, run_id: str) -> list[str]:
    prefix = f"{SETTINGS.topic_prefix}.{run_id}"
    subjects = []
    for table in TABLES:
        topic = producer.topic(table)
        subjects += [f"{topic}-value", f"{topic}-key", f"{topic}.Value"]
    subjects += [f"{prefix}.io.debezium.connector.postgresql.Source", f"{prefix}.event.block"]
    return subjects


def _now_ms() -> int:
    return int(time.time() * 1000)


def _attempt(attempt_id: str, created_us: int, extra: dict | None = None) -> tuple[dict, dict]:
    key = {"attempt_id": attempt_id, "merchant_id": "m_1"}
    row = {
        "payment_id": f"pay_{attempt_id}",
        "merchant_id": "m_1",
        "attempt_id": attempt_id,
        "status": "started",
        "amount": 1000,
        "currency": "USD",
        "save_to_locker": True,
        "confirm": True,
        "created_at": created_us,
        "modified_at": created_us,
        "multiple_capture_count": 1,
        "net_amount": 1000,
        **(extra or {}),
    }
    return key, row


def emit_attempts(
    world: World,
    prefix: str,
    count: int,
    lsn_base: int,
    ts_ms: int | None = None,
    timestamp_ms: int | None = None,
    extra=None,
) -> None:
    """``count`` create events ``<prefix>_<i>``; ``ts_ms`` is the business time (source.ts_ms),
    ``timestamp_ms`` the Kafka record timestamp (becomes ``received_at``)."""
    ts_ms = ts_ms or _now_ms()
    for index in range(count):
        key, row = _attempt(f"{prefix}_{index}", ts_ms * 1000, extra(index) if extra else None)
        world.producer.emit(
            "payment_attempt",
            "c",
            key,
            None,
            row,
            lsn=lsn_base + index,
            txid=11,
            ts_ms=ts_ms,
            timestamp_ms=timestamp_ms,
        )
    world.producer.flush()


def emit_intents(world: World, prefix: str, count: int, lsn_base: int) -> None:
    ts_ms = _now_ms()
    for index in range(count):
        payment_id = f"{prefix}_{index}"
        key = {"payment_id": payment_id, "merchant_id": "m_1"}
        row = {
            "payment_id": payment_id,
            "merchant_id": "m_1",
            "status": "requires_confirmation",
            "amount": 500,
            "created_at": ts_ms * 1000,
            "modified_at": ts_ms * 1000,
        }
        world.producer.emit(
            "payment_intent", "c", key, None, row, lsn=lsn_base + index, txid=12, ts_ms=ts_ms
        )
    world.producer.flush()


def materialize_day(world: World, day: date) -> None:
    result = materialize(
        [bronze_dbt],
        partition_key=day.isoformat(),
        resources=world.resources,
        instance=world.instance,
    )
    assert result.success


def _count_or_zero(world: World, table: str) -> int:
    exists = _scalar(
        "SELECT count(*) FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{world.namespace}' AND table_name = '{table}'"
    )
    return world.count(table) if exists else 0


def received_days(world: World, table: str) -> list[date]:
    rows = trino.query(
        f"SELECT DISTINCT CAST(at_timezone(received_at, 'UTC') AS date) FROM {world.table(table)}"
    )
    return sorted(row[0] for row in rows)


def run_checks(world: World) -> dict[tuple[str, str], bool]:
    result = materialize(
        [bronze_dbt, *ALL_CHECKS],
        selection=AssetSelection.checks(*ALL_CHECKS),
        resources=world.resources,
        instance=world.instance,
    )
    assert result.success
    return {
        (e.asset_check_key.name, e.asset_key.path[-1]): e.passed
        for e in result.get_asset_check_evaluations()
    }


def failure_text(result) -> str:
    """Every message of the step failures, including chained causes."""
    texts = []
    for event in result.all_events:
        if not event.is_step_failure:
            continue
        error = event.step_failure_data.error
        while error is not None:
            texts.append(error.message)
            error = error.cause
    return "\n".join(texts)


def run_expire(world: World, **config):
    return expire.execute_in_process(
        run_config={"ops": {"expire_tables": {"config": config}}},
        resources={"lake": world.resource},
        instance=world.instance,
        raise_on_error=False,
    )


def _evidence(name: str, text: str) -> None:
    directory = os.environ.get("TOHAKU_EVIDENCE_DIR")
    if directory:
        Path(directory).mkdir(parents=True, exist_ok=True)
        (Path(directory) / name).write_text(text)


def _new_world(overrides: dict | None = None) -> World:
    run_id = new_run_id()
    producer = DebeziumFixtureProducer(
        SETTINGS.kafka_bootstrap, SETTINGS.registry_url, SETTINGS.topic_prefix, run_id
    )
    return World(
        run_id,
        producer,
        SinkFixture(run_id, overrides=overrides),
        LakeFixture(run_id),
        DagsterInstance.ephemeral(),
    )


def _teardown(world: World) -> None:
    world.sink.delete()
    world.lake.drop_namespace()
    world.producer.delete_topics()
    for subject in _subjects(world.producer, world.run_id):
        delete_subject(subject, SETTINGS.registry_url)


@pytest.fixture(scope="module")
def world() -> Iterator[World]:
    world = _new_world()
    try:
        world.lake.create_namespace()
        world.producer.ensure_topics()
        world.sink.register()
        yield world
    finally:
        _teardown(world)


# -- IC-07 ----------------------------------------------------------------------------------------


@requires_disruptive
def test_ic07_restart_no_loss(world: World):
    emit_intents(world, "ic07i", 3, lsn_base=9_000)
    emit_attempts(world, "ic07", 1000, lsn_base=10_000)
    time.sleep(2)  # the sink has read the batch but not committed it
    world.sink.kill_connect_task()

    world.sink.wait_commit(ATTEMPT_RAW, 1000, timeout_s=600)
    world.sink.wait_commit(INTENT_RAW, 3, timeout_s=300)
    time.sleep(COMMIT_S + 15)  # one more commit interval: nothing extra may arrive
    total, offsets = trino.query(
        f'SELECT count(*), count(DISTINCT "_kafka".offset) FROM {world.table(ATTEMPT_RAW)}'
    )[0]
    assert (total, offsets) == (1000, 1000)

    materialize_day(world, datetime.now(UTC).date())
    assert world.count(ATTEMPT) == 1000
    assert world.count(INTENT) == 3


# -- IC-11 ----------------------------------------------------------------------------------------


def test_ic11_checks(world: World):
    # Own rows, so the test does not depend on IC-07 (skipped without disruptive tests).
    raw_before = _count_or_zero(world, ATTEMPT_RAW)
    intents_before = _count_or_zero(world, INTENT_RAW)
    emit_intents(world, "ic11i", 2, lsn_base=8_000)
    emit_attempts(world, "ic11", 10, lsn_base=8_100)
    world.sink.wait_commit(ATTEMPT_RAW, raw_before + 10)
    world.sink.wait_commit(INTENT_RAW, intents_before + 2)
    materialize_day(world, datetime.now(UTC).date())
    clean = world.count(ATTEMPT)

    results = run_checks(world)
    assert len(results) == 10  # 5 checks x 2 assets
    assert all(results.values()), results

    cdc = world.table(ATTEMPT)
    trino.execute(f"INSERT INTO {cdc} SELECT * FROM {cdc} WHERE attempt_id = 'ic11_0'")
    assert world.count(ATTEMPT) == clean + 1
    results = run_checks(world)
    assert results[("no_duplicate_key", ATTEMPT)] is False
    assert results[("no_duplicate_key", INTENT)] is True
    assert results[("delete_has_payload", ATTEMPT)] is True

    # Repair: drop both copies; the next partition run re-inserts the row from _raw once.
    trino.execute(f"DELETE FROM {cdc} WHERE attempt_id = 'ic11_0'")
    materialize_day(world, datetime.now(UTC).date())
    assert world.count(ATTEMPT) == clean
    assert all(run_checks(world).values())


# -- Review focus 3 -------------------------------------------------------------------------------


def test_late_commit_not_dropped(world: World):
    """A row whose received_at (Kafka record timestamp) is two days ago, older than the bare dbt
    watermark max(received_at) - 1 h, committed by the sink only now: the scheduled run (one
    ranged run over the last three days, exactly what bronze_dbt_schedule requests) loads it,
    and raw_unloaded flags it until then. Also runs on its own: it emits its own baseline rows."""
    now = datetime.now(UTC)
    raw_before = _count_or_zero(world, ATTEMPT_RAW)
    intents_before = _count_or_zero(world, INTENT_RAW)

    emit_intents(world, "latei", 2, lsn_base=22_000)  # dbt builds both models
    emit_attempts(world, "latebase", 1, lsn_base=23_000)  # received now: sets the watermark
    # (a) business time ten days old, received now
    old_business = now - timedelta(days=10)
    emit_attempts(world, "lateold", 5, lsn_base=20_000, ts_ms=int(old_business.timestamp() * 1000))
    # (b) received two days ago 12:00 UTC (record timestamp), committed now
    two_days_ago = now.date() - timedelta(days=2)
    late_received = datetime(
        two_days_ago.year, two_days_ago.month, two_days_ago.day, 12, tzinfo=UTC
    )
    late_ms = int(late_received.timestamp() * 1000)
    emit_attempts(world, "laterecv", 5, lsn_base=21_000, ts_ms=late_ms, timestamp_ms=late_ms)
    world.sink.wait_commit(ATTEMPT_RAW, raw_before + 11)
    world.sink.wait_commit(INTENT_RAW, intents_before + 2)

    # The sink's received_at is the record timestamp, so (b) really is "late".
    received = _scalar(
        f"SELECT max(received_at) FROM {world.table(ATTEMPT_RAW)} "
        "WHERE after.attempt_id LIKE 'laterecv_%'"
    )
    assert received == late_received
    # Not loaded yet: raw_unloaded reports it (the other rows are younger than its 1 h grace).
    unloaded = run_checks(world)
    assert unloaded[("raw_unloaded", ATTEMPT)] is False
    assert unloaded[("raw_unloaded", INTENT)] is True

    request = evaluate_bronze_schedule(world.instance, datetime.now(UTC))
    assert isinstance(request, RunRequest), request
    assert request.tags[RANGE_START_TAG] == two_days_ago.isoformat()
    assert request.tags[RANGE_END_TAG] == now.date().isoformat()
    result = materialize(
        [bronze_dbt], tags=request.tags, resources=world.resources, instance=world.instance
    )
    assert result.success

    clean_max = _scalar(f"SELECT max(received_at) FROM {world.table(ATTEMPT)}")
    assert received < clean_max - timedelta(hours=1)  # the bare watermark would miss it
    assert world.count(ATTEMPT, "attempt_id LIKE 'lateold_%'") == 5
    assert world.count(ATTEMPT, "attempt_id LIKE 'laterecv_%'") == 5
    assert world.count(INTENT, "payment_id LIKE 'latei_%'") == 2
    oldest = _scalar(f"SELECT min(source_ts_ms) FROM {world.table(ATTEMPT)}")
    assert oldest.date() == old_business.date()
    assert run_checks(world)[("raw_unloaded", ATTEMPT)] is True


# -- IC-09 ----------------------------------------------------------------------------------------


def _files(world: World, table: str) -> int:
    return _scalar(f'SELECT count(*) FROM iceberg.{world.namespace}."{table}$files"')


def _snapshots(world: World, table: str) -> int:
    return _scalar(f'SELECT count(*) FROM iceberg.{world.namespace}."{table}$snapshots"')


def test_ic09_optimize_and_expire(world: World):
    expected = world.count(INTENT_RAW)
    for batch in range(3):  # three sink commits -> at least three new data files
        emit_intents(world, f"ic09b{batch}", 5, lsn_base=30_000 + 100 * batch)
        expected += 5
        world.sink.wait_commit(INTENT_RAW, expected)
    assert _files(world, INTENT_RAW) >= 3
    materialize_day(world, datetime.now(UTC).date())
    counts = {table: world.count(table) for table in ALL_TABLES}
    files_before = {table: _files(world, table) for table in ALL_TABLES}

    tomorrow = (datetime.now(UTC) + timedelta(days=1)).date().isoformat()
    for job in (optimize_raw, optimize_bronze):
        op_name = job.graph.node_defs[0].name
        result = job.execute_in_process(
            run_config={"ops": {op_name: {"config": {"before_day": tomorrow}}}},
            resources={"lake": world.resource},
            instance=world.instance,
        )
        assert result.success
    assert _files(world, INTENT_RAW) == 1  # one received day, one file
    assert _files(world, ATTEMPT_RAW) == len(received_days(world, ATTEMPT_RAW))
    for table in ALL_TABLES:
        assert _files(world, table) <= files_before[table], table
    assert {table: world.count(table) for table in ALL_TABLES} == counts

    result = run_expire(world, raw_snapshot_retention="0s", bronze_snapshot_retention="0s")
    assert result.success, failure_text(result)
    for table in ALL_TABLES:
        assert _snapshots(world, table) == 1, table
    assert {table: world.count(table) for table in ALL_TABLES} == counts


@pytest.fixture(scope="module")
def big() -> Iterator[World]:
    """Own run id and connector with 5 MB S3 multipart parts (threshold 1.0): every data file
    above 5 MB is uploaded in parts. The Iceberg default part size is 32 MB."""
    world = _new_world(
        overrides={
            "iceberg.catalog.s3.multipart.part-size-bytes": str(5 * MB),
            "iceberg.catalog.s3.multipart.threshold": "1.0",
        }
    )
    try:
        world.lake.create_namespace()
        world.producer.ensure_topics()
        world.sink.register()
        yield world
    finally:
        _teardown(world)


def _sink_keys() -> tuple[str, str]:
    values = dict(
        line.split("=", 1) for line in SINK_SECRET.read_text().splitlines() if "=" in line
    )
    return values["access-key"].strip(), values["secret-key"].strip()


def _s3_etag(file_path: str) -> str:
    """ETag of an object on RustFS (SigV4 HEAD; the credential goes through curl's stdin)."""
    bucket_key = file_path.removeprefix("s3://")
    access, secret = _sink_keys()
    port = os.environ.get("TOHAKU_RUSTFS_PORT", "19000")
    result = subprocess.run(
        [
            "curl",
            "-sS",
            "-I",
            "--aws-sigv4",
            "aws:amz:us-east-1:s3",
            "-K",
            "-",
            f"http://127.0.0.1:{port}/{bucket_key}",
        ],
        input=f'user = "{access}:{secret}"\n',
        capture_output=True,
        text=True,
        check=True,
    )
    for line in result.stdout.splitlines():
        if line.lower().startswith("etag:"):
            return line.split(":", 1)[1].strip().strip('"')
    raise AssertionError(f"no ETag in HEAD answer: {result.stdout.splitlines()[:1]}")


def test_ic09_multipart_large_file(big: World):
    events = 60_000

    def payload(_index: int) -> dict:
        # Random hex does not compress much, so the Parquet file really grows past 5 MB.
        return {
            column: secrets.token_hex(32)
            for column in (
                "connector_transaction_id",
                "payment_method_id",
                "mandate_id",
                "fingerprint_id",
                "charge_id",
                "network_transaction_id",
            )
        }

    emit_attempts(big, "mp", events, lsn_base=1_000_000, extra=payload)
    big.sink.wait_commit(ATTEMPT_RAW, events, timeout_s=600)

    files = trino.query(
        "SELECT file_path, file_size_in_bytes, record_count "
        f'FROM iceberg.{big.namespace}."{ATTEMPT_RAW}$files" ORDER BY file_size_in_bytes DESC'
    )
    path, size, records = files[0]
    etag = _s3_etag(path)
    _evidence(
        "ic09-multipart.txt",
        "\n".join(f"{p} {s} bytes {r} records" for p, s, r in files) + f"\nETag {etag}\n",
    )
    assert size > 5 * MB, files
    assert "-" in etag, f"largest file ({size} bytes) was not a multipart upload: ETag {etag}"
    assert big.count(ATTEMPT_RAW) == events
    assert sum(row[2] for row in files) == events
    assert (
        _scalar(f"SELECT count(DISTINCT after.attempt_id) FROM {big.table(ATTEMPT_RAW)}") == events
    )
    assert records > 0


# -- IC-12 ----------------------------------------------------------------------------------------


def _lakekeeper_ready(timeout_s: float = 120) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"{SETTINGS.lakekeeper_url}/health", timeout=5).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(2)
    raise TimeoutError("Lakekeeper did not come back")


@requires_disruptive
def test_ic12_lakekeeper_restart(world: World):
    raw_before = world.count(ATTEMPT_RAW)
    subprocess.run(
        ["docker", "compose", "--profile", "lake", "restart", "lakekeeper"],
        cwd=REPO,
        check=True,
        capture_output=True,
    )
    _lakekeeper_ready()

    emit_attempts(world, "ic12", 20, lsn_base=50_000)
    world.sink.wait_commit(ATTEMPT_RAW, raw_before + 20)
    assert world.sink.task_states() == ["RUNNING"]
    tables = {row[0] for row in trino.query(f"SHOW TABLES FROM iceberg.{world.namespace}")}
    assert set(ALL_TABLES) <= tables
    assert world.count(ATTEMPT_RAW) == raw_before + 20
    assert _scalar(f'SELECT count(*) FROM iceberg.{world.namespace}."{ATTEMPT_RAW}$files"') > 0


# -- IC-14 ----------------------------------------------------------------------------------------


def test_ic14_replay(world: World):
    topic = world.producer.topic("payment_attempt")
    for day in received_days(world, ATTEMPT_RAW):  # bring cdc_ up to date first
        materialize_day(world, day)
    raw_before = world.count(ATTEMPT_RAW)
    clean_before = world.count(ATTEMPT)
    end = kafka_admin.end_offsets([topic], SETTINGS.kafka_bootstrap)[(topic, 0)]

    replay = subprocess.run(
        ["bash", str(REPLAY), world.sink.name, topic, "0", "0"],
        capture_output=True,
        text=True,
        env={**os.environ, "CONNECT_URL": SETTINGS.connect_url},
    )
    _evidence("ic14-replay.txt", replay.stdout + replay.stderr)
    assert replay.returncode == 0, replay.stdout + replay.stderr

    world.sink.wait_commit(ATTEMPT_RAW, raw_before + end, timeout_s=420)
    assert world.count(ATTEMPT_RAW) == raw_before + end

    for day in received_days(world, ATTEMPT_RAW):  # replays keep their received_at day
        materialize_day(world, day)
    assert world.count(ATTEMPT) == clean_before
    assert all(run_checks(world).values())


# -- Review focus 4 -------------------------------------------------------------------------------


def test_raw_retention_blocked_when_dbt_stale(world: World):
    now = datetime.now(UTC)
    old = now - timedelta(days=4)
    old_ms = int(old.timestamp() * 1000)
    raw_before = world.count(ATTEMPT_RAW)
    emit_attempts(world, "stale", 20, lsn_base=60_000, ts_ms=old_ms, timestamp_ms=old_ms)
    world.sink.wait_commit(ATTEMPT_RAW, raw_before + 20)
    cutoff = raw_retention_cutoff(now)
    doomed = world.count(
        ATTEMPT_RAW, f"received_at < from_iso8601_timestamp('{cutoff.isoformat()}')"
    )
    assert doomed == 20
    # Outside the 3 scheduled days: only the raw_unloaded check sees them.
    assert run_checks(world)[("raw_unloaded", ATTEMPT)] is False

    # dbt last succeeded five days ago: those rows were never loaded -> refuse, delete nothing
    result = run_expire(world, last_dbt_success=(now - timedelta(days=5)).isoformat())
    assert not result.success
    message = failure_text(result)
    assert "refusing to delete old rows of cdc_payment_attempt_raw" in message, message
    assert world.count(ATTEMPT_RAW) == raw_before + 20

    # dbt ran recently, but never for the day those rows were received -> still refuse
    result = run_expire(world, last_dbt_success=now.isoformat())
    assert not result.success
    assert "20 row(s) are not in cdc_payment_attempt" in failure_text(result)
    assert world.count(ATTEMPT_RAW) == raw_before + 20

    # Backfill that day; the default (no override) reads the last success from the instance.
    materialize_day(world, old.date())
    assert world.count(ATTEMPT, "attempt_id LIKE 'stale_%'") == 20
    result = run_expire(world)
    assert result.success, failure_text(result)
    assert world.count(ATTEMPT_RAW, "after.attempt_id LIKE 'stale_%'") == 0
    assert world.count(ATTEMPT_RAW) == raw_before
    assert world.count(ATTEMPT, "attempt_id LIKE 'stale_%'") == 20
