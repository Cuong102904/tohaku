"""Dagster over the shared lake stack: IC-07, IC-09, IC-11, IC-12, IC-14, IC-17, IC-20, IC-22,
IC-23.

Assets, checks and jobs run in-process (``materialize`` / ``execute_in_process``) with the
``lake`` resource pointed at this run's namespaces ``test_<run_id>_raw|_events|_core``, its topics
and its sink connector; the dagster container is not needed. One run id serves the module (every
sink commit takes a minute), so the tests run in file order and build on the same data. The
multipart case and the poison-pill case have their own run ids and connectors. Set
``TOHAKU_EVIDENCE_DIR`` to keep the replay transcript.

IC-07 (SIGKILL of the shared Connect worker) and IC-12 (restart of the shared Lakekeeper)
interrupt the production sink and Debezium too: they are skipped unless
``TOHAKU_ALLOW_DISRUPTIVE_TESTS=1``. Every other test is self-contained.
"""

import json
import os
import secrets
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import quote

import httpx
import pytest
from dagster import AssetKey, AssetSelection, DagsterInstance, materialize

# Not re-exported at the top level in Dagster 1.13 (pinned): observe a source in-process.
from dagster._core.definitions.observe import observe
from support import s3
from support.disruptive import requires_disruptive
from support.lake import LakeFixture
from support.producer import AVRO_DIR, TABLES, DebeziumFixtureProducer
from support.runid import new_run_id
from support.sink import COMMIT_MS, SinkFixture

from tohaku_lake import kafka_admin, trino
from tohaku_lake.assets_dbt import dbt_resource, lake_dbt
from tohaku_lake.checks import ALL_CHECKS, DUPLICATE_RATE_WARN
from tohaku_lake.maintenance import maintenance
from tohaku_lake.raw_observe import raw_sources
from tohaku_lake.registry import delete_subject
from tohaku_lake.resources import LakeResource
from tohaku_lake.schema_contract import contract_findings
from tohaku_lake.settings import Settings

pytestmark = pytest.mark.lake

SETTINGS = Settings.from_env()
REPO = Path(__file__).resolve().parents[5]
REPLAY = REPO / "pipelines" / "ingestion" / "iceberg-sink" / "scripts" / "replay.sh"
SINK_SECRET = REPO / ".secrets" / "iceberg-sink.properties"
DBT_PROJECT = REPO / "pipelines" / "transform" / "dbt"
DBT_PROFILES = REPO / "pipelines" / "orchestration" / "dagster" / "dbt_profiles"
ATTEMPT = "payment_attempt"
INTENT = "payment_intent"
STG_ATTEMPT = "stg_payment_attempt"
STG_INTENT = "stg_payment_intent"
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
    def resource(self) -> LakeResource:
        return LakeResource(
            trino_url=SETTINGS.trino_url,
            kafka_bootstrap=SETTINGS.kafka_bootstrap,
            topic_prefix=self.sink.topic_prefix,
            sink_connector=self.sink.name,
            schema_prefix=self.lake.prefix,
        )

    @property
    def resources(self) -> dict:
        return {"lake": self.resource, "dbt": dbt_resource()}

    def raw(self, name: str) -> str:
        return f'iceberg.{self.lake.namespaces[0]}."{name}"'

    def events(self, name: str) -> str:
        return f'iceberg.{self.lake.namespaces[1]}."{name}"'

    def core(self, name: str) -> str:
        return f'iceberg.{self.lake.namespaces[2]}."{name}"'

    def count(self, relation: str, where: str = "TRUE") -> int:
        return _scalar(f"SELECT count(*) FROM {relation} WHERE {where}")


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
    ``timestamp_ms`` the Kafka record timestamp (becomes ``kafka_ts``)."""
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


def materialize_lake(world: World) -> None:
    result = materialize([lake_dbt], resources=world.resources, instance=world.instance)
    assert result.success


def _raw_count_or_zero(world: World, table: str) -> int:
    exists = _scalar(
        "SELECT count(*) FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{world.lake.namespaces[0]}' AND table_name = '{table}'"
    )
    return world.count(world.raw(table)) if exists else 0


def _dbt_cli(world: World, *args: str, ci_guards: bool = False, expect_ok: bool = True) -> str:
    """The dbt CLI against this run's namespaces (for what the asset does not do: --full-refresh,
    and the CI-only guards of ``ci_guards``)."""
    with tempfile.TemporaryDirectory() as target:
        result = subprocess.run(
            [
                str(Path(sys.executable).parent / "dbt"),
                *args,
                "--project-dir",
                str(DBT_PROJECT),
                "--profiles-dir",
                str(DBT_PROFILES),
                "--no-partial-parse",
                "--target-path",
                target,
                "--log-path",
                target,
                "--vars",
                json.dumps({"schema_prefix": world.lake.prefix, "ci_guards": ci_guards}),
            ],
            capture_output=True,
            text=True,
            cwd=DBT_PROJECT,
        )
    assert (result.returncode == 0) is expect_ok, (
        f"dbt {args}: exit {result.returncode}\n{result.stdout}\n{result.stderr}"
    )
    return result.stdout


def expire_raw_snapshots(world: World, table: str) -> None:
    """Expire every raw snapshot but the current one (test-only: the maintenance job never goes
    below the 7-day catalog minimum, so the session minimum is lowered here)."""
    trino.execute_all(
        [
            "SET SESSION iceberg.expire_snapshots_min_retention = '0s'",
            f"ALTER TABLE {world.raw(table)} EXECUTE expire_snapshots(retention_threshold => '0s')",
        ]
    )


def run_checks(world: World) -> dict[tuple[str, str], bool]:
    result = materialize(
        [lake_dbt, *ALL_CHECKS],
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
    world.lake.drop_namespaces()
    world.producer.delete_topics()
    for subject in _subjects(world.producer, world.run_id):
        delete_subject(subject, SETTINGS.registry_url)


@pytest.fixture(scope="module")
def world() -> Iterator[World]:
    world = _new_world()
    try:
        world.lake.create_namespaces()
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

    world.sink.wait_commit(ATTEMPT, 1000, timeout_s=600)
    world.sink.wait_commit(INTENT, 3, timeout_s=300)
    time.sleep(COMMIT_S + 15)  # one more commit interval: nothing extra may arrive
    total, offsets = trino.query(
        f'SELECT count(*), count(DISTINCT "_kafka".offset) FROM {world.raw(ATTEMPT)}'
    )[0]
    assert (total, offsets) == (1000, 1000)

    materialize_lake(world)
    assert world.count(world.events(ATTEMPT)) == 1000
    assert world.count(world.events(INTENT)) == 3


# -- IC-11 ----------------------------------------------------------------------------------------


def execute_when_location_free(sql: str, timeout_s: float = 60.0) -> None:
    """Run DDL that creates a table at a path a just-dropped object used.

    Table paths carry no uuid (<namespace>/<table>/), and Lakekeeper deletes the files of a dropped
    table or view from a background queue. Until that finishes it rejects a create at the same path
    with "tabular locations have to be empty"; retry until the queue has caught up.
    """
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            trino.execute(sql)
            return
        except Exception as exc:  # noqa: BLE001 - the Trino client wraps the catalog error
            message = str(exc)
            if "have to be empty" not in message and "Failed to create transaction" not in message:
                raise
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def test_ic11_checks(world: World):
    # Own rows, so the test does not depend on IC-07 (skipped without disruptive tests).
    raw_before = _raw_count_or_zero(world, ATTEMPT)
    intents_before = _raw_count_or_zero(world, INTENT)
    emit_intents(world, "ic11i", 2, lsn_base=8_000)
    emit_attempts(world, "ic11", 10, lsn_base=8_100)
    world.sink.wait_commit(ATTEMPT, raw_before + 10)
    world.sink.wait_commit(INTENT, intents_before + 2)
    materialize_lake(world)

    results = run_checks(world)
    assert len(results) == sum(len(list(c.check_specs)) for c in ALL_CHECKS)
    assert all(results.values()), results

    # core.stg_ is a view, so a duplicate is planted by standing a table of that name in for it.
    stg = world.core(STG_ATTEMPT)
    events = world.events(ATTEMPT)
    trino.execute(f"DROP VIEW {stg}")
    execute_when_location_free(
        f"CREATE TABLE {stg} AS SELECT * FROM {events} "
        f"UNION ALL SELECT * FROM {events} WHERE attempt_id = 'ic11_0'"
    )
    # The uniqueness of stg_ is a CI guard (dbt tests under var ci_guards), not a production check:
    # cdc_dedup makes it true by construction, so only a change of the stg_ definition breaks it.
    out = _dbt_cli(
        world,
        "test",
        "--select",
        STG_ATTEMPT,
        "--exclude",
        "tag:recon",
        ci_guards=True,
        expect_ok=False,
    )
    assert "FAIL 1 unique_stg_payment_attempt" in out, out
    _dbt_cli(
        world,
        "test",
        "--select",
        STG_INTENT,
        "--exclude",
        "tag:recon",
        "assert_source3_dq",
        ci_guards=True,
    )
    assert run_checks(world)[("delete_has_payload", ATTEMPT)] is True

    # Repair: drop the stand-in; the next dbt run recreates the view and the guard passes.
    trino.execute(f"DROP TABLE {stg}")
    materialize_lake(world)
    assert all(run_checks(world).values())
    _dbt_cli(
        world,
        "test",
        "--select",
        STG_ATTEMPT,
        "--exclude",
        "tag:recon",
        "assert_source3_dq",
        ci_guards=True,
    )


# -- IC-09 ----------------------------------------------------------------------------------------


def _files(world: World, layer_index: int, table: str) -> int:
    return _scalar(
        f'SELECT count(*) FROM iceberg.{world.lake.namespaces[layer_index]}."{table}$files"'
    )


def _snapshots(world: World, layer_index: int, table: str) -> int:
    return _scalar(
        f'SELECT count(*) FROM iceberg.{world.lake.namespaces[layer_index]}."{table}$snapshots"'
    )


def test_ic09_optimize_and_expire(world: World):
    expected = world.count(world.raw(INTENT))
    for batch in range(3):  # three sink commits -> at least three new data files
        emit_intents(world, f"ic09b{batch}", 5, lsn_base=30_000 + 100 * batch)
        expected += 5
        world.sink.wait_commit(INTENT, expected)
        materialize_lake(world)  # one events commit per raw commit
    assert _files(world, 0, INTENT) >= 3
    relations = {
        "raw": (world.raw(INTENT), world.raw(ATTEMPT)),
        "events": (world.events(INTENT), world.events(ATTEMPT)),
    }
    counts = {name: world.count(name) for pair in relations.values() for name in pair}
    files_before = {(0, INTENT): _files(world, 0, INTENT), (1, INTENT): _files(world, 1, INTENT)}
    assert files_before[(1, INTENT)] >= 3

    tomorrow = (datetime.now(UTC) + timedelta(days=1)).date().isoformat()
    result = maintenance.execute_in_process(
        run_config={"ops": {"maintenance_tables": {"config": {"before_day": tomorrow}}}},
        resources={"lake": world.resource},
        instance=world.instance,
    )
    assert result.success, failure_text(result)
    assert _retention_observed(world, INTENT) == 168  # watermark is fresh: the catalog minimum
    # One file per day partition after compaction; a run that crosses midnight UTC spans two days.
    raw_days = _scalar(
        f"SELECT count(DISTINCT date(kafka_ts AT TIME ZONE 'UTC')) FROM {world.raw(INTENT)}"
    )
    event_days = _scalar(f"SELECT count(DISTINCT date(source_ts)) FROM {world.events(INTENT)}")
    assert _files(world, 0, INTENT) == raw_days
    assert _files(world, 1, INTENT) == event_days
    assert {name: world.count(name) for name in counts} == counts

    # Compaction wrote "replace" snapshots to raw: the next load reads through them and adds
    # nothing (the rewritten files hold rows events already has); the watermark stays put.
    materialize_lake(world)
    assert {name: world.count(name) for name in counts} == counts

    # The job never goes below the catalog minimum (7 days): a shorter retention is refused by
    # Trino instead of being forced through a session override.
    refused = maintenance.execute_in_process(
        run_config={"ops": {"maintenance_tables": {"config": {"snapshot_retention": "1d"}}}},
        resources={"lake": world.resource},
        instance=world.instance,
        raise_on_error=False,
    )
    assert not refused.success

    # The expire statements themselves (test-only session override) leave one snapshot and
    # every row.
    expire_raw_snapshots(world, INTENT)
    trino.execute_all(
        [
            "SET SESSION iceberg.expire_snapshots_min_retention = '0s'",
            f"ALTER TABLE {world.events(INTENT)} EXECUTE expire_snapshots(retention_threshold => '0s')",
        ]
    )
    assert _snapshots(world, 0, INTENT) == 1
    assert _snapshots(world, 1, INTENT) == 1
    assert {name: world.count(name) for name in counts} == counts

    # The watermark is the snapshot of the newest loaded *row*; compaction's "replace" snapshot
    # adds none, so expiring every older snapshot also drops it. Production keeps 7 days and runs
    # dbt every 10 minutes, so this takes 7 idle days; the failure is loud and --full-refresh
    # (raw keeps everything) restores it.
    _dbt_cli(world, "run", "--select", "events", "--full-refresh")
    materialize_lake(world)
    assert {name: world.count(name) for name in counts} == counts
    assert world.count(world.events(INTENT)) == counts[world.events(INTENT)]


def _retention_observed(world: World, table: str) -> int:
    records = world.instance.fetch_observations(AssetKey(["raw", table]), limit=1).records
    observation = records[0].event_log_entry.asset_observation
    return observation.metadata["expire_retention_hours"].value


# -- IC-24 ----------------------------------------------------------------------------------------


def _watermark(world: World, table: str):
    return _scalar(
        f"SELECT raw_snapshot_id FROM {world.events(table)} ORDER BY raw_committed_at DESC LIMIT 1"
    )


def test_ic24_new_data_after_compaction_loads_incrementally(world: World):
    """table_changes reads through optimize's "replace" snapshots: data committed after a
    compaction is loaded once, without --full-refresh (spec 2026-11-12 section 3.1)."""
    attempts = _raw_count_or_zero(world, ATTEMPT)
    emit_attempts(world, "ic24a", 2, lsn_base=89_000)  # both raw tables exist for dbt
    world.sink.wait_commit(ATTEMPT, attempts + 2)
    expected = _raw_count_or_zero(world, INTENT)
    for batch in range(3):
        emit_intents(world, f"ic24b{batch}", 4, lsn_base=90_000 + 100 * batch)
        expected += 4
        world.sink.wait_commit(INTENT, expected)
        materialize_lake(world)

    tomorrow = (datetime.now(UTC) + timedelta(days=1)).date().isoformat()
    result = maintenance.execute_in_process(
        run_config={"ops": {"maintenance_tables": {"config": {"before_day": tomorrow}}}},
        resources={"lake": world.resource},
        instance=world.instance,
    )
    assert result.success, failure_text(result)
    watermark_before = _watermark(world, INTENT)

    emit_intents(world, "ic24new", 7, lsn_base=91_000)
    world.sink.wait_commit(INTENT, expected + 7)
    materialize_lake(world)

    assert world.count(world.events(INTENT)) == world.count(world.raw(INTENT))
    per_id = trino.query(
        f"SELECT payment_id, count(*) FROM {world.events(INTENT)} "
        "WHERE payment_id LIKE 'ic24new%' GROUP BY 1"
    )
    assert len(per_id) == 7
    assert all(int(n) == 1 for _, n in per_id), per_id
    assert _watermark(world, INTENT) != watermark_before


# -- IC-32 ----------------------------------------------------------------------------------------


def _observed_version(world: World, table: str) -> str:
    result = observe(
        [source for source in raw_sources if source.key == AssetKey(["raw", table])],
        resources=world.resources,
        instance=world.instance,
    )
    assert result.success
    records = world.instance.fetch_observations(AssetKey(["raw", table]), limit=1).records
    return records[0].event_log_entry.asset_observation.tags["dagster/data_version"]


def test_ic32_observation_changes_only_on_data(world: World):
    """dbt is triggered by the data version of raw (spec 2026-11-12 section 4.4b): it moves with
    a sink commit, not with time and not with compaction."""
    first = _observed_version(world, INTENT)
    assert _observed_version(world, INTENT) == first

    before = world.count(world.raw(INTENT))
    emit_intents(world, "ic32", 3, lsn_base=95_000)
    world.sink.wait_commit(INTENT, before + 3)
    after_commit = _observed_version(world, INTENT)
    assert after_commit != first

    tomorrow = (datetime.now(UTC) + timedelta(days=1)).date().isoformat()
    result = maintenance.execute_in_process(
        run_config={"ops": {"maintenance_tables": {"config": {"before_day": tomorrow}}}},
        resources={"lake": world.resource},
        instance=world.instance,
    )
    assert result.success, failure_text(result)
    assert _observed_version(world, INTENT) == after_commit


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
        world.lake.create_namespaces()
        world.producer.ensure_topics()
        world.sink.register()
        yield world
    finally:
        _teardown(world)


def _s3_etag(file_path: str) -> str:
    return s3.etag(file_path)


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
    big.sink.wait_commit(ATTEMPT, events, timeout_s=600)

    files = trino.query(
        "SELECT file_path, file_size_in_bytes, record_count "
        f'FROM iceberg.{big.lake.namespaces[0]}."{ATTEMPT}$files" ORDER BY file_size_in_bytes DESC'
    )
    path, size, records = files[0]
    etag = _s3_etag(path)
    _evidence(
        "ic09-multipart.txt",
        "\n".join(f"{p} {s} bytes {r} records" for p, s, r in files) + f"\nETag {etag}\n",
    )
    assert size > 5 * MB, files
    assert "-" in etag, f"largest file ({size} bytes) was not a multipart upload: ETag {etag}"
    assert big.count(big.raw(ATTEMPT)) == events
    assert sum(row[2] for row in files) == events
    assert _scalar(f"SELECT count(DISTINCT after.attempt_id) FROM {big.raw(ATTEMPT)}") == events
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
    raw_before = world.count(world.raw(ATTEMPT))
    subprocess.run(
        ["docker", "compose", "--profile", "lake", "restart", "lakekeeper"],
        cwd=REPO,
        check=True,
        capture_output=True,
    )
    _lakekeeper_ready()

    emit_attempts(world, "ic12", 20, lsn_base=50_000)
    world.sink.wait_commit(ATTEMPT, raw_before + 20)
    assert world.sink.task_states() == ["RUNNING"]
    tables = {row[0] for row in trino.query(f"SHOW TABLES FROM iceberg.{world.lake.namespaces[0]}")}
    assert {ATTEMPT, INTENT} <= tables
    assert world.count(world.raw(ATTEMPT)) == raw_before + 20
    assert _files(world, 0, ATTEMPT) > 0


# -- IC-14 ----------------------------------------------------------------------------------------


def test_ic14_replay(world: World):
    topic = world.producer.topic("payment_attempt")
    materialize_lake(world)  # bring events up to date first
    raw_before = world.count(world.raw(ATTEMPT))
    events_before = world.count(world.events(ATTEMPT))
    stg_before = world.count(world.core(STG_ATTEMPT))
    end = kafka_admin.end_offsets([topic], SETTINGS.kafka_bootstrap)[(topic, 0)]

    replay = subprocess.run(
        ["bash", str(REPLAY), world.sink.name, topic, "0", "0"],
        capture_output=True,
        text=True,
        env={**os.environ, "CONNECT_URL": SETTINGS.connect_url},
    )
    _evidence("ic14-replay.txt", replay.stdout + replay.stderr)
    assert replay.returncode == 0, replay.stdout + replay.stderr

    world.sink.wait_commit(ATTEMPT, raw_before + end, timeout_s=420)
    assert world.count(world.raw(ATTEMPT)) == raw_before + end

    materialize_lake(world)  # the replay is a new raw commit: events takes it, duplicates and all
    assert world.count(world.events(ATTEMPT)) == events_before + end
    assert world.count(world.core(STG_ATTEMPT)) == stg_before  # stg_ collapses them again
    results = run_checks(world)
    assert results.pop(("duplicate_rate", ATTEMPT)) is False  # the replay is a warning, only
    assert all(results.values()), results


# -- IC-17 ----------------------------------------------------------------------------------------


def test_ic17_duplicate_rate(world: World):
    raw_before = world.count(world.raw(ATTEMPT))
    emit_attempts(world, "ic17", 200, lsn_base=70_000)
    world.sink.wait_commit(ATTEMPT, raw_before + 200)
    emit_attempts(world, "ic17", 200, lsn_base=70_000)  # the same 200 events again
    world.sink.wait_commit(ATTEMPT, raw_before + 400)
    materialize_lake(world)

    events, stg = trino.query(
        f"SELECT (SELECT count(*) FROM {world.events(ATTEMPT)}), "
        f"(SELECT count(*) FROM {world.core(STG_ATTEMPT)})"
    )[0]
    assert world.count(world.events(ATTEMPT), "attempt_id LIKE 'ic17_%'") == 400
    assert world.count(world.core(STG_ATTEMPT), "attempt_id LIKE 'ic17_%'") == 200
    assert (events - stg) / events > DUPLICATE_RATE_WARN

    result = materialize(
        [lake_dbt, *ALL_CHECKS],
        selection=AssetSelection.checks(*ALL_CHECKS),
        resources=world.resources,
        instance=world.instance,
    )
    assert result.success  # a WARN-severity failure does not fail the run
    rate = [
        e
        for e in result.get_asset_check_evaluations()
        if e.asset_check_key.name == "duplicate_rate" and e.asset_key.path[-1] == ATTEMPT
    ]
    assert len(rate) == 1 and rate[0].passed is False
    assert rate[0].severity.value == "WARN"
    assert rate[0].metadata["events_rows"].value == events
    assert rate[0].metadata["stg_rows"].value == stg


# -- IC-20 ----------------------------------------------------------------------------------------


def test_ic20_maintenance_keeps_watermark_manual_expire_breaks_it(world: World):
    materialize_lake(world)  # the watermark is the current raw snapshot
    assert run_checks(world)[("events_watermark_valid", ATTEMPT)] is True

    raw_before = world.count(world.raw(ATTEMPT))
    emit_attempts(world, "ic20", 3, lsn_base=80_000)  # a newer raw snapshot
    world.sink.wait_commit(ATTEMPT, raw_before + 3)

    # The maintenance job expires raw only past the watermark: the check stays green.
    tomorrow = (datetime.now(UTC) + timedelta(days=1)).date().isoformat()
    result = maintenance.execute_in_process(
        run_config={"ops": {"maintenance_tables": {"config": {"before_day": tomorrow}}}},
        resources={"lake": world.resource},
        instance=world.instance,
    )
    assert result.success, failure_text(result)
    assert run_checks(world)[("events_watermark_valid", ATTEMPT)] is True

    expire_raw_snapshots(world, ATTEMPT)  # manual expiry, fixed threshold: watermark is gone

    results = run_checks(world)
    assert results[("events_watermark_valid", ATTEMPT)] is False
    assert results[("events_watermark_valid", INTENT)] is True

    failed = materialize(
        [lake_dbt], resources=world.resources, instance=world.instance, raise_on_error=False
    )
    assert not failed.success
    assert "full-refresh" in failure_text(failed), failure_text(failed)
    assert world.count(world.events(ATTEMPT)) == raw_before  # nothing half-loaded

    # IC-29: with dbt failing, the checks alone (lake_checks_job's selection) still run and
    # report the cause (spec 2026-11-12 section 4.4).
    assert run_checks(world)[("events_watermark_valid", ATTEMPT)] is False

    _dbt_cli(world, "run", "--select", "events", "--full-refresh")
    materialize_lake(world)
    assert world.count(world.events(ATTEMPT)) == raw_before + 3
    assert run_checks(world)[("events_watermark_valid", ATTEMPT)] is True


# -- IC-22 ----------------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def poison() -> Iterator[World]:
    world = _new_world()
    try:
        world.lake.create_namespaces()
        world.producer.ensure_topics()
        world.sink.register()
        yield world
    finally:
        _teardown(world)


def _relax_compatibility(world: World) -> None:
    """NONE compatibility for THIS run's two subjects only (never the global rule)."""
    topic = world.producer.topic("payment_attempt")
    for subject in (f"{topic}.Value", f"{topic}-value"):
        response = httpx.put(
            f"{SETTINGS.registry_url}/apis/ccompat/v7/config/{quote(subject, safe='')}",
            json={"compatibility": "NONE"},
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
            timeout=10,
        )
        response.raise_for_status()


def _wait_task_state(world: World, wanted: str, timeout_s: float = 150) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if wanted in world.sink.task_states():
            return
        time.sleep(3)
    raise TimeoutError(f"sink never reached {wanted}: {world.sink.task_states()}")


def test_ic22_poison_pill_recovery(poison: World, tmp_path):
    """A value the sink cannot convert makes its task FAILED; a restart does not help because
    the record is still the next one. ``replay.sh`` past the bad offset gets the sink going; the
    bad records stay in Kafka and are the only ones missing from raw."""
    topic = poison.producer.topic("payment_attempt")
    emit_attempts(poison, "good", 10, lsn_base=1_000)
    poison.sink.wait_commit(ATTEMPT, 10)

    # long -> string is rejected by the production rule (FULL_TRANSITIVE): relax it for this run.
    _relax_compatibility(poison)
    value = json.loads((AVRO_DIR / "payment_attempt.Value.avsc").read_text())
    next(f for f in value["fields"] if f["name"] == "amount")["type"] = "string"
    poison.producer.evolve_value_schema("payment_attempt", value)
    bad = 5
    emit_attempts(poison, "bad", bad, lsn_base=2_000, extra=lambda _i: {"amount": "not-a-number"})
    _wait_task_state(poison, "FAILED")
    assert poison.count(poison.raw(ATTEMPT)) == 10  # the bad records never reached raw

    end = kafka_admin.end_offsets([topic], SETTINGS.kafka_bootstrap)[(topic, 0)]
    assert end == 10 + bad
    env = {**os.environ, "CONNECT_URL": SETTINGS.connect_url, "QUARANTINE_ROOT": str(tmp_path)}
    # Five records at once: refused without --force, nothing quarantined, connector untouched.
    refused = subprocess.run(
        ["bash", str(REPLAY), poison.sink.name, topic, "0", str(end)],
        capture_output=True,
        text=True,
        env=env,
    )
    assert refused.returncode == 2, refused.stdout + refused.stderr
    assert "--force" in refused.stderr
    assert not list(tmp_path.rglob("*.json"))

    skip = subprocess.run(
        ["bash", str(REPLAY), poison.sink.name, topic, "0", str(end), "--force"],
        capture_output=True,
        text=True,
        env=env,
    )
    assert skip.returncode == 0, skip.stdout + skip.stderr
    assert poison.sink.task_states() == ["RUNNING"]
    # Every skipped record is kept byte for byte (spec 2026-11-12 section 5.1 item 5).
    for skipped in range(10, end):
        meta = tmp_path / topic / f"0-{skipped}.json"
        assert meta.exists(), sorted(p.name for p in tmp_path.rglob("*"))
        assert (tmp_path / topic / f"0-{skipped}.value.bin").stat().st_size > 0

    emit_attempts(poison, "after", 5, lsn_base=3_000, extra=lambda _i: {"amount": "12345"})
    poison.sink.wait_commit(ATTEMPT, 15)
    assert poison.count(poison.raw(ATTEMPT)) == end + 5 - bad  # missing == the bad records


# -- IC-31 ----------------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def contract() -> Iterator[World]:
    world = _new_world()
    try:
        world.lake.create_namespaces()
        world.producer.ensure_topics()
        world.sink.register()
        yield world
    finally:
        _teardown(world)


def _findings(world: World) -> list:
    return contract_findings(world.resource, DBT_PROJECT)["payment_attempt"]


def _value_schema() -> dict:
    return json.loads((AVRO_DIR / "payment_attempt.Value.avsc").read_text())


def test_ic31_source_schema_change(contract: World):
    """A new source column warns and dbt still runs; a retyped or removed mapped column is an
    ERROR and dbt does not run (spec 2026-11-12 section 6.1)."""
    emit_attempts(contract, "base", 3, lsn_base=1_000)
    emit_intents(contract, "base", 1, lsn_base=1_500)
    contract.sink.wait_commit(ATTEMPT, 3)
    contract.sink.wait_commit(INTENT, 1)
    assert _findings(contract) == []
    materialize_lake(contract)

    # (a) a new nullable column: WARN, the load still runs.
    value = _value_schema()
    value["fields"].append({"name": "ic31_new", "type": ["null", "string"], "default": None})
    contract.producer.evolve_value_schema("payment_attempt", value)
    emit_attempts(contract, "new", 2, lsn_base=2_000, extra=lambda _i: {"ic31_new": "x"})
    contract.sink.wait_commit(ATTEMPT, 5)
    findings = _findings(contract)
    assert [(f.severity, f.column) for f in findings] == [("WARN", "ic31_new")], findings
    materialize_lake(contract)
    events_rows = contract.count(contract.events(ATTEMPT))

    # (b) a mapped int column widened to long at the source: ERROR, dbt is blocked.
    _relax_compatibility(contract)
    field = next(f for f in value["fields"] if f["name"] == "multiple_capture_count")
    field["type"] = ["null", "long"]
    contract.producer.evolve_value_schema("payment_attempt", value)
    emit_attempts(contract, "wide", 2, lsn_base=3_000, extra=lambda _i: {"ic31_new": "y"})
    contract.sink.wait_commit(ATTEMPT, 7)
    assert ("ERROR", "multiple_capture_count") in [
        (f.severity, f.column) for f in _findings(contract)
    ]
    blocked = materialize(
        [lake_dbt], resources=contract.resources, instance=contract.instance, raise_on_error=False
    )
    assert not blocked.success
    assert "SchemaContractError" in failure_text(blocked) or "dbt did not run" in failure_text(
        blocked
    )
    assert contract.count(contract.events(ATTEMPT)) == events_rows

    # (c) a mapped column dropped at the source: ERROR as well.
    value["fields"] = [f for f in value["fields"] if f["name"] != "connector"]
    contract.producer.evolve_value_schema("payment_attempt", value)
    assert ("ERROR", "connector") in [(f.severity, f.column) for f in _findings(contract)]


# -- IC-23 ----------------------------------------------------------------------------------------


def test_ic23_delete_file_turns_check_red(world: World):
    """table_changes cannot read a snapshot range that holds delete files, so raw must never get
    row deletes. Last test of the module: it leaves delete files in this run's raw table."""
    materialize_lake(world)
    assert run_checks(world)[("raw_has_no_delete_files", ATTEMPT)] is True

    trino.execute(f"DELETE FROM {world.raw(ATTEMPT)} WHERE after.attempt_id = 'ic17_0'")
    results = run_checks(world)
    assert results[("raw_has_no_delete_files", ATTEMPT)] is False
    assert results[("raw_has_no_delete_files", INTENT)] is True


def test_landing_ingest_asset_materializes_three_files() -> None:
    """Drop 1 STL + 2 reference CSVs into a temp landing dir, materialize landing_ingest with
    LakeResource, and verify raw.landing_file has 3 loaded rows."""
    import csv
    import io

    from tohaku_lake.assets_landing import landing_ingest

    def make_stl(tx_id: str) -> bytes:
        buf = io.StringIO()
        writer = csv.writer(buf, quoting=csv.QUOTE_NONNUMERIC, lineterminator="\n")
        writer.writerow(["RH", "2026-04-01", "ibis", "STL", "002"])
        writer.writerow(["FH", "STL-20260401.01.002.CSV", "01", "2026-04-01"])
        writer.writerow(["SH", "2026-04-01", "01"])
        writer.writerow(
            [
                "CH",
                "transaction_id",
                "invoice_id",
                "paypal_reference_id",
                "paypal_reference_id_type",
                "transaction_event_code",
                "transaction_initiation_date",
                "transaction_completion_date",
                "transaction_debit_or_credit",
                "gross_transaction_amount",
                "gross_transaction_currency",
                "fee_debit_or_credit",
                "fee_amount",
                "fee_currency",
                "custom_field",
                "consumer_id",
                "payment_tracking_id",
                "store_id",
                "bank_reference_id",
                "credit_transactional_fee",
                "credit_promotional_fee",
                "credit_term",
            ]
        )
        writer.writerow(
            [
                "SB",
                tx_id,
                "",
                "",
                "",
                "I0001",
                "2026-03-29T03:00:00Z",
                "2026-03-29T03:00:00Z",
                "CR",
                "10000",
                "VND",
                "DR",
                "200",
                "VND",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
            ]
        )
        writer.writerow(["SF", 10000, 0, 200])
        writer.writerow(["SC", 1])
        writer.writerow(["RF", 10000, 0, 200])
        writer.writerow(["RC", 1])
        writer.writerow(["FF", 1])
        return buf.getvalue().encode("utf-8")

    fixture = LakeFixture(new_run_id())
    fixture.create_namespaces()
    try:
        with tempfile.TemporaryDirectory() as tmpdir:
            landing = Path(tmpdir)
            for rel, payload, ts in [
                (
                    Path("ibis/STL-20260401.01.002.CSV"),
                    make_stl("tx_dagster_int_1"),
                    datetime(2026, 4, 1, 23, 0, tzinfo=UTC).timestamp(),
                ),
                (
                    Path("reference/connector_cost/connector_cost_20260401.csv"),
                    (
                        b"connector,card_scheme,region_type,card_funding,pricing_model,expected_fee_pct,interchange_pct,scheme_fee_pct,markup_pct,"
                        b"expected_fixed_fee_minor,fx_fee_pct,chargeback_fee_minor,currency,settlement_delay_days,new_merchant_delay_days,day_cutoff_tz,effective_from,"
                        b"effective_to,data_origin\n"
                        b"ibis,Visa,,,BLENDED,1.8500,,,,0,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-01-01,,reference_pattern\n"
                    ),
                    datetime(2026, 4, 1, 23, 1, tzinfo=UTC).timestamp(),
                ),
                (
                    Path("reference/business_calendar/business_calendar_20260401.csv"),
                    (
                        b"date,is_business_day,holiday_name,data_origin\n"
                        b"2026-04-30,false,Reunification Day,simulated\n"
                    ),
                    datetime(2026, 4, 1, 23, 2, tzinfo=UTC).timestamp(),
                ),
            ]:
                p = landing / rel
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_bytes(payload)
                os.utime(p, (ts, ts))

            lake_res = LakeResource.from_settings(SETTINGS, schema_prefix=fixture.prefix)
            lake_res = LakeResource(
                trino_url=lake_res.trino_url,
                kafka_bootstrap=lake_res.kafka_bootstrap,
                topic_prefix=lake_res.topic_prefix,
                sink_connector=lake_res.sink_connector,
                schema_prefix=fixture.prefix,
                landing_dir=str(landing),
                lakekeeper_url=lake_res.lakekeeper_url,
                warehouse=lake_res.warehouse,
            )
            with DagsterInstance.ephemeral() as instance:
                result = materialize(
                    [landing_ingest],
                    resources={"lake": lake_res},
                    instance=instance,
                )
                assert result.success

            rows = trino.query(
                f'SELECT file_name, status FROM iceberg.{fixture.raw_namespace}."landing_file" '
                "ORDER BY delivered_at, file_name",
                SETTINGS.trino_url,
            )
            assert len(rows) == 3
            assert all(status == "loaded" for _, status in rows)
    finally:
        fixture.drop_namespaces()
