"""dbt events on the shared stack: IC-04, IC-06, IC-08, IC-10, IC-16, IC-18..IC-21.

One run id (topics, namespaces ``test_<run>_raw|_events|_core``, sink connector) serves the whole
module, because every sink commit takes a minute. Tests run in file order and build on the same
data:

  1. fixture: 100 payment_attempt events (90 c, 5 u, 5 d), two snapshot rows sharing an
     attempt_id and an lsn (different merchants), three payment_intent events; sink commit;
     ``dbt build`` -> first (full) load
  2. IC-19 runs dbt again with no new raw snapshot; IC-08 compares a ``--full-refresh`` with the
     incremental table; IC-18 and IC-20 add commits (late, then expiring the watermark)
  3. IC-16 swaps the type map and restores it; IC-21 evolves the source schema (it adds a
     column that a plain full refresh would drop); IC-06 replays events and builds ``core``
"""

import hashlib
import json
import shutil
import subprocess
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlparse

import pytest
import yaml
from support.lake import LakeFixture
from support.producer import AVRO_DIR, TABLES, DebeziumFixtureProducer
from support.runid import new_run_id
from support.sink import SinkFixture

from tohaku_lake import trino
from tohaku_lake.registry import delete_subject
from tohaku_lake.settings import Settings

pytestmark = pytest.mark.lake

SETTINGS = Settings.from_env()
REPO = Path(__file__).resolve().parents[5]
DBT_PROJECT = REPO / "pipelines" / "transform" / "dbt"
POLICY = REPO / "pipelines" / "ingestion" / "debezium" / "connectors" / "column-policy.yaml"
ATTEMPT_RAW = "payment_attempt"
INTENT_RAW = "payment_intent"
BASE_US = 1_760_000_000_000_000  # microseconds since epoch
BASE_TIME = datetime.fromtimestamp(BASE_US / 1_000_000, UTC).replace(tzinfo=None)
CREATES, UPDATES, DELETES = 90, 5, 5  # 100 events on att_0 .. att_89 (+ updates/deletes of some)
# Per-load stamps: a full refresh restamps every row, the event itself is unchanged.
EXCLUDED_FROM_HASH = {"events_loaded_at", "raw_snapshot_id", "raw_committed_at"}


@dataclass
class World:
    run_id: str
    producer: DebeziumFixtureProducer
    sink: SinkFixture
    lake: LakeFixture
    profiles_dir: Path
    target_dir: Path

    @property
    def raw_namespace(self) -> str:
        return self.lake.namespaces[0]

    @property
    def events_namespace(self) -> str:
        return self.lake.namespaces[1]

    def raw(self, name: str) -> str:
        return f'iceberg.{self.raw_namespace}."{name}"'

    def events(self, name: str) -> str:
        return f'iceberg.{self.events_namespace}."{name}"'

    def dbt(
        self,
        *args: str,
        variables: dict | None = None,
        project: Path = DBT_PROJECT,
        check: bool = True,
    ) -> str:
        """Run dbt against this run's namespaces; fail with its output on a non-zero exit
        (``check=False``: return stdout and stderr for the caller to inspect)."""
        command = [
            str(Path(sys.executable).parent / "dbt"),
            *args,
            "--project-dir",
            str(project),
            "--profiles-dir",
            str(self.profiles_dir),
            # Several project copies share this target path (IC-16, IC-21): partial parsing would
            # reuse the manifest of another copy and compile the wrong type map.
            "--no-partial-parse",
            "--target-path",
            str(self.target_dir),
            "--log-path",
            str(self.target_dir / "logs"),
            "--vars",
            # ci_guards: the CI-only dbt tests (uniqueness of core.stg_) run in every test here.
            json.dumps({"schema_prefix": self.lake.prefix, "ci_guards": True, **(variables or {})}),
        ]
        result = subprocess.run(command, capture_output=True, text=True, cwd=project)
        output = f"{result.stdout}\n{result.stderr}"
        if check:
            assert result.returncode == 0, f"dbt {args} failed:\n{output}"
        return output


def _subjects(producer: DebeziumFixtureProducer, run_id: str) -> list[str]:
    prefix = f"{SETTINGS.topic_prefix}.{run_id}"
    subjects = []
    for table in TABLES:
        topic = producer.topic(table)
        subjects += [f"{topic}-value", f"{topic}-key", f"{topic}.Value"]
    subjects += [f"{prefix}.io.debezium.connector.postgresql.Source", f"{prefix}.event.block"]
    return subjects


def _write_profile(directory: Path) -> None:
    url = urlparse(SETTINGS.trino_url)
    profile = {
        "tohaku": {
            "target": "local",
            "outputs": {
                "local": {
                    "type": "trino",
                    "method": "none",
                    "user": "tohaku-dbt-test",
                    "host": url.hostname,
                    "port": url.port,
                    "database": "iceberg",
                    "schema": "events",
                    "threads": 2,
                    "http_scheme": url.scheme,
                }
            },
        }
    }
    (directory / "profiles.yml").write_text(yaml.safe_dump(profile))


def _attempt(index: int, status: str = "started", merchant: str = "m_1", attempt_id=None):
    attempt_id = attempt_id or f"att_{index}"
    key = {"attempt_id": attempt_id, "merchant_id": merchant}
    row = {
        "payment_id": f"pay_{index}",
        "merchant_id": merchant,
        "attempt_id": attempt_id,
        "status": status,
        "amount": 1000 + index,
        "currency": "USD",
        "save_to_locker": True,
        "confirm": True,
        "capture_on": BASE_US + index,
        "created_at": BASE_US + index,
        "modified_at": BASE_US + index,
        "multiple_capture_count": 1,
        "net_amount": 1000 + index,
    }
    return key, row


def _emit_attempt(world: World, op: str, index: int, lsn: int, **kwargs) -> None:
    key, row = _attempt(index, **kwargs)
    before = row if op in ("u", "d") else None
    after = None if op == "d" else dict(row, status="charged" if op == "u" else row["status"])
    world.producer.emit(
        "payment_attempt",
        op,
        key,
        before,
        after,
        lsn=lsn,
        txid=7,
        ts_ms=BASE_US // 1000 + index,
        snapshot="true" if op == "r" else "false",
    )


def _emit_events(world: World) -> None:
    for index in range(CREATES):  # lsn 1000 .. 1089
        _emit_attempt(world, "c", index, lsn=1000 + index)
    for index in range(UPDATES):  # updates of att_0 .. att_4
        _emit_attempt(world, "u", index, lsn=1100 + index)
    for index in range(CREATES, CREATES + DELETES):  # deletes of att_90 .. att_94, never created
        _emit_attempt(world, "d", index, lsn=1200 + index)
    # Snapshot rows: one lsn for every row, same attempt_id under two merchants.
    for merchant in ("m_1", "m_2"):
        _emit_attempt(world, "r", 500, lsn=5000, merchant=merchant, attempt_id="snap_1")
    for index in range(3):
        key = {"payment_id": f"pay_{index}", "merchant_id": "m_1"}
        row = {
            "payment_id": f"pay_{index}",
            "merchant_id": "m_1",
            "status": "requires_confirmation",
            "amount": 1000 + index,
            "created_at": BASE_US + index,
            "modified_at": BASE_US + index,
        }
        world.producer.emit(
            "payment_intent",
            "c",
            key,
            None,
            row,
            lsn=3000 + index,
            txid=7,
            ts_ms=BASE_US // 1000 + index,
        )
    world.producer.flush()


@pytest.fixture(scope="module")
def world(tmp_path_factory) -> Iterator[World]:
    run_id = new_run_id()
    workdir = tmp_path_factory.mktemp("dbt")
    _write_profile(workdir)
    producer = DebeziumFixtureProducer(
        SETTINGS.kafka_bootstrap, SETTINGS.registry_url, SETTINGS.topic_prefix, run_id
    )
    world = World(run_id, producer, SinkFixture(run_id), LakeFixture(run_id), workdir, workdir)
    try:
        world.lake.create_namespaces()
        producer.ensure_topics()
        _emit_events(world)
        world.sink.register()
        world.sink.wait_commit(ATTEMPT_RAW, 102)
        world.sink.wait_commit(INTENT_RAW, 3)
        world.dbt("build", "--select", "events")
        yield world
    finally:
        world.sink.delete()
        world.lake.drop_namespaces()
        producer.delete_topics()
        for subject in _subjects(producer, run_id):
            delete_subject(subject, SETTINGS.registry_url)


def _scalar(sql: str):
    return trino.query(sql)[0][0]


def _run_dbt_events(world: World, *extra: str) -> str:
    return world.dbt("run", "--select", "events", *extra)


def test_ic04_flatten(world: World):
    events = world.events("payment_attempt")
    assert _scalar(f"SELECT count(*) FROM {events} WHERE attempt_id LIKE 'att_%'") == 100
    assert _scalar(f"SELECT count(*) FROM {events}") == 102
    assert _scalar(f"SELECT count(*) FROM {world.events('payment_intent')}") == 3

    # Types: the raw bigint micros became real timestamps, at the right instant (UTC).
    assert _scalar(f"SELECT typeof(created_at) FROM {events} LIMIT 1") == "timestamp(6)"
    assert _scalar(f"SELECT typeof(source_ts) FROM {events} LIMIT 1") == "timestamp(6)"
    assert _scalar(f"SELECT typeof(amount) FROM {events} LIMIT 1") == "bigint"
    assert _scalar(f"SELECT typeof(is_deleted) FROM {events} LIMIT 1") == "boolean"
    assert _scalar(f"SELECT min(created_at) FROM {events} WHERE attempt_id LIKE 'att_%'") == (
        BASE_TIME
    )
    assert _scalar(f"SELECT min(source_ts) FROM {events} WHERE attempt_id LIKE 'att_%'") == (
        BASE_TIME
    )

    # Values per operation: updates carry the new status, creates the original one.
    by_op = dict(
        trino.query(f"SELECT op, count(*) FROM {events} WHERE attempt_id LIKE 'att_%' GROUP BY op")
    )
    assert by_op == {"c": CREATES, "u": UPDATES, "d": DELETES}
    statuses = dict(
        trino.query(
            f"SELECT op, min(status) FROM {events} WHERE attempt_id LIKE 'att_%' GROUP BY op"
        )
    )
    assert statuses == {"c": "started", "u": "charged", "d": "started"}
    assert (
        _scalar(f"SELECT count(DISTINCT source_lsn) FROM {events} WHERE attempt_id LIKE 'att_%'")
        == 100
    )
    assert (
        _scalar(
            f"SELECT count(*) FROM {events} WHERE kafka_offset IS NULL OR kafka_ts IS NULL "
            "OR raw_snapshot_id IS NULL OR raw_committed_at IS NULL OR events_loaded_at IS NULL"
        )
        == 0
    )

    # Partition spec of the table dbt created: days of the business time.
    partition_type = _scalar(
        f'SELECT typeof(partition) FROM iceberg.{world.events_namespace}."payment_attempt$partitions" LIMIT 1'
    )
    assert "source_ts_day" in partition_type, partition_type


def test_delete_row_uses_before(world: World):
    """A delete has after = NULL; the row's columns must come from before."""
    events = world.events("payment_attempt")
    rows = trino.query(
        f"SELECT attempt_id, is_deleted, merchant_id, amount, created_at FROM {events} "
        "WHERE op = 'd' ORDER BY attempt_id"
    )
    assert [row[0] for row in rows] == [f"att_{i}" for i in range(CREATES, CREATES + DELETES)]
    assert all(row[1] is True for row in rows)
    assert all(row[2] == "m_1" and row[3] is not None and row[4] is not None for row in rows)
    assert _scalar(f"SELECT count(*) FROM {events} WHERE op <> 'd' AND is_deleted") == 0
    # The raw rows really have no after image.
    raw = world.raw(ATTEMPT_RAW)
    assert _scalar(f"SELECT count(*) FROM {raw} WHERE op = 'd' AND after IS NOT NULL") == 0


def test_same_id_different_merchant_both_kept(world: World):
    events = world.events("payment_attempt")
    rows = trino.query(
        "SELECT merchant_id, source_lsn, op, source_snapshot FROM "
        f"{events} WHERE attempt_id = 'snap_1' ORDER BY merchant_id"
    )
    assert rows == [("m_1", 5000, "r", "true"), ("m_2", 5000, "r", "true")]


_METADATA_COLUMNS = {
    "op",
    "is_deleted",
    "source_lsn",
    "source_ts",
    "source_txid",
    "source_snapshot",
    "kafka_offset",
    "kafka_ts",
    "raw_snapshot_id",
    "raw_committed_at",
    "events_loaded_at",
}


def _columns(world: World, table: str) -> list[str]:
    return [
        row[0]
        for row in trino.query(
            "SELECT column_name FROM iceberg.information_schema.columns "
            f"WHERE table_schema = '{world.events_namespace}' AND table_name = '{table}' "
            "ORDER BY ordinal_position"
        )
    ]


def test_ic10_column_policy_respected(world: World):
    policy = yaml.safe_load(POLICY.read_text())["tables"]
    for table in ("payment_intent", "payment_attempt"):
        excluded = {c["name"] for c in policy[f"public.{table}"] if not c["include"]}
        included = {c["name"] for c in policy[f"public.{table}"] if c["include"]}
        assert excluded, "the policy must exclude something, or this test checks nothing"
        columns = set(_columns(world, table))
        assert columns, f"{table} has no columns"
        assert not (columns & excluded), f"{table} exposes excluded columns {columns & excluded}"
        assert not (columns - included - _METADATA_COLUMNS), (
            f"{table} has columns outside the policy: {columns - included - _METADATA_COLUMNS}"
        )


def _digest(world: World) -> tuple[int, str]:
    """Row count and hash of events.payment_attempt without the per-load stamps."""
    events = world.events("payment_attempt")
    selected = ", ".join(
        f'"{column}"'
        for column in _columns(world, "payment_attempt")
        if column not in EXCLUDED_FROM_HASH
    )
    rows = trino.query(
        f"SELECT {selected} FROM {events} ORDER BY attempt_id, merchant_id, source_lsn, kafka_offset"
    )
    return len(rows), hashlib.sha256(repr(rows).encode()).hexdigest()


def _keys(table: str) -> list[tuple]:
    """Sorted multiset of (attempt_id, merchant_id, lsn) of a raw or events table."""
    if "_raw." in table:
        sql = (
            "SELECT coalesce(after.attempt_id, before.attempt_id), "
            "coalesce(after.merchant_id, before.merchant_id), source.lsn "
            f"FROM {table}"
        )
    else:
        sql = f"SELECT attempt_id, merchant_id, source_lsn FROM {table}"
    return sorted(trino.query(sql))


def test_ic19_no_new_snapshot_adds_nothing(world: World):
    events = world.events("payment_attempt")
    before = _scalar(f"SELECT count(*) FROM {events}")
    _run_dbt_events(world)
    _run_dbt_events(world)  # two runs in a row, raw has not changed
    assert _scalar(f"SELECT count(*) FROM {events}") == before == 102


def test_ic08_full_refresh_equals_incremental(world: World):
    incremental = _digest(world)
    assert incremental[0] == 102
    stamped_before = _scalar(f"SELECT max(events_loaded_at) FROM {world.events('payment_attempt')}")

    _run_dbt_events(world, "--full-refresh")

    assert _digest(world) == incremental
    assert _scalar(f"SELECT min(events_loaded_at) FROM {world.events('payment_attempt')}") > (
        stamped_before
    )  # really rebuilt


def test_ic25_first_load_is_pinned_to_snapshot(world: World):
    """A full load reads raw AS OF the snapshot it stamps: a sink commit landing between the
    snapshot lookup and the insert can neither be loaded twice nor stamped with an older id
    (spec 2026-11-12 section 3.2)."""
    raw, events = world.raw(ATTEMPT_RAW), world.events("payment_attempt")
    newest = _scalar(
        f'SELECT snapshot_id FROM iceberg.{world.raw_namespace}."{ATTEMPT_RAW}$snapshots" '
        "ORDER BY committed_at DESC LIMIT 1"
    )
    world.dbt("compile", "--select", "events.payment_attempt", "--full-refresh")
    compiled = next(world.target_dir.rglob("compiled/**/events/payment_attempt.sql")).read_text()
    assert f"FOR VERSION AS OF {newest}" in compiled, compiled[:2000]

    _run_dbt_events(world, "--full-refresh")
    assert _scalar(f"SELECT count(*) FROM {events}") == _scalar(f"SELECT count(*) FROM {raw}")
    assert _scalar(f"SELECT count(DISTINCT raw_snapshot_id) FROM {events}") == 1
    assert _scalar(f"SELECT max(raw_snapshot_id) FROM {events}") == newest


def test_ic18_late_commit_loaded(world: World):
    """A record with a three-hour-old Kafka timestamp that the sink commits after dbt has run
    must still reach events: the watermark follows commits, not kafka_ts."""
    raw = world.raw(ATTEMPT_RAW)
    events = world.events("payment_attempt")
    count = _scalar(f"SELECT count(*) FROM {raw}")
    now_ms = int(datetime.now(UTC).timestamp() * 1000)

    for index in range(3):  # fresh events: dbt advances its watermark past them
        _emit_attempt(world, "c", 300 + index, lsn=8000 + index)
    world.producer.flush()
    world.sink.wait_commit(ATTEMPT_RAW, count + 3)
    _run_dbt_events(world)
    assert _scalar(f"SELECT count(*) FROM {events} WHERE attempt_id LIKE 'att_30_'") == 3

    old_ms = now_ms - 3 * 3600 * 1000
    for index in range(3):  # committed now, stamped three hours ago
        key, row = _attempt(400 + index)
        world.producer.emit(
            "payment_attempt",
            "c",
            key,
            None,
            row,
            lsn=8100 + index,
            txid=7,
            ts_ms=old_ms,
            timestamp_ms=old_ms,
        )
    world.producer.flush()
    world.sink.wait_commit(ATTEMPT_RAW, count + 6)
    assert _scalar(f"SELECT count(*) FROM {raw} WHERE kafka_ts < now() - INTERVAL '2' HOUR") >= 3

    _run_dbt_events(world)
    assert _keys(raw) == _keys(events)


def test_ic20_expired_watermark_fails_loudly(world: World):
    raw_name = f"iceberg.{world.raw_namespace}.{ATTEMPT_RAW}"
    events = world.events("payment_attempt")
    count = _scalar(f"SELECT count(*) FROM {world.raw(ATTEMPT_RAW)}")

    # A newer snapshot, so the one the watermark points to is no longer the current one.
    _emit_attempt(world, "c", 500, lsn=8200)
    world.producer.flush()
    world.sink.wait_commit(ATTEMPT_RAW, count + 1)
    trino.execute_all(
        [
            "SET SESSION iceberg.expire_snapshots_min_retention = '0s'",
            f"ALTER TABLE {raw_name} EXECUTE expire_snapshots(retention_threshold => '0s')",
        ]
    )

    output = world.dbt("run", "--select", "events", check=False)
    assert "dbt run --full-refresh" in output, output
    assert _scalar(f"SELECT count(*) FROM {events}") == count  # nothing half-loaded

    _run_dbt_events(world, "--full-refresh")
    assert _scalar(f"SELECT count(*) FROM {events}") == count + 1
    assert _keys(world.raw(ATTEMPT_RAW)) == _keys(events)


def _project_with_type_map(world: World, name: str, mutate) -> Path:
    """A throwaway copy of the dbt project whose payment_attempt type map is changed by
    ``mutate(document)``; the committed project is never touched."""
    project = world.target_dir / name
    shutil.copytree(DBT_PROJECT, project, ignore=shutil.ignore_patterns("target", "logs"))
    path = project / "type_maps" / "payment_attempt.yml"
    document = yaml.safe_load(path.read_text())
    mutate(document)
    path.write_text(yaml.safe_dump(document, sort_keys=False))
    return project


def test_ic16_fix_type_map_and_full_refresh(world: World):
    good = _digest(world)

    def wrong_amount(document: dict) -> None:
        for column in document["sources"][0]["tables"][0]["meta"]["type_map"]:
            if column["name"] == "amount":
                # The macro casts only when the map has a cast expression ("x" = the raw value).
                column["target_type"], column["cast"] = "varchar", "x"

    wrong = _project_with_type_map(world, "wrong-map", wrong_amount)
    world.dbt("run", "--select", "events", "--full-refresh", project=wrong)
    events = world.events("payment_attempt")
    assert _scalar(f"SELECT typeof(amount) FROM {events} LIMIT 1") == "varchar"

    _run_dbt_events(world, "--full-refresh")  # the fixed (committed) map, rebuilt from raw
    assert _scalar(f"SELECT typeof(amount) FROM {events} LIMIT 1") == "bigint"
    assert _digest(world) == good
    assert _keys(world.raw(ATTEMPT_RAW)) == _keys(events)


def test_ic21_new_nullable_column_without_before(world: World):
    """A column added at the source reaches ``after`` at once, ``before`` only with a later
    event that has a non-null ``before``. The flatten must not fail in between."""
    producer = world.producer
    value = json.loads((AVRO_DIR / "payment_attempt.Value.avsc").read_text())
    value["fields"].append({"name": "loyalty_points", "type": ["null", "long"], "default": None})
    producer.evolve_value_schema("payment_attempt", value)

    raw = world.raw(ATTEMPT_RAW)
    events = world.events("payment_attempt")
    count = _scalar(f"SELECT count(*) FROM {raw}")
    for index in range(3):  # new column in after, before is NULL (creates)
        key, row = _attempt(600 + index)
        producer.emit(
            "payment_attempt",
            "c",
            key,
            None,
            dict(row, loyalty_points=index + 10),
            lsn=8300 + index,
            txid=7,
            ts_ms=BASE_US // 1000,
        )
    producer.flush()
    world.sink.wait_commit(ATTEMPT_RAW, count + 3)

    def with_loyalty(document: dict) -> None:
        document["sources"][0]["tables"][0]["meta"]["type_map"].append(
            {"name": "loyalty_points", "raw_type": "long", "target_type": "bigint", "cast": None}
        )

    project = _project_with_type_map(world, "loyalty-map", with_loyalty)
    world.dbt("run", "--select", "events", project=project)  # no INVALID_COLUMN_REFERENCE
    assert _scalar(f"SELECT count(*) FROM {events} WHERE loyalty_points IS NOT NULL") == 3
    assert (
        _scalar(
            f"SELECT count(*) FROM {events} WHERE attempt_id NOT LIKE 'att_60_' AND loyalty_points IS NOT NULL"
        )
        == 0
    )

    key, row = _attempt(600)  # an update: before is non-null, so the struct evolves
    producer.emit(
        "payment_attempt",
        "u",
        key,
        dict(row, loyalty_points=10),
        dict(row, loyalty_points=99, status="charged"),
        lsn=8400,
        txid=7,
        ts_ms=BASE_US // 1000,
    )
    producer.flush()
    world.sink.wait_commit(ATTEMPT_RAW, count + 4)
    world.dbt("run", "--select", "events", project=project)
    assert (
        _scalar(f"SELECT loyalty_points FROM {events} WHERE op = 'u' AND attempt_id = 'att_600'")
        == 99
    )
    assert _scalar(f"SELECT count(*) FROM {events}") == _scalar(f"SELECT count(*) FROM {raw}")


def test_ic06_duplicates_kept_in_events_collapsed_in_stg(world: World):
    raw = world.raw(ATTEMPT_RAW)
    events = world.events("payment_attempt")
    stg = f'iceberg.{world.lake.namespaces[2]}."stg_payment_attempt"'
    replayed = "attempt_id IN (" + ", ".join(f"'att_{i}'" for i in range(50)) + ")"
    raw_before = _scalar(f"SELECT count(*) FROM {raw}")

    for index in range(50):  # replay of 50 existing events: same keys, same lsn
        _emit_attempt(world, "c", index, lsn=1000 + index)
    world.producer.flush()
    world.sink.wait_commit(ATTEMPT_RAW, raw_before + 50)

    world.dbt("run", "--select", "events")
    # views plus their unique / not_null tests (excluding tag:recon which requires as_of)
    world.dbt("build", "--select", "core", "--exclude", "tag:recon", "assert_source3_dq")
    # events keeps both deliveries of each replayed (pk, lsn) ...
    assert _scalar(f"SELECT count(*) FROM {events} WHERE {replayed} AND op = 'c'") == 100
    assert _scalar(f"SELECT count(*) FROM {events}") == _scalar(f"SELECT count(*) FROM {raw}")
    # ... and the stg_ view shows each once.
    assert _scalar(f"SELECT count(*) FROM {stg} WHERE {replayed} AND op = 'c'") == 50
    assert _scalar(f"SELECT count(*) FROM {stg}") == _scalar(
        f"SELECT count(*) FROM (SELECT DISTINCT attempt_id, merchant_id, source_lsn FROM {events})"
    )
    assert _scalar(f"SELECT count(*) FROM {stg}") < _scalar(f"SELECT count(*) FROM {events}")


def test_toast_placeholder_fails_run(world: World):
    """An unchanged TOAST-able column arrives as __debezium_unavailable_value: the load fails and
    names the column instead of storing the placeholder as data (spec 2026-11-12 section 6.2).
    Last test of the module: the record stays in raw, so every later load of this run fails."""
    raw, events = world.raw(ATTEMPT_RAW), world.events("payment_attempt")
    world.dbt("run", "--select", "events")
    loaded = _scalar(f"SELECT count(*) FROM {events}")
    raw_before = _scalar(f"SELECT count(*) FROM {raw}")

    key, row = _attempt(900)
    after = dict(row, status="charged", payment_method="__debezium_unavailable_value")
    world.producer.emit(
        "payment_attempt", "u", key, row, after, lsn=9900, txid=7, ts_ms=BASE_US // 1000 + 900
    )
    world.producer.flush()
    world.sink.wait_commit(ATTEMPT_RAW, raw_before + 1)

    output = world.dbt("run", "--select", "events", check=False)
    assert "payment_attempt.payment_method: unavailable TOAST value" in output, output[-3000:]
    assert _scalar(f"SELECT count(*) FROM {events}") == loaded  # nothing half-loaded
