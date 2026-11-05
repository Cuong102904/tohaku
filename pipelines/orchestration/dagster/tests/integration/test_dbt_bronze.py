"""dbt bronze on the shared stack: IC-04, IC-06, IC-08, IC-10.

One run id (topics, namespace ``test_<run>``, sink connector) serves the whole module, because
every sink commit takes a minute. Tests run in file order and build on the same data:

  1. fixture: 100 payment_attempt events (90 c, 5 u, 5 d), two snapshot rows sharing an
     attempt_id and an lsn (different merchants), three payment_intent events; sink commit;
     ``dbt build`` -> first (full) load
  2. IC-06 emits 50 replays of existing events, waits for the commit, runs dbt again
  3. a plain ``--full-refresh`` is ignored (bronze is the permanent history); IC-08 compares
     the table before and after ``--full-refresh`` with ``allow_full_refresh: true``
"""

import hashlib
import json
import subprocess
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse

import pytest
import yaml
from support.lake import LakeFixture
from support.producer import TABLES, DebeziumFixtureProducer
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
ATTEMPT_RAW = "cdc_payment_attempt_raw"
INTENT_RAW = "cdc_payment_intent_raw"
BASE_US = 1_760_000_000_000_000  # microseconds since epoch
BASE_TIME = datetime.fromtimestamp(BASE_US / 1_000_000, UTC).replace(tzinfo=None)
CREATES, UPDATES, DELETES = 90, 5, 5  # 100 events on att_0 .. att_89 (+ updates/deletes of some)
EXCLUDED_FROM_HASH = {"loaded_at"}


@dataclass
class World:
    run_id: str
    producer: DebeziumFixtureProducer
    sink: SinkFixture
    lake: LakeFixture
    profiles_dir: Path
    target_dir: Path

    @property
    def namespace(self) -> str:
        return self.sink.namespace

    def table(self, name: str) -> str:
        return f'iceberg.{self.namespace}."{name}"'

    def dbt(self, *args: str, variables: dict | None = None) -> str:
        """Run dbt against this run's namespace; fail with its output on a non-zero exit."""
        command = [
            str(Path(sys.executable).parent / "dbt"),
            *args,
            "--project-dir",
            str(DBT_PROJECT),
            "--profiles-dir",
            str(self.profiles_dir),
            "--target-path",
            str(self.target_dir),
            "--log-path",
            str(self.target_dir / "logs"),
            "--vars",
            json.dumps({"schema": self.namespace, **(variables or {})}),  # JSON is valid YAML
        ]
        result = subprocess.run(command, capture_output=True, text=True, cwd=DBT_PROJECT)
        assert result.returncode == 0, f"dbt {args} failed:\n{result.stdout}\n{result.stderr}"
        return result.stdout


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
                    "schema": "bronze",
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
        world.lake.create_namespace()
        producer.ensure_topics()
        _emit_events(world)
        world.sink.register()
        world.sink.wait_commit(ATTEMPT_RAW, 102)
        world.sink.wait_commit(INTENT_RAW, 3)
        world.dbt("build", "--select", "bronze")
        yield world
    finally:
        world.sink.delete()
        world.lake.drop_namespace()
        producer.delete_topics()
        for subject in _subjects(producer, run_id):
            delete_subject(subject, SETTINGS.registry_url)


def _scalar(sql: str):
    return trino.query(sql)[0][0]


def test_ic04_flatten(world: World):
    cdc = world.table("cdc_payment_attempt")
    assert _scalar(f"SELECT count(*) FROM {cdc} WHERE attempt_id LIKE 'att_%'") == 100
    assert _scalar(f"SELECT count(*) FROM {cdc}") == 102
    assert _scalar(f"SELECT count(*) FROM {world.table('cdc_payment_intent')}") == 3

    # Types: the raw bigint micros became real timestamps, at the right instant (UTC).
    assert _scalar(f"SELECT typeof(created_at) FROM {cdc} LIMIT 1") == "timestamp(6)"
    assert _scalar(f"SELECT typeof(source_ts_ms) FROM {cdc} LIMIT 1") == "timestamp(6)"
    assert _scalar(f"SELECT typeof(amount) FROM {cdc} LIMIT 1") == "bigint"
    assert _scalar(f"SELECT typeof(is_deleted) FROM {cdc} LIMIT 1") == "boolean"
    assert _scalar(f"SELECT min(created_at) FROM {cdc} WHERE attempt_id LIKE 'att_%'") == BASE_TIME
    assert (
        _scalar(f"SELECT min(source_ts_ms) FROM {cdc} WHERE attempt_id LIKE 'att_%'") == BASE_TIME
    )

    # Values per operation: updates carry the new status, creates the original one.
    by_op = dict(
        trino.query(f"SELECT op, count(*) FROM {cdc} WHERE attempt_id LIKE 'att_%' GROUP BY op")
    )
    assert by_op == {"c": CREATES, "u": UPDATES, "d": DELETES}
    statuses = dict(
        trino.query(f"SELECT op, min(status) FROM {cdc} WHERE attempt_id LIKE 'att_%' GROUP BY op")
    )
    assert statuses == {"c": "started", "u": "charged", "d": "started"}
    assert (
        _scalar(f"SELECT count(DISTINCT source_lsn) FROM {cdc} WHERE attempt_id LIKE 'att_%'")
        == 100
    )
    assert (
        _scalar(f"SELECT count(*) FROM {cdc} WHERE kafka_offset IS NULL OR received_at IS NULL")
        == 0
    )
    assert _scalar(f"SELECT count(*) FROM {cdc} WHERE loaded_at IS NULL") == 0

    # Partition spec of the table dbt created: days of the business time.
    partition_type = _scalar(
        f'SELECT typeof(partition) FROM iceberg.{world.namespace}."cdc_payment_attempt$partitions" LIMIT 1'
    )
    assert "source_ts_ms_day" in partition_type, partition_type


def test_delete_row_uses_before(world: World):
    """A delete has after = NULL; the row's columns must come from before."""
    cdc = world.table("cdc_payment_attempt")
    rows = trino.query(
        f"SELECT attempt_id, is_deleted, merchant_id, amount, created_at FROM {cdc} WHERE op = 'd' ORDER BY attempt_id"
    )
    assert [row[0] for row in rows] == [f"att_{i}" for i in range(CREATES, CREATES + DELETES)]
    assert all(row[1] is True for row in rows)
    assert all(row[2] == "m_1" and row[3] is not None and row[4] is not None for row in rows)
    assert _scalar(f"SELECT count(*) FROM {cdc} WHERE op <> 'd' AND is_deleted") == 0
    # The raw rows really have no after image.
    raw = world.table(ATTEMPT_RAW)
    assert _scalar(f"SELECT count(*) FROM {raw} WHERE op = 'd' AND after IS NOT NULL") == 0


def test_ic06_duplicates_collapsed(world: World):
    raw = world.table(ATTEMPT_RAW)
    cdc = world.table("cdc_payment_attempt")
    before = _scalar(f"SELECT count(*) FROM {raw}")
    assert before == 102

    for index in range(50):  # replay of 50 existing events: same keys, same lsn
        _emit_attempt(world, "c", index, lsn=1000 + index)
    world.producer.flush()
    world.sink.wait_commit(ATTEMPT_RAW, before + 50)

    assert (
        _scalar(
            f"SELECT count(*) FROM {raw} "
            "WHERE coalesce(after.attempt_id, before.attempt_id) LIKE 'att_%'"
        )
        == 150
    )
    world.dbt("run", "--select", "bronze")
    assert _scalar(f"SELECT count(*) FROM {cdc} WHERE attempt_id LIKE 'att_%'") == 100
    assert _scalar(f"SELECT count(*) FROM {cdc}") == 102

    world.dbt("run", "--select", "bronze")  # a run with nothing new changes nothing
    assert _scalar(f"SELECT count(*) FROM {cdc}") == 102


def test_ic06_replay_after_originals_left_the_window(world: World):
    """A replay re-enters _raw with a fresh received_at; its original in cdc is older than the
    window. The anti-join must still find the original (it prunes by source_ts_ms)."""
    raw = world.table(ATTEMPT_RAW)
    cdc = world.table("cdc_payment_attempt")
    clean = _scalar(f"SELECT count(*) FROM {cdc}")
    assert clean == 102
    raw_count = _scalar(f"SELECT count(*) FROM {raw}")

    for index in range(50):  # same pk and lsn as the originals
        _emit_attempt(world, "c", index, lsn=1000 + index)
    world.producer.flush()
    world.sink.wait_commit(ATTEMPT_RAW, raw_count + 50)

    # Window that starts after every original row, so only replays are in it.
    newest_original = _scalar(f"SELECT max(received_at) FROM {cdc}")
    start = (newest_original + timedelta(seconds=1)).astimezone(UTC)
    assert (
        _scalar(
            f"SELECT count(*) FROM {cdc} WHERE received_at >= from_iso8601_timestamp('{start.isoformat()}')"
        )
        == 0
    )
    in_window = _scalar(
        f"SELECT count(*) FROM {raw} WHERE received_at >= from_iso8601_timestamp('{start.isoformat()}')"
    )
    assert in_window >= 50, "precondition: the replays must be inside the window"

    world.dbt(
        "run",
        "--select",
        "bronze",
        variables={"received_window_start": start.strftime("%Y-%m-%d %H:%M:%S UTC")},
    )
    assert _scalar(f"SELECT count(*) FROM {cdc}") == clean


def test_same_id_different_merchant_both_kept(world: World):
    cdc = world.table("cdc_payment_attempt")
    rows = trino.query(
        f"SELECT merchant_id, source_lsn, op, source_snapshot FROM {cdc} WHERE attempt_id = 'snap_1' ORDER BY merchant_id"
    )
    assert rows == [("m_1", 5000, "r", "true"), ("m_2", 5000, "r", "true")]


def _table_digest(world: World) -> tuple[int, str]:
    cdc = world.table("cdc_payment_attempt")
    columns = [
        row[0]
        for row in trino.query(
            "SELECT column_name FROM iceberg.information_schema.columns "
            f"WHERE table_schema = '{world.namespace}' AND table_name = 'cdc_payment_attempt' "
            "ORDER BY ordinal_position"
        )
        if row[0] not in EXCLUDED_FROM_HASH
    ]
    selected = ", ".join(f'"{column}"' for column in columns)
    rows = trino.query(f"SELECT {selected} FROM {cdc} ORDER BY attempt_id, merchant_id, source_lsn")
    return len(rows), hashlib.sha256(repr(rows).encode()).hexdigest()


def _loaded_at_range(world: World):
    return trino.query(
        f"SELECT min(loaded_at), max(loaded_at), count(*) FROM {world.table('cdc_payment_attempt')}"
    )[0]


def test_full_refresh_is_ignored_without_the_var(world: World):
    """cdc_ is the permanent history and _raw keeps 3 days: a plain --full-refresh must not
    rebuild the table. It runs as incremental, so no row is rewritten (loaded_at unchanged)."""
    before = _loaded_at_range(world)
    world.dbt("run", "--select", "bronze", "--full-refresh")
    assert _loaded_at_range(world) == before


def test_ic08_full_refresh_equals_incremental(world: World):
    incremental = _table_digest(world)
    assert incremental[0] == 102
    loaded_before = _loaded_at_range(world)

    world.dbt(
        "run", "--select", "bronze", "--full-refresh", variables={"allow_full_refresh": True}
    )

    assert _table_digest(world) == incremental
    assert _loaded_at_range(world)[0] > loaded_before[1]  # really rebuilt


def test_ic10_column_policy_respected(world: World):
    policy = yaml.safe_load(POLICY.read_text())["tables"]
    for table in ("payment_intent", "payment_attempt"):
        excluded = {c["name"] for c in policy[f"public.{table}"] if not c["include"]}
        included = {c["name"] for c in policy[f"public.{table}"] if c["include"]}
        assert excluded, "the policy must exclude something, or this test checks nothing"
        columns = {
            row[0]
            for row in trino.query(
                "SELECT column_name FROM iceberg.information_schema.columns "
                f"WHERE table_schema = '{world.namespace}' AND table_name = 'cdc_{table}'"
            )
        }
        assert columns, f"cdc_{table} has no columns"
        assert not (columns & excluded), (
            f"cdc_{table} exposes excluded columns {columns & excluded}"
        )
        assert not (columns - included - _METADATA_COLUMNS), (
            f"cdc_{table} has columns outside the policy: {columns - included - _METADATA_COLUMNS}"
        )


_METADATA_COLUMNS = {
    "op",
    "is_deleted",
    "source_lsn",
    "source_ts_ms",
    "source_txid",
    "source_snapshot",
    "kafka_offset",
    "received_at",
    "loaded_at",
}
