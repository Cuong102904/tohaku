"""Lake integration tests for the 11 new OLTP tables (Tasks 6).

Tests three production invariants in isolated ``test_<run_id>_*`` Iceberg namespaces:
1. Missing ``raw.fraud_check`` (0 rows) builds empty contract tables via ``cdc_empty_events`` and
   loads the first arriving row incrementally without ``--full-refresh``.
2. Debezium TOAST placeholder ``__debezium_unavailable_value`` on ``refund.refund_error_code``
   fails ``events.refund`` loudly inside an isolated namespace (dropped in teardown).
3. ``blocklist`` duplicate delivery with ``profile_id IS NULL`` collapses in ``core.stg_blocklist``
   (``cdc_dedup``) and ``DELETE`` current-state reconstruction with ``IS NOT DISTINCT FROM``
   matches live keys 1-to-1.
"""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Iterator
from dataclasses import dataclass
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
BASE_US = 1_760_000_000_000_000


@dataclass
class _LakeWorld:
    run_id: str
    producer: DebeziumFixtureProducer
    sink: SinkFixture
    lake: LakeFixture
    profiles_dir: Path
    target_dir: Path

    def table(self, layer: str, name: str) -> str:
        return f'iceberg.{self.lake.prefix}{layer}."{name}"'

    def dbt(self, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        command = [
            str(Path(sys.executable).parent / "dbt"),
            *args,
            "--project-dir",
            str(DBT_PROJECT),
            "--profiles-dir",
            str(self.profiles_dir),
            "--no-partial-parse",
            "--target-path",
            str(self.target_dir),
            "--log-path",
            str(self.target_dir / "logs"),
            "--vars",
            json.dumps({"schema_prefix": self.lake.prefix, "ci_guards": True}),
        ]
        result = subprocess.run(command, capture_output=True, text=True, cwd=DBT_PROJECT)
        if check:
            assert result.returncode == 0, f"dbt {args} failed:\n{result.stdout}\n{result.stderr}"
        return result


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
                    "threads": 1,
                    "http_scheme": url.scheme,
                }
            },
        }
    }
    (directory / "profiles.yml").write_text(yaml.safe_dump(profile))


def _subjects(producer: DebeziumFixtureProducer, run_id: str) -> list[str]:
    prefix = f"{SETTINGS.topic_prefix}.{run_id}"
    subjects = []
    for table in TABLES:
        topic = producer.topic(table)
        subjects += [f"{topic}-value", f"{topic}-key", f"{topic}.Value"]
    subjects += [f"{prefix}.io.debezium.connector.postgresql.Source", f"{prefix}.event.block"]
    return subjects


@pytest.fixture(scope="module")
def lake_world(tmp_path_factory) -> Iterator[_LakeWorld]:
    run_id = new_run_id()
    workdir = tmp_path_factory.mktemp("dbt13")
    _write_profile(workdir)
    producer = DebeziumFixtureProducer(
        SETTINGS.kafka_bootstrap, SETTINGS.registry_url, SETTINGS.topic_prefix, run_id
    )
    world = _LakeWorld(
        run_id,
        producer,
        SinkFixture(run_id, commit_ms=15000),
        LakeFixture(run_id),
        workdir,
        workdir,
    )
    try:
        world.lake.create_namespaces()
        producer.ensure_topics()
        world.sink.register()
        yield world
    finally:
        world.sink.delete()
        world.lake.drop_namespaces()
        producer.delete_topics()
        for subject in _subjects(producer, run_id):
            delete_subject(subject, SETTINGS.registry_url)


def test_missing_raw_table_builds_empty_events_then_loads_first_row_incrementally(
    lake_world: _LakeWorld,
):
    # Phase 1: raw.fraud_check does not exist yet.
    lake_world.dbt("build", "--select", "+events.fraud_check", "+core.stg_fraud_check")
    assert trino.query(f"SELECT count(*) FROM {lake_world.table('events', 'fraud_check')}") == [
        (0,)
    ]
    assert trino.query(f"SELECT count(*) FROM {lake_world.table('core', 'stg_fraud_check')}") == [
        (0,)
    ]
    cols = {
        r[0] for r in trino.query(f"SHOW COLUMNS FROM {lake_world.table('events', 'fraud_check')}")
    }
    assert {"frm_id", "merchant_id", "attempt_id", "last_step", "raw_snapshot_id"} <= cols

    # Phase 2: produce 1 fraud_check row, commit to Iceberg raw, run incremental build (no --full-refresh).
    key = {"frm_id": "frm_001"}
    row = {
        "frm_id": "frm_001",
        "merchant_id": "m_01",
        "attempt_id": "att_001",
        "created_at": BASE_US,
        "frm_name": "tohaku_frm",
        "frm_transaction_type": "pre_frm",
        "frm_status": "legit",
        "modified_at": BASE_US,
        "last_step": "pre_frm",
    }
    lake_world.producer.emit(
        "fraud_check", "c", key, None, row, lsn=9001, txid=1, ts_ms=BASE_US // 1000
    )
    lake_world.producer.flush()
    lake_world.sink.wait_commit("fraud_check", 1, timeout_s=180)

    lake_world.dbt("build", "--select", "+events.fraud_check", "+core.stg_fraud_check")
    assert trino.query(
        f"SELECT frm_id, last_step FROM {lake_world.table('core', 'stg_fraud_check')}"
    ) == [("frm_001", "pre_frm")]


def test_blocklist_delete_reconstructs_current_state_including_null_profile(
    lake_world: _LakeWorld,
):
    def blk_row(merchant: str, fp: str, profile_id: str | None) -> dict:
        return {
            "merchant_id": merchant,
            "fingerprint_id": fp,
            "data_kind": "payment_method",
            "created_at": BASE_US,
            "processor_merchant_id": merchant,
            "profile_id": profile_id,
        }

    null_key = {"merchant_id": "m_blk_1", "fingerprint_id": "fp_null", "profile_id": None}
    null_row = blk_row("m_blk_1", "fp_null", None)
    del_key = {"merchant_id": "m_blk_1", "fingerprint_id": "fp_del", "profile_id": "pro_1"}
    del_row = blk_row("m_blk_1", "fp_del", "pro_1")

    ts_ms = BASE_US // 1000
    # Snapshot + duplicate replay of the same (profile_id=None, source_lsn=5002) at two offsets.
    lake_world.producer.emit(
        "blocklist", "c", null_key, None, null_row, lsn=5002, txid=2, ts_ms=ts_ms
    )
    lake_world.producer.emit(
        "blocklist", "c", null_key, None, null_row, lsn=5002, txid=2, ts_ms=ts_ms
    )
    # Row inserted then deleted, followed by tombstone.
    lake_world.producer.emit(
        "blocklist", "c", del_key, None, del_row, lsn=5010, txid=3, ts_ms=ts_ms
    )
    lake_world.producer.emit(
        "blocklist", "d", del_key, del_row, None, lsn=5011, txid=4, ts_ms=ts_ms + 1
    )
    lake_world.producer.emit_tombstone("blocklist", del_key)
    lake_world.producer.flush()
    lake_world.sink.wait_commit("blocklist", 4, timeout_s=180)

    lake_world.dbt("build", "--select", "+events.blocklist", "+core.stg_blocklist")

    events_count = trino.query(
        f"SELECT count(*) FROM {lake_world.table('events', 'blocklist')} "
        "WHERE fingerprint_id = 'fp_null'"
    )[0][0]
    stg_null_count = trino.query(
        f"SELECT count(*) FROM {lake_world.table('core', 'stg_blocklist')} "
        "WHERE fingerprint_id = 'fp_null' AND profile_id IS NULL"
    )[0][0]
    assert events_count == 2
    assert stg_null_count == 1

    # Reconstruct live current state from core.stg_blocklist and compare with IS NOT DISTINCT FROM.
    live = trino.query(
        f"""
        WITH ranked AS (
            SELECT
                merchant_id,
                fingerprint_id,
                profile_id,
                is_deleted,
                row_number() OVER (
                    PARTITION BY merchant_id, fingerprint_id, profile_id
                    ORDER BY source_lsn DESC, kafka_offset DESC
                ) AS rn
            FROM {lake_world.table("core", "stg_blocklist")}
        )
        SELECT merchant_id, fingerprint_id, profile_id
        FROM ranked
        WHERE rn = 1 AND NOT is_deleted
        """
    )
    assert live == [("m_blk_1", "fp_null", None)]


def test_refund_toast_placeholder_fails_events_load(lake_world: _LakeWorld):
    key = {"merchant_id": "m_toast", "refund_id": "ref_toast_1"}
    row = {
        "internal_reference_id": "iref_toast_1",
        "refund_id": "ref_toast_1",
        "payment_id": "pay_toast_1",
        "merchant_id": "m_toast",
        "connector_transaction_id": "ctrx_toast_1",
        "connector": "kestrel",
        "refund_type": "regular_refund",
        "total_amount": 1000,
        "currency": "VND",
        "refund_amount": 500,
        "refund_status": "pending",
        "created_at": BASE_US,
        "modified_at": BASE_US,
        "attempt_id": "att_toast_1",
        "refund_error_code": "__debezium_unavailable_value",
    }
    lake_world.producer.emit("refund", "c", key, None, row, lsn=8001, txid=5, ts_ms=BASE_US // 1000)
    lake_world.producer.flush()
    lake_world.sink.wait_commit("refund", 1, timeout_s=180)

    result = lake_world.dbt("run", "--select", "+events.refund", check=False)
    output = f"{result.stdout}\n{result.stderr}"
    assert result.returncode != 0
    assert "refund.refund_error_code: unavailable TOAST value" in output
