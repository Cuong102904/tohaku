"""Load a 14-day simulator world into an isolated prefix of the local lake stack (S10 evidence).

The prefix is ``test_perfdemo01_`` (namespaces ``test_perfdemo01_raw|events|core|marts``) and the Kafka
topics ``tohaku.oltp.perfdemo01.public.*``, so the real namespaces of whoever else uses the stack are
untouched. The OLTP is a plain Postgres (database ``perf_demo``), so the CDC stand-in is the same
``DebeziumFixtureProducer`` the integration tests use; the sink is the real Iceberg Kafka Connect sink.
Run from pipelines/orchestration/dagster:  uv run python <this file>
Needs: DSN (default below), TOHAKU_S3_CREDENTIALS_FILE.  Nothing is torn down: see teardown_demo.py.
"""

import os
import subprocess
import sys
import time
from pathlib import Path

import psycopg2

sys.path[:0] = ["tests", "tests/integration"]
from support.lake import LakeFixture  # noqa: E402
from support.producer import DebeziumFixtureProducer  # noqa: E402
from support.sink import SinkFixture  # noqa: E402
from test_recon_ibis_e2e import SETTINGS, _simulator_cmd, _stream_oltp_table  # noqa: E402

from tohaku_lake import trino  # noqa: E402

RUN_ID = "perfdemo01"
DSN = os.environ.get("DSN", "postgresql://tohaku:tohaku@127.0.0.1:55433/perf_demo")
REPO = Path(__file__).resolve().parents[4]
DEMO = REPO / ".data" / "perfdemo"
ANSWERS, LANDING, CACHE = DEMO / "answers", DEMO / "landing", REPO / ".data" / "vendor"
FROM, TO = "2026-04-01", "2026-04-15"

for directory in (ANSWERS, LANDING):
    directory.mkdir(parents=True, exist_ok=True)
sim = _simulator_cmd()
t0 = time.time()
subprocess.run([*sim, "backfill", "--dsn", DSN, "--truncate", "--from", FROM, "--to", TO,
                "--answers-dir", str(ANSWERS)], check=True)
subprocess.run([*sim, "settle", "--dsn", DSN, "--truncate", "--all-deliveries", "--landing-dir",
                str(LANDING), "--answers-dir", str(ANSWERS)], check=True)
subprocess.run([*sim, "reference", "--dsn", DSN, "--landing-dir", str(LANDING), "--cache-dir",
                str(CACHE), "--answers-dir", str(ANSWERS)], check=True)
print(f"simulator done in {time.time() - t0:.0f}s", flush=True)

lake = LakeFixture(RUN_ID)
lake.create_namespaces()
producer = DebeziumFixtureProducer(
    SETTINGS.kafka_bootstrap, SETTINGS.registry_url, SETTINGS.topic_prefix, RUN_ID
)
producer.ensure_topics()
producer.register_schemas()
sink = SinkFixture(RUN_ID, commit_ms=30000)
sink.register()

counts = {}
lsn = 0
with psycopg2.connect(DSN) as conn:
    for table, key, order in (
        ("payment_intent", ("payment_id", "merchant_id"), "modified_at, payment_id, merchant_id"),
        ("payment_attempt", ("attempt_id", "merchant_id"), "modified_at, attempt_id, merchant_id"),
        ("merchant_connector_account", ("merchant_connector_id",), "modified_at, merchant_connector_id"),
        ("merchant_account", ("merchant_id",), "modified_at, merchant_id"),
    ):
        counts[table], lsn = _stream_oltp_table(conn, producer, table, key, order, start_lsn=lsn)
        lsn += 1_000_000
print("produced", counts, flush=True)
for table, rows in counts.items():
    sink.wait_commit(table, rows, timeout_s=900)
print("sink committed", counts, flush=True)
print("raw rows:", {t: trino.query(f'SELECT count(*) FROM {sink.raw_table(t)}', SETTINGS.trino_url)[0][0]
                    for t in counts})
