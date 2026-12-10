"""Stream the OLTP rows into the REAL (non-test) topics tohaku.oltp.public.* as Avro snapshot events.

Same producer and row encoding as the integration tests (tests/support, test_recon_ibis_e2e),
but the topic prefix is the production one, so the production sink (tohaku-iceberg-cdc) writes
them to the real ``raw`` namespace. Local stand-in for Debezium: the OLTP here is plain Postgres.
Run from pipelines/orchestration/dagster:  uv run python <this file>
"""

import os
import sys
import time
from pathlib import Path

import psycopg2

sys.path[:0] = ["tests", "tests/integration"]
from support.producer import DebeziumFixtureProducer  # noqa: E402
from test_recon_ibis_e2e import SETTINGS, _stream_oltp_table  # noqa: E402

from tohaku_lake import trino  # noqa: E402

producer = DebeziumFixtureProducer(
    SETTINGS.kafka_bootstrap, SETTINGS.registry_url, SETTINGS.topic_prefix, "feeevidence1"
)
producer._run_prefix = SETTINGS.topic_prefix  # production topic names, no run id
producer.register_schemas()
producer.ensure_topics()
lsn = 0
counts = {}
with psycopg2.connect(os.environ["DSN"]) as conn:
    for table, key, order in (
        ("payment_intent", ("payment_id", "merchant_id"), "modified_at, payment_id, merchant_id"),
        ("payment_attempt", ("attempt_id", "merchant_id"), "modified_at, attempt_id, merchant_id"),
        ("merchant_connector_account", ("merchant_connector_id",), "modified_at, merchant_connector_id"),
        ("merchant_account", ("merchant_id",), "modified_at, merchant_id"),
    ):
        counts[table], lsn = _stream_oltp_table(conn, producer, table, key, order, start_lsn=lsn)
        lsn += 1_000_000
print("produced", counts, flush=True)
deadline = time.time() + 900
while time.time() < deadline:
    try:
        got = {
            t: trino.query(f'SELECT count(*) FROM iceberg.raw."{t}"', SETTINGS.trino_url)[0][0]
            for t in counts
        }
    except Exception as exc:  # table appears after the first sink commit
        got = repr(exc)[:80]
    print("raw rows:", got, flush=True)
    if got == counts:
        break
    time.sleep(15)
