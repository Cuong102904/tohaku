import os

import psycopg
import pytest

from tohaku_sim.writers.postgres import truncate


@pytest.fixture
def pg_dsn() -> str:
    dsn = os.environ.get("TOHAKU_TEST_OLTP_DSN")
    if not dsn:
        pytest.skip("TOHAKU_TEST_OLTP_DSN not set; see simulator/README.md")
    with psycopg.connect(dsn) as conn:
        dbname = conn.info.dbname
        if not dbname.endswith("_test"):
            pytest.fail(f"refusing to wipe database {dbname!r}: tests need a database named *_test")
        truncate(conn)
    return dsn


@pytest.fixture
def pg(pg_dsn):
    with psycopg.connect(pg_dsn) as conn:
        yield conn
