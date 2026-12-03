from datetime import date, datetime, timedelta, timezone

import numpy as np
import psycopg
import pytest

from tests.conftest import SEED
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.lifecycle import simulate_order
from tohaku_sim.clock import vn_datetime
from tohaku_sim.engine import build_world, run_backfill
from tohaku_sim.ledger.events import Event
from tohaku_sim.writers.postgres import (
    ENUM_CASTS,
    JSON_COLUMNS,
    PostgresSink,
    TABLES,
    _adapt,
    build_statement,
    count_rows,
    world_initialized,
    write_world_init,
)

pytestmark = pytest.mark.integration


def test_one_order_round_trips(pg, cfg, merchants, card_world):
    arrival = Arrival(0, 0, vn_datetime(date(2025, 10, 14), 20) + timedelta(minutes=15), merchants[0])
    plan = simulate_order(cfg, card_world, arrival, np.random.default_rng([SEED, 0]))
    sink = PostgresSink(pg)
    for event in plan.events:
        sink.write(event)
    sink.flush()

    status, created_at, attempt_count, active = pg.execute(
        "SELECT status::text, created_at, attempt_count, active_attempt_id FROM payment_intent WHERE payment_id = %s",
        [plan.payment_id],
    ).fetchone()
    intent_statuses = [e.values["status"] for e in plan.events if e.table == "payment_intent"]
    n_attempts = len({e.key["attempt_id"] for e in plan.events if e.table == "payment_attempt"})
    assert status == intent_statuses[-1]
    assert created_at == datetime(2025, 10, 14, 13, 15)          # 20:15 VN stored as 13:15 UTC
    assert attempt_count == n_attempts
    assert active == f"{plan.payment_id}_{n_attempts}"

    pmd = pg.execute(
        "SELECT payment_method_data FROM payment_attempt WHERE attempt_id = %s", [f"{plan.payment_id}_1"]
    ).fetchone()[0]
    assert pmd["card"]["card_isin"] in {b.bin for b in card_world.bins}


def test_enum_columns_are_cast(pg, cfg, merchants, card_world):
    arrival = Arrival(0, 0, vn_datetime(date(2025, 10, 14), 20), merchants[0])
    plan = simulate_order(cfg, card_world, arrival, np.random.default_rng([SEED, 1]))
    attempt_insert = next(e for e in plan.events if e.op == "insert" and e.table == "payment_attempt")
    rendered = build_statement(attempt_insert)[0].as_string(pg)
    for enum in ('"AttemptStatus"', '"Currency"', '"AuthenticationType"', '"CaptureMethod"', '"RoutingApproach"'):
        assert f"::{enum}" in rendered


def test_one_day_backfill_row_counts(pg, cfg):
    stats = run_backfill(cfg, SEED, date(2025, 10, 14), date(2025, 10, 15), PostgresSink(pg))
    counts = count_rows(pg)
    world = build_world(cfg, SEED)
    test_ids = [m.merchant_id for m in cfg.test_merchants]
    sandbox_cids = [s.merchant_connector_id for s in world.sandbox_accounts]
    prod_intents = pg.execute(
        "SELECT count(*) FROM payment_intent pi "
        "LEFT JOIN payment_attempt pa ON pi.active_attempt_id = pa.attempt_id "
        "WHERE NOT (pi.merchant_id = ANY(%s::text[])) "
        "AND NOT (COALESCE(pa.merchant_connector_id, '') = ANY(%s::text[]))",
        [test_ids, sandbox_cids],
    ).fetchone()[0]
    assert prod_intents == stats.orders + stats.double_charges
    assert counts["payment_intent"] > prod_intents
    assert counts["payment_attempt"] >= counts["payment_intent"]


def test_sink_commits_only_on_flush(pg, pg_dsn, cfg):
    sink = PostgresSink(pg)
    sim = _Collect()
    run_backfill(cfg, SEED, date(2025, 10, 14), date(2025, 10, 15), sim)
    for event in sim.events:                       # one day is well above the old 5000-statement batch
        sink.write(event)
    with psycopg.connect(pg_dsn) as other:
        assert count_rows(other) == {t: 0 for t in TABLES}
    assert sink.statements == {}
    sink.flush()
    inserts = sum(1 for e in sim.events if e.op == "insert" and e.table == "payment_attempt")
    assert sink.statements["public.payment_attempt.insert"] == inserts
    assert sum(sink.statements.values()) == len(sim.events)


def test_tables_enum_casts_and_json_columns_match_postgres_catalog(pg):
    expected_tables = (
        "payment_intent",
        "payment_attempt",
        "merchant_account",
        "business_profile",
        "merchant_connector_account",
        "gateway_status_map",
        "captures",
        "refund",
        "dispute",
        "customers",
        "address",
        "blocklist",
        "fraud_check",
    )
    assert set(TABLES) == set(expected_tables)

    rows = pg.execute(
        """SELECT table_name, column_name, data_type, udt_name
        FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = ANY(%s)""",
        [list(expected_tables)],
    ).fetchall()
    pg_enums = {(t, c): udt for t, c, dtype, udt in rows if dtype == "USER-DEFINED"}
    pg_jsons = {(t, c) for t, c, dtype, _ in rows if dtype in ("json", "jsonb")}
    assert ENUM_CASTS == pg_enums
    assert ("fraud_check", "last_step") not in ENUM_CASTS
    assert pg_jsons <= JSON_COLUMNS

    # _adapt must keep Python lists intact unless the column is JSON/JSONB.
    assert _adapt("payment_attempt", "metadata", [1, 2]) == [1, 2]
    wrapped = _adapt("merchant_account", "primary_business_details", [{"country": "VN"}])
    assert wrapped.obj == [{"country": "VN"}]


def test_world_init_atomic_and_independent_of_blocklist(pg):
    assert not world_initialized(pg)
    at = datetime(2025, 9, 30, 16, 59, 59, tzinfo=timezone.utc)
    ev = Event(
        at,
        "insert",
        "merchant_account",
        {"merchant_id": "m_init"},
        {
            "primary_business_details": [{"country": "VN", "business": "retail"}],
            "created_at": at,
            "modified_at": at,
            "organization_id": "default_org",
            "publishable_key": "pk_m_init",
        },
    )
    write_world_init(pg, [ev])
    assert world_initialized(pg)
    # Re-running with identical key is idempotent (ON CONFLICT DO NOTHING).
    write_world_init(pg, [ev])
    assert count_rows(pg)["merchant_account"] == 1


class _Collect:
    def __init__(self):
        self.events = []

    def write(self, event):
        self.events.append(event)

    def flush(self):
        pass
