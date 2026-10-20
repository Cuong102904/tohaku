from datetime import date, datetime, timedelta

import numpy as np
import psycopg
import pytest

from tests.conftest import SEED
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.lifecycle import simulate_order
from tohaku_sim.clock import vn_datetime
from tohaku_sim.engine import run_backfill
from tohaku_sim.writers.postgres import PostgresSink, build_statement, count_rows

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
    assert counts["payment_intent"] == stats.orders
    assert counts["payment_attempt"] >= stats.orders


def test_sink_commits_only_on_flush(pg, pg_dsn, cfg):
    sink = PostgresSink(pg)
    sim = _Collect()
    run_backfill(cfg, SEED, date(2025, 10, 14), date(2025, 10, 15), sim)
    for event in sim.events:                       # one day is well above the old 5000-statement batch
        sink.write(event)
    with psycopg.connect(pg_dsn) as other:
        assert count_rows(other) == {"payment_intent": 0, "payment_attempt": 0}
    assert sink.statements == {}
    sink.flush()
    inserts = sum(1 for e in sim.events if e.op == "insert" and e.table == "payment_attempt")
    assert sink.statements["public.payment_attempt.insert"] == inserts
    assert sum(sink.statements.values()) == len(sim.events)


class _Collect:
    def __init__(self):
        self.events = []

    def write(self, event):
        self.events.append(event)

    def flush(self):
        pass
