"""Explain one generated order (spec §6.4).

The order is re-simulated from its (hour_index, k) key with notes switched on. Notes never
draw random numbers, so the re-simulated plan equals the one the backfill wrote.
"""
from __future__ import annotations

import csv
import gzip
from datetime import date, datetime
from pathlib import Path

import psycopg

from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.lifecycle import OrderPlan
from tohaku_sim.clock import VN_TZ, vn_datetime
from tohaku_sim.config import SimConfig
from tohaku_sim.engine import World, replay_order

Notes = list[tuple[datetime, str]]


def read_run_info(answers_dir: Path) -> dict[str, str]:
    with open(answers_dir / "run_info.csv", encoding="utf-8") as f:
        (row,) = list(csv.DictReader(f))
    return row


def find_order(answers_dir: Path, ref: str) -> tuple[str, int, int, str]:
    """Resolve a payment_id or `demo:<path>` to (payment_id, hour_index, k, path)."""
    if ref.startswith("demo:"):
        wanted = ref.removeprefix("demo:")
        with open(answers_dir / "demo_orders.csv", encoding="utf-8") as f:
            demo = {r["path"]: r["payment_id"] for r in csv.DictReader(f)}
        if wanted not in demo:
            raise KeyError(f"no demo order for path {wanted!r}; known: {', '.join(demo)}")
        ref = demo[wanted]
    with gzip.open(answers_dir / "orders_index.csv.gz", "rt", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row["payment_id"] == ref:
                return ref, int(row["hour_index"]), int(row["k"]), row["path"]
    raise KeyError(f"payment {ref!r} is not in the orders index of {answers_dir}")


def resimulate(
    cfg: SimConfig,
    world: World,
    seed: int,
    hour_index: int,
    k: int,
    *,
    run_from: date | None = None,
) -> tuple[Arrival, OrderPlan, Notes]:
    notes: Notes = []
    arrival, plan = replay_order(
        cfg, world, seed, run_from or cfg.window_start, hour_index, k, notes=notes
    )
    return arrival, plan, notes


def _row_id(key: dict[str, str]) -> str:
    for field in (
        "attempt_id",
        "capture_id",
        "refund_id",
        "dispute_id",
        "frm_id",
        "address_id",
        "customer_id",
        "payment_id",
    ):
        if key.get(field):
            return key[field]
    return next(iter(key.values()), "")


def expected_final_states(plan: OrderPlan, run_to_exclusive: date) -> dict[str, str]:
    """Last status of the intent and each attempt among the events the backfill actually wrote."""
    end = vn_datetime(run_to_exclusive)
    states: dict[str, str] = {}
    for e in plan.events:
        if e.table in ("payment_intent", "payment_attempt") and e.at < end and "status" in e.values:
            states[_row_id(e.key)] = str(e.values["status"])
    return states


def db_final_states(conn: psycopg.Connection, payment_id: str) -> dict[str, str]:
    rows = conn.execute(
        "SELECT payment_id, status::text FROM payment_intent WHERE payment_id = %s "
        "UNION ALL SELECT attempt_id, status::text FROM payment_attempt WHERE payment_id = %s",
        [payment_id, payment_id],
    ).fetchall()
    return dict(rows)


def format_trace(
    plan: OrderPlan, path: str, notes: Notes, run_to_exclusive: date, db_states: dict[str, str] | None,
) -> str:
    end = vn_datetime(run_to_exclusive)
    rows: list[tuple[datetime, int, str]] = [(at, 0, f"  why: {text}") for at, text in notes]
    for e in plan.events:
        status = e.values.get("status", "")
        late = "" if e.at < end else "   (after run window: not written)"
        rows.append((e.at, 1, f"  {e.op:6} {e.table:15} {_row_id(e.key):34} {status}{late}"))
    lines = [f"payment {plan.payment_id}   path {path}", ""]
    lines += [f"{at.astimezone(VN_TZ):%Y-%m-%d %H:%M:%S}{text}" for at, _, text in sorted(rows, key=lambda r: r[:2])]
    if db_states is not None:
        expected = expected_final_states(plan, run_to_exclusive)
        lines.append("")
        if expected == db_states:
            lines.append("MATCH: final states in the DB equal the re-simulated order")
        else:
            lines.append("MISMATCH between the DB and the re-simulated order:")
            for row_id in sorted(set(expected) | set(db_states)):
                lines.append(f"  {row_id:34} expected {expected.get(row_id)!s:24} db {db_states.get(row_id)!s}")
    return "\n".join(lines)
