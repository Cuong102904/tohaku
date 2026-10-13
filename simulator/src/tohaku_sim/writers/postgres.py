"""Write ledger events into the Hyperswitch OLTP schema: one SQL statement per event.

Each update stays a separate statement so CDC sees every state change (docs/05 §13.1).
Statements are committed in batches for speed.
"""
from __future__ import annotations

from datetime import datetime
from functools import cache

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from tohaku_sim.clock import to_db_timestamp
from tohaku_sim.ledger.events import Event

TABLES = ("payment_intent", "payment_attempt")

ENUM_CASTS: dict[tuple[str, str], str] = {
    ("payment_intent", "status"): "IntentStatus",
    ("payment_intent", "currency"): "Currency",
    ("payment_attempt", "status"): "AttemptStatus",
    ("payment_attempt", "currency"): "Currency",
    ("payment_attempt", "authentication_type"): "AuthenticationType",
    ("payment_attempt", "capture_method"): "CaptureMethod",
    ("payment_attempt", "routing_approach"): "RoutingApproach",
}


def _adapt(value: object) -> object:
    if isinstance(value, datetime):
        return to_db_timestamp(value)
    if isinstance(value, dict):
        return Jsonb(value)
    return value


def _placeholder(table: str, column: str) -> sql.Composable:
    enum = ENUM_CASTS.get((table, column))
    return sql.SQL("%s") if enum is None else sql.SQL("%s::") + sql.Identifier(enum)


@cache
def _insert_sql(table: str, columns: tuple[str, ...]) -> sql.Composed:
    return sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        sql.Identifier(table),
        sql.SQL(", ").join(map(sql.Identifier, columns)),
        sql.SQL(", ").join(_placeholder(table, c) for c in columns),
    )


@cache
def _update_sql(table: str, columns: tuple[str, ...], keys: tuple[str, ...]) -> sql.Composed:
    return sql.SQL("UPDATE {} SET {} WHERE {}").format(
        sql.Identifier(table),
        sql.SQL(", ").join(sql.SQL("{} = ").format(sql.Identifier(c)) + _placeholder(table, c) for c in columns),
        sql.SQL(" AND ").join(sql.SQL("{} = %s").format(sql.Identifier(k)) for k in keys),
    )


def build_statement(event: Event) -> tuple[sql.Composed, list]:
    if event.op == "insert":
        row = {**event.key, **event.values}
        columns = tuple(row)
        return _insert_sql(event.table, columns), [_adapt(row[c]) for c in columns]
    columns, keys = tuple(event.values), tuple(event.key)
    params = [_adapt(event.values[c]) for c in columns] + [event.key[k] for k in keys]
    return _update_sql(event.table, columns, keys), params


class PostgresSink:
    def __init__(self, conn: psycopg.Connection, batch_size: int = 5000) -> None:
        self._conn = conn
        self._batch_size = batch_size
        self._pending = 0

    def write(self, event: Event) -> None:
        statement, params = build_statement(event)
        self._conn.execute(statement, params)
        self._pending += 1
        if self._pending >= self._batch_size:
            self.flush()

    def flush(self) -> None:
        self._conn.commit()
        self._pending = 0


def count_rows(conn: psycopg.Connection) -> dict[str, int]:
    return {
        t: conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(t))).fetchone()[0]
        for t in TABLES
    }


def truncate(conn: psycopg.Connection) -> None:
    conn.execute("TRUNCATE payment_intent, payment_attempt")
    conn.commit()
