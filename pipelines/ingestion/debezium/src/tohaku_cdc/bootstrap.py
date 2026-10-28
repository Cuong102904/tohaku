"""Prepare the source for CDC. Safe to re-run: it only creates what is missing and never drops."""

from __future__ import annotations

from collections.abc import Callable

import psycopg
from psycopg import sql

from tohaku_cdc.policy import HEARTBEAT_TABLE, ColumnPolicy
from tohaku_cdc.settings import CdcError, Settings, read_secret
from tohaku_cdc.source import (
    HEARTBEAT_PRIVILEGES,
    SourceReport,
    _rows,
    collect_facts,
    connect_source,
    evaluate_source,
    inspect_source,
)


def _table(qualified: str) -> sql.Identifier:
    schema, _, name = qualified.partition(".")
    return sql.Identifier(schema, name)


def _create_role(conn, settings: Settings) -> None:
    """Create the runtime role; an existing one is left untouched, password included."""
    exists = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (settings.source_user,)).fetchone()
    if exists:
        return
    password = read_secret(settings.source_password_file)
    # Send a SCRAM verifier, not the password, so a statement log on the source cannot leak it.
    verifier = conn.pgconn.encrypt_password(password.encode(), settings.source_user.encode()).decode()
    conn.execute(sql.SQL("CREATE ROLE {} LOGIN REPLICATION NOSUPERUSER PASSWORD {}").format(
        sql.Identifier(settings.source_user), sql.Literal(verifier)))


def _apply_ddl(conn, settings: Settings, policy: ColumnPolicy, publication_exists: bool,
               replica_identity: dict[str, str]) -> None:
    role = sql.Identifier(settings.source_user)
    business = [t for t in policy.tables if t != HEARTBEAT_TABLE]
    conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                 (f"{settings.source_database}:{settings.publication_name}",))
    # Give up after 5 s instead of queueing behind a long query: a waiting ACCESS EXCLUSIVE request
    # would block every new query on the table behind it.
    conn.execute("SET LOCAL lock_timeout = '5s'")
    _create_role(conn, settings)
    conn.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(sql.Identifier(settings.source_database), role))
    for schema in sorted({t.split(".")[0] for t in business}):
        conn.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(sql.Identifier(schema), role))
    for table in business:
        conn.execute(sql.SQL("GRANT SELECT ON TABLE {} TO {}").format(_table(table), role))

    heartbeat_schema, _, _ = HEARTBEAT_TABLE.partition(".")
    conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(heartbeat_schema)))
    conn.execute(sql.SQL("CREATE TABLE IF NOT EXISTS {} (id integer PRIMARY KEY, updated_at timestamptz NOT NULL)")
                 .format(_table(HEARTBEAT_TABLE)))
    conn.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(sql.Identifier(heartbeat_schema), role))
    conn.execute(sql.SQL("GRANT {} ON TABLE {} TO {}").format(
        sql.SQL(", ").join(sql.SQL(p) for p in HEARTBEAT_PRIVILEGES), _table(HEARTBEAT_TABLE), role))

    if not publication_exists:
        conn.execute(sql.SQL("CREATE PUBLICATION {} FOR TABLE {}").format(
            sql.Identifier(settings.publication_name),
            sql.SQL(", ").join(_table(t) for t in policy.tables)))
    for table in business:
        if replica_identity.get(table) != "f":  # ALTER takes ACCESS EXCLUSIVE even when nothing changes
            conn.execute(sql.SQL("ALTER TABLE {} REPLICA IDENTITY FULL").format(_table(table)))


def _ensure_slot(conn, settings: Settings, slot_owner_verified: Callable[[], bool]) -> None:
    existing = next((row for row in _rows(conn, "slots") if row[0] == settings.slot_name), None)
    if existing is None:
        conn.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (settings.slot_name,))
        return
    active = existing[4]
    pid = existing[6] if len(existing) > 6 else None
    if active and not slot_owner_verified():
        raise CdcError(
            "SLOT_IN_USE",
            f"Slot {settings.slot_name} is active and its consumer could not be verified as the CDC "
            "connector; refusing to touch it",
        )
    if active and pid is not None:
        # Connect knowing our connector is not enough: the process holding the slot must be our login.
        holder = conn.execute("SELECT usename FROM pg_stat_activity WHERE pid = %s", (pid,)).fetchone()
        if holder is None or holder[0] != settings.source_user:
            raise CdcError(
                "SLOT_IN_USE",
                f"Slot {settings.slot_name} is held by a different login than {settings.source_user}; "
                "refusing to touch it",
            )


def bootstrap_source(
    settings: Settings,
    policy: ColumnPolicy,
    *,
    slot_owner_verified: Callable[[], bool] = lambda: False,
    connect: Callable[..., psycopg.Connection] = connect_source,
) -> SourceReport:
    """Create what CDC needs on the source, then return the 'ready' preflight of the runtime login."""
    admin = connect(settings, as_admin=True)
    try:
        facts = collect_facts(admin, settings, policy)
        prepare = evaluate_source(facts, policy, settings, phase="prepare")
        if not prepare.ok:
            failing = ", ".join(c.code for c in prepare.checks if not c.ok)
            raise CdcError("PREFLIGHT_FAILED", f"Source is not ready for bootstrap; failing checks: {failing}")
        with admin.transaction():
            _apply_ddl(admin, settings, policy, publication_exists=facts.publication_tables is not None,
                       replica_identity=facts.replica_identity)
        # A logical slot cannot be created inside a transaction that has already written.
        _ensure_slot(admin, settings, slot_owner_verified)
    finally:
        admin.close()
    return inspect_source(settings, policy, phase="ready", connect=connect)
