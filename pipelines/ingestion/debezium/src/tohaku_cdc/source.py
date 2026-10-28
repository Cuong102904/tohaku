"""Read-only inspection of the source PostgreSQL: is it ready for CDC?"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import psycopg

from tohaku_cdc.policy import (
    HEARTBEAT_TABLE,
    ColumnPolicy,
    ColumnRule,
    business_policy,
    validate_schema,
)
from tohaku_cdc.settings import CdcError, CheckResult, Settings, read_secret

Phase = Literal["prepare", "ready"]

SQL_FILE = Path(__file__).resolve().parents[2] / "postgres" / "inspect.sql"
EXPECTED_VERSION_NUM = 170011
MIN_SLOTS = 4
MIN_WAL_SENDERS = 4
HEARTBEAT_PRIVILEGES = ("SELECT", "INSERT", "UPDATE")


@dataclass(frozen=True)
class SlotInfo:
    name: str
    plugin: str | None
    slot_type: str
    database: str | None
    active: bool
    wal_status: str | None
    active_pid: int | None = None  # the walsender process holding the slot, when it is active


@dataclass(frozen=True)
class RoleInfo:
    name: str
    superuser: bool
    replication: bool
    can_login: bool


@dataclass(frozen=True)
class SourceFacts:
    """Everything preflight needs to know, read from the source in one pass."""

    server_version_num: int
    server_encoding: str
    in_recovery: bool
    current_lsn: str | None
    wal_level: str
    max_replication_slots: int
    max_wal_senders: int
    wal_budget_bytes: int | None  # None means max_slot_wal_keep_size = -1 (unlimited)
    output_plugin_libraries: str | None  # None when the server has no such setting
    slots: tuple[SlotInfo, ...]
    publication_tables: tuple[str, ...] | None  # None when our publication does not exist
    columns: dict[str, tuple[ColumnRule, ...]]
    primary_keys: dict[str, tuple[str, ...]]
    replica_identity: dict[str, str]
    role: RoleInfo | None
    privileges: dict[str, bool | None]  # keys like "table:public.payment_intent:SELECT"


@dataclass(frozen=True)
class SourceReport:
    checks: tuple[CheckResult, ...]
    server_version_num: int
    current_lsn: str | None
    ok: bool


def _check(code: str, ok: bool, message: str) -> CheckResult:
    return CheckResult(code, ok, message)


def _plugin_whitelisted(libraries: str | None) -> bool:
    if libraries is None:
        return True  # older minor versions have no such setting, so nothing restricts pgoutput
    return "pgoutput" in {item.strip().lower() for item in libraries.split(",")}


def _plugin_check(libraries: str | None) -> CheckResult:
    if libraries is None:
        # The setting is hidden from non-superusers (and absent on older servers), so a plain
        # runtime login cannot see it; the 'prepare' phase runs as the admin and does.
        return _check("OUTPUT_PLUGIN", True, "output_plugin_libraries is not visible to this login; not restricted from here")
    if _plugin_whitelisted(libraries):
        return _check("OUTPUT_PLUGIN", True, f"pgoutput is whitelisted ({libraries})")
    return _check("OUTPUT_PLUGIN", False, f"pgoutput is not in output_plugin_libraries ({libraries!r})")


def _slot_check(facts: SourceFacts, settings: Settings, phase: Phase) -> CheckResult:
    ours = next((s for s in facts.slots if s.name == settings.slot_name), None)
    if ours is None:
        return _check("SLOT", phase == "prepare",
                      f"Slot {settings.slot_name} does not exist yet"
                      + (": bootstrap will create it" if phase == "prepare" else ""))
    problems = []
    if ours.slot_type != "logical":
        problems.append(f"type is {ours.slot_type}")
    if ours.plugin != "pgoutput":
        problems.append(f"plugin is {ours.plugin}")
    if ours.database != settings.source_database:
        problems.append("it belongs to another database")
    if ours.wal_status == "lost":
        problems.append("its WAL has been lost")
    if problems:
        return _check("SLOT", False, f"Slot {settings.slot_name} cannot be used: {', '.join(problems)}")
    return _check("SLOT", True, f"Slot {settings.slot_name} exists ({'active' if ours.active else 'inactive'})")


def _publication_check(facts: SourceFacts, policy: ColumnPolicy, settings: Settings, phase: Phase) -> CheckResult:
    name = settings.publication_name
    if facts.publication_tables is None:
        return _check("PUBLICATION", phase == "prepare",
                      f"Publication {name} does not exist yet"
                      + (": bootstrap will create it" if phase == "prepare" else ""))
    if set(facts.publication_tables) != set(policy.tables):
        return _check("PUBLICATION", False,
                      f"Publication {name} does not publish exactly {sorted(policy.tables)}; bootstrap will not overwrite it")
    return _check("PUBLICATION", True, f"Publication {name} publishes the expected tables")


def _needed_privileges(policy: ColumnPolicy) -> list[str]:
    needed = [f"schema:{schema}:USAGE" for schema in sorted({t.split(".")[0] for t in policy.tables})]
    for table in policy.tables:
        privileges = HEARTBEAT_PRIVILEGES if table == HEARTBEAT_TABLE else ("SELECT",)
        needed += [f"table:{table}:{p}" for p in privileges]
    return needed


def evaluate_source(facts: SourceFacts, policy: ColumnPolicy, settings: Settings, *, phase: Phase) -> SourceReport:
    """Judge the facts. 'prepare' runs before bootstrap, 'ready' before registering the connector."""
    view = policy if phase == "ready" else business_policy(policy)
    checks = [
        _check("VERSION", facts.server_version_num == EXPECTED_VERSION_NUM,
               f"server_version_num is {facts.server_version_num}, expected {EXPECTED_VERSION_NUM}"),
        _check("ENCODING", facts.server_encoding == "UTF8", f"server_encoding is {facts.server_encoding}"),
        _check("PRIMARY", not facts.in_recovery,
               "Server is a standby; CDC needs the primary" if facts.in_recovery else "Server is a primary"),
        _check("WAL_LEVEL", facts.wal_level == "logical", f"wal_level is {facts.wal_level}, expected logical"),
        _plugin_check(facts.output_plugin_libraries),
        _check("SLOT_CAPACITY", facts.max_replication_slots >= MIN_SLOTS,
               f"max_replication_slots is {facts.max_replication_slots}, need at least {MIN_SLOTS}"),
        _check("WAL_SENDERS", facts.max_wal_senders >= MIN_WAL_SENDERS,
               f"max_wal_senders is {facts.max_wal_senders}, need at least {MIN_WAL_SENDERS}"),
    ]
    ours_exists = any(s.name == settings.slot_name for s in facts.slots)
    free = facts.max_replication_slots - len(facts.slots)
    checks.append(_check("SLOT_FREE", ours_exists or free >= 1,
                         f"{free} free replication slot(s); creating {settings.slot_name} needs one"))
    checks.append(_check("WAL_BUDGET", facts.wal_budget_bytes is not None,
                         "max_slot_wal_keep_size is unlimited (-1); set a finite budget to protect the source disk"
                         if facts.wal_budget_bytes is None else f"max_slot_wal_keep_size is {facts.wal_budget_bytes} bytes"))

    checks.extend(validate_schema({t: facts.columns[t] for t in view.tables if t in facts.columns}, view))
    bad_keys = [t for t in view.tables if facts.primary_keys.get(t) != view.keys[t]]
    checks.append(_check("PRIMARY_KEY", not bad_keys,
                         f"Primary key differs from the reviewed one on: {', '.join(bad_keys)}" if bad_keys
                         else "Primary keys match the reviewed manifest"))
    checks.append(_publication_check(facts, policy, settings, phase))
    checks.append(_slot_check(facts, settings, phase))

    if phase == "ready":
        business = [t for t in policy.tables if t != HEARTBEAT_TABLE]
        not_full = [t for t in business if facts.replica_identity.get(t) != "f"]
        checks.append(_check("REPLICA_IDENTITY", not not_full,
                             f"REPLICA IDENTITY is not FULL on: {', '.join(not_full)}" if not_full
                             else "REPLICA IDENTITY is FULL on both business tables"))
        role = facts.role
        role_ok = role is not None and role.can_login and role.replication and not role.superuser
        checks.append(_check("ROLE", role_ok,
                             "Runtime role must be LOGIN REPLICATION and not superuser" if not role_ok
                             else f"Role {role.name} is a plain LOGIN REPLICATION role"))
        missing = [k.split(":", 1)[1] for k in _needed_privileges(policy) if facts.privileges.get(k) is not True]
        checks.append(_check("PRIVILEGES", not missing,
                             f"Missing privileges: {', '.join(missing)}" if missing else "All required privileges are granted"))

    return SourceReport(tuple(checks), facts.server_version_num, facts.current_lsn, all(c.ok for c in checks))


def _load_queries(path: Path) -> dict[str, str]:
    """Split inspect.sql into its named queries."""
    queries: dict[str, str] = {}
    for block in re.split(r"^-- name: ", path.read_text(encoding="utf-8"), flags=re.M)[1:]:
        name, _, body = block.partition("\n")
        queries[name.strip()] = body.strip().rstrip(";").strip()
    return queries


QUERIES = _load_queries(SQL_FILE)

_UNIT_BYTES = {"B": 1, "kB": 1024, "8kB": 8192, "MB": 1024**2, "GB": 1024**3}


def connect_source(settings: Settings, *, as_admin: bool = False) -> psycopg.Connection:
    """Open an autocommit connection; failures never echo driver text (it can carry secrets)."""
    if as_admin:
        if not settings.admin_user or settings.admin_password_file is None:
            raise CdcError("CONFIG_MISSING", "TOHAKU_ADMIN_USER and TOHAKU_ADMIN_PASSWORD_FILE are required")
        user, password_file = settings.admin_user, settings.admin_password_file
    else:
        user, password_file = settings.source_user, settings.source_password_file
    password = read_secret(password_file)
    try:
        return psycopg.connect(
            host=settings.source_host, port=settings.source_port, dbname=settings.source_database,
            user=user, password=password, sslmode=settings.source_sslmode, connect_timeout=5,
            autocommit=True, application_name="tohaku-cdc",
        )
    except psycopg.OperationalError:
        raise CdcError(
            "SOURCE_UNREACHABLE",
            "Cannot connect to the source database: check the host is reachable from this container "
            "and the credentials are correct",
        ) from None


def _rows(conn, name: str, params=None) -> list[tuple]:
    return conn.execute(QUERIES[name], params).fetchall()


def _budget_bytes(setting: str, unit: str | None) -> int | None:
    value = int(setting)
    return None if value < 0 else value * _UNIT_BYTES[unit or "MB"]


def collect_facts(conn, settings: Settings, policy: ColumnPolicy) -> SourceFacts:
    """Read the source once, with SELECT statements only."""
    config = {name: (value, unit) for name, value, unit in _rows(conn, "settings")}
    in_recovery, lsn = _rows(conn, "state")[0]
    role_rows = _rows(conn, "role")
    tables = list(policy.tables)

    columns: dict[str, list[ColumnRule]] = {}
    for table, name, pg_type, nullable in _rows(conn, "columns", (tables,)):
        columns.setdefault(table, []).append(ColumnRule(name, pg_type, nullable, True, "observed in source"))

    published = None
    if _rows(conn, "publication_exists", (settings.publication_name,)):
        published = tuple(sorted(r[0] for r in _rows(conn, "publication_tables", (settings.publication_name,))))

    schemas = sorted({t.split(".")[0] for t in tables})
    privileges = dict(_rows(conn, "schema_privileges", (schemas,)))
    privileges.update(_rows(conn, "table_privileges", (tables, list(HEARTBEAT_PRIVILEGES))))

    return SourceFacts(
        server_version_num=int(config["server_version_num"][0]),
        server_encoding=config["server_encoding"][0],
        in_recovery=bool(in_recovery),
        current_lsn=lsn,
        wal_level=config["wal_level"][0],
        max_replication_slots=int(config["max_replication_slots"][0]),
        max_wal_senders=int(config["max_wal_senders"][0]),
        wal_budget_bytes=_budget_bytes(*config["max_slot_wal_keep_size"]),
        output_plugin_libraries=config["output_plugin_libraries"][0] if "output_plugin_libraries" in config else None,
        slots=tuple(SlotInfo(*row) for row in _rows(conn, "slots")),
        publication_tables=published,
        columns={t: tuple(rules) for t, rules in columns.items()},
        primary_keys={t: tuple(cols) for t, cols in _rows(conn, "primary_keys", (tables,))},
        replica_identity=dict(_rows(conn, "replica_identity", (tables,))),
        role=RoleInfo(*role_rows[0]) if role_rows else None,
        privileges=privileges,
    )


def inspect_source(
    settings: Settings,
    policy: ColumnPolicy,
    *,
    phase: Phase,
    connect: Callable[..., psycopg.Connection] = connect_source,
) -> SourceReport:
    """Preflight. 'prepare' runs before the runtime role exists, so it uses the admin login if given."""
    use_admin = phase == "prepare" and bool(settings.admin_user)
    conn = connect(settings, as_admin=use_admin)
    try:
        facts = collect_facts(conn, settings, policy)
    finally:
        conn.close()
    return evaluate_source(facts, policy, settings, phase=phase)
