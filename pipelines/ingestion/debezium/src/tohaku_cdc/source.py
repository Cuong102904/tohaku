"""Read-only inspection of the handed-over PostgreSQL source."""

from typing import Literal

import psycopg
from psycopg.rows import dict_row

from .policy import ColumnPolicy, ColumnRule, validate_schema
from .settings import CdcError, CheckResult, Settings, SourceReport, read_password


def connect_source(settings: Settings, *, admin=False, autocommit=False):
    if admin and not (settings.admin_user and settings.admin_password_file):
        raise CdcError("CONFIG", "Bootstrap credentials are required for prepare")
    return psycopg.connect(
        host=settings.source_host,
        port=settings.source_port,
        dbname=settings.source_database,
        user=settings.admin_user if admin else settings.source_user,
        password=read_password(
            settings.admin_password_file if admin else settings.source_password_file
        ),
        sslmode=settings.source_sslmode,
        connect_timeout=10,
        row_factory=dict_row,
        autocommit=autocommit,
    )


def publication_detail(
    cur, name: str, policy: ColumnPolicy
) -> tuple[Literal["missing", "exact", "upgradeable", "incompatible"], tuple[str, ...]]:
    """Classify publication vs policy tables without accepting foreign tables or filters."""
    cur.execute(
        """SELECT p.pubinsert,p.pubupdate,p.pubdelete,p.puballtables,
        EXISTS(SELECT 1 FROM pg_publication_namespace n WHERE n.pnpubid=p.oid) AS schema_publication
        FROM pg_publication p WHERE p.pubname=%s""",
        (name,),
    )
    flags = cur.fetchone()
    if not flags:
        return "missing", ()
    cur.execute(
        """SELECT n.nspname || '.' || c.relname AS name,
        r.prqual IS NOT NULL AS filtered,r.prattrs IS NOT NULL AS column_list
        FROM pg_publication_rel r JOIN pg_publication p ON p.oid=r.prpubid
        JOIN pg_class c ON c.oid=r.prrelid JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE p.pubname=%s""",
        (name,),
    )
    rows = cur.fetchall()
    base_ok = (
        all(flags[k] for k in ("pubinsert", "pubupdate", "pubdelete"))
        and not flags["puballtables"]
        and not flags["schema_publication"]
        and all(not r["filtered"] and not r["column_list"] for r in rows)
    )
    if not base_ok:
        return "incompatible", ()
    expected = set(policy.tables) | {"cdc.heartbeat"}
    actual = {r["name"] for r in rows}
    if actual == expected:
        return "exact", ()
    if actual < expected:
        return "upgradeable", tuple(sorted(expected - actual))
    return "incompatible", ()


def publication_state(cur, name, policy):
    """Require explicit tables with INSERT/UPDATE/DELETE and every column and row published."""
    status, _ = publication_detail(cur, name, policy)
    return status != "missing", status == "exact"


def table_privileges(cur, user, table, privileges):
    results = []
    for privilege in privileges:
        cur.execute(
            "SELECT has_table_privilege(%s,to_regclass(%s),%s) AS ok", (user, table, privilege)
        )
        results.append(bool(cur.fetchone()["ok"]))
    return all(results)


def evaluate_source(
    state: dict, policy: ColumnPolicy, *, phase: Literal["prepare", "ready"]
) -> SourceReport:
    if phase not in {"prepare", "ready"}:
        raise CdcError("CONFIG", "Invalid preflight phase")
    if phase == "prepare" and not state.get("heartbeat_exists", True):
        # Bootstrap creates cdc.heartbeat; before that only the source tables are compared.
        policy = ColumnPolicy(
            {t: c for t, c in policy.tables.items() if t != "cdc.heartbeat"},
            {t: k for t, k in policy.keys.items() if t != "cdc.heartbeat"},
            {t: k for t, k in policy.message_keys.items() if t != "cdc.heartbeat"},
        )
        state = {**state, "keys": {t: k for t, k in state["keys"].items() if t != "cdc.heartbeat"}}
    checks = list(validate_schema(state["columns"], policy))

    def check(code, ok, message):
        checks.append(CheckResult(code, bool(ok), message))

    check("VERSION", state["version"] == 170011, "PostgreSQL must be 17.11")
    check("ENCODING", state["encoding"] == "UTF8", "Database encoding must be UTF8")
    check("PRIMARY", not state["recovery"], "Source must be primary")
    check("WAL_LEVEL", state["wal_level"] == "logical", "wal_level must be logical")
    if state["plugins"] is None and phase == "ready":
        # The runtime role cannot read the setting; an existing pgoutput slot proves it is allowed.
        check("PGOUTPUT", state["slot"] and state["slot_compatible"], "pgoutput must be allowed")
    else:
        check(
            "PGOUTPUT",
            "pgoutput" in [p.strip() for p in (state["plugins"] or "").split(",")],
            "pgoutput must be allowed",
        )
    check(
        "WAL_BUDGET",
        state["wal_budget"] not in {"-1", "0"},
        "Slot WAL budget must be finite and positive",
    )
    check("PRIMARY_KEY", state["keys"] == policy.keys, "Primary keys must match reviewed policy")
    check(
        "SLOT_OWNERSHIP",
        state["slot_compatible"]
        and (not state.get("slot_active", False) or state.get("active_slot_owned", False)),
        "Existing slot must match the source and have a verified consumer",
    )
    check(
        "SLOT_CAPACITY",
        state["slots"] >= 4 and (state["slot"] or state["slot_count"] < state["slots"]),
        "At least four slots and free capacity required",
    )
    check(
        "SENDER_CAPACITY",
        state["senders"] >= 4
        and (
            state["sender_count"] < state["senders"]
            or (state["slot"] and state.get("active_slot_owned", False))
        ),
        "At least four WAL senders and free capacity required",
    )
    if phase == "prepare" and state.get("publication_exists"):
        check(
            "PUBLICATION",
            state["publication"],
            "Existing publication must capture every row, column and INSERT/UPDATE/DELETE",
        )
    if phase == "prepare" and state.get("heartbeat_exists"):
        check(
            "HEARTBEAT", state["heartbeat"], "Existing heartbeat must match the technical contract"
        )
    if phase == "ready":
        check(
            "PRIVILEGES",
            state["privileges"],
            "Runtime requires LOGIN REPLICATION NOSUPERUSER and source grants",
        )
        check(
            "PUBLICATION",
            state["publication"],
            "Publication must contain exactly the reviewed source tables and heartbeat",
        )
        check("HEARTBEAT", state["heartbeat"], "Heartbeat schema must match the technical contract")
        check("SLOT", state["slot"], "Logical slot must exist")
        check(
            "REPLICA_IDENTITY",
            all(state["identities"].get(t) == "f" for t in policy.tables),
            "Source tables require REPLICA IDENTITY FULL",
        )
    return SourceReport(tuple(checks), state["version"], state["lsn"], all(c.ok for c in checks))


def inspect_connection(conn, settings, policy, *, phase):
    with conn.cursor() as cur:
        cur.execute("""SELECT current_setting('server_version_num')::int AS version,
            current_setting('server_encoding') AS encoding, pg_is_in_recovery() AS recovery,
            current_setting('wal_level') AS wal_level,
            (SELECT setting FROM pg_settings WHERE name='output_plugin_libraries') AS plugins,
            current_setting('max_replication_slots')::int AS slots,
            current_setting('max_wal_senders')::int AS senders,
            current_setting('max_slot_wal_keep_size') AS wal_budget,
            (SELECT count(*) FROM pg_replication_slots) AS slot_count,
            (SELECT count(*) FROM pg_stat_replication) AS sender_count""")
        # NULL when the role cannot see this superuser-only setting (the NOSUPERUSER runtime role).
        state = dict(cur.fetchone())
        # Do not require replication functions on a standby.
        cur.execute(
            "SELECT pg_current_wal_lsn()::text AS lsn"
            if not state["recovery"]
            else "SELECT NULL::text AS lsn"
        )
        state.update(cur.fetchone())
        columns = {}
        keys = {}
        identities = {}
        for table in policy.tables:
            cur.execute(
                """SELECT a.attname, format_type(a.atttypid,a.atttypmod) AS type,
                NOT a.attnotnull AS nullable, c.relreplident FROM pg_attribute a
                JOIN pg_class c ON c.oid=a.attrelid WHERE a.attrelid=to_regclass(%s)
                AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum""",
                (table,),
            )
            rows = cur.fetchall()
            if rows:
                columns[table] = tuple(
                    ColumnRule(r["attname"], r["type"], r["nullable"], False, "source")
                    for r in rows
                )
                identities[table] = rows[0]["relreplident"]
            cur.execute(
                """SELECT a.attname FROM pg_index i CROSS JOIN LATERAL
                unnest(i.indkey) WITH ORDINALITY k(attnum,ord) JOIN pg_attribute a
                ON a.attrelid=i.indrelid AND a.attnum=k.attnum
                WHERE i.indrelid=to_regclass(%s) AND i.indisprimary ORDER BY k.ord""",
                (table,),
            )
            keys[table] = tuple(r["attname"] for r in cur.fetchall())
        state.update(columns=columns, keys=keys, identities=identities)
        cur.execute(
            "SELECT database, plugin, slot_type, active FROM pg_replication_slots WHERE slot_name=%s",
            (settings.slot_name,),
        )
        slot = cur.fetchone()
        state["slot"] = bool(slot)
        state["slot_compatible"] = not slot or (
            slot["database"] == settings.source_database
            and slot["plugin"] == "pgoutput"
            and slot["slot_type"] == "logical"
        )
        state["slot_active"] = bool(slot and slot["active"])
        state["active_slot_owned"] = False
        if slot and slot["active"]:
            from .bootstrap import active_slot_owned

            state["active_slot_owned"] = active_slot_owned(settings)
        pub_status, _ = publication_detail(cur, settings.publication_name, policy)
        state["publication_exists"] = pub_status != "missing"
        state["publication"] = (
            pub_status == "exact" if phase == "ready" else pub_status in {"exact", "upgradeable"}
        )
        cur.execute("""SELECT a.attname,format_type(a.atttypid,a.atttypmod) AS type,a.attnotnull
            FROM pg_attribute a WHERE a.attrelid=to_regclass('cdc.heartbeat') AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum""")
        heartbeat_rows = cur.fetchall()
        state["heartbeat_exists"] = bool(heartbeat_rows)
        state["heartbeat"] = [tuple(r.values()) for r in heartbeat_rows] == [
            ("id", "integer", True),
            ("updated_at", "timestamp with time zone", True),
        ]
        cur.execute("""SELECT array_agg(a.attname ORDER BY k.ord) AS keys FROM pg_index i
            CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(attnum,ord)
            JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum
            WHERE i.indrelid=to_regclass('cdc.heartbeat') AND i.indisprimary""")
        state["heartbeat"] &= cur.fetchone()["keys"] == ["id"]
        cur.execute(
            "SELECT rolcanlogin AND rolreplication AND NOT rolsuper AS ok FROM pg_roles WHERE rolname=%s",
            (settings.source_user,),
        )
        role = cur.fetchone()
        privileges = bool(role and role["ok"])
        if phase == "ready" and privileges:
            cur.execute(
                "SELECT has_database_privilege(%s,current_database(),'CONNECT') AS ok",
                (settings.source_user,),
            )
            privileges &= cur.fetchone()["ok"]
            for schema in {t.split(".")[0] for t in policy.tables} | {"cdc"}:
                cur.execute(
                    "SELECT has_schema_privilege(%s,%s,'USAGE') AS ok",
                    (settings.source_user, schema),
                )
                privileges &= cur.fetchone()["ok"]
            for table in set(policy.tables) | {"cdc.heartbeat"}:
                privileges &= table_privileges(
                    cur,
                    settings.source_user,
                    table,
                    ("SELECT", "INSERT", "UPDATE") if table == "cdc.heartbeat" else ("SELECT",),
                )
        state["privileges"] = privileges
        return evaluate_source(state, policy, phase=phase)


def inspect_source(
    settings: Settings, policy: ColumnPolicy, *, phase: Literal["prepare", "ready"]
) -> SourceReport:
    try:
        with connect_source(settings, admin=phase == "prepare") as conn:
            return inspect_connection(conn, settings, policy, phase=phase)
    except psycopg.errors.InsufficientPrivilege:
        raise CdcError("PRIVILEGES", "Source inspection privileges are missing") from None
    except psycopg.Error:
        raise CdcError(
            "DEPENDENCY", "Source inspection failed; check endpoint and source configuration"
        ) from None
