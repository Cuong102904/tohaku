"""Read-only inspection of the handed-over PostgreSQL source."""
from typing import Literal
import psycopg
from psycopg.rows import dict_row
from .settings import Settings, SourceReport, CheckResult, CdcError, read_password
from .policy import ColumnPolicy, ColumnRule, validate_schema

def connect_source(settings: Settings, *, admin=False, autocommit=False):
    if admin and not (settings.admin_user and settings.admin_password_file):
        raise CdcError("CONFIG", "Bootstrap credentials are required for prepare")
    return psycopg.connect(host=settings.source_host, port=settings.source_port,
        dbname=settings.source_database, user=settings.admin_user if admin else settings.source_user,
        password=read_password(settings.admin_password_file if admin else settings.source_password_file),
        sslmode=settings.source_sslmode, connect_timeout=10, row_factory=dict_row, autocommit=autocommit)

def evaluate_source(state: dict, policy: ColumnPolicy, *, phase: Literal["prepare", "ready"]) -> SourceReport:
    if phase not in {"prepare", "ready"}:
        raise CdcError("CONFIG", "Invalid preflight phase")
    checks=list(validate_schema(state["columns"],policy))
    def check(code, ok, message):
        checks.append(CheckResult(code,bool(ok),message))
    check("VERSION",state["version"]==170011,"PostgreSQL must be 17.11")
    check("ENCODING",state["encoding"]=="UTF8","Database encoding must be UTF8")
    check("PRIMARY",not state["recovery"],"Source must be primary")
    check("WAL_LEVEL",state["wal_level"]=="logical","wal_level must be logical")
    check("PGOUTPUT","pgoutput" in [p.strip() for p in state["plugins"].split(",")],"pgoutput must be allowed")
    check("WAL_BUDGET",state["wal_budget"] not in {"-1","0"},"Slot WAL budget must be finite and positive")
    check("PRIMARY_KEY",state["keys"]==policy.keys,"Primary keys must match reviewed policy")
    check("SLOT_OWNERSHIP",state["slot_compatible"],"Existing slot must use this database and pgoutput")
    check("SLOT_CAPACITY",state["slots"]>=4 and (state["slot"] or state["slot_count"]<state["slots"]),"At least four slots and free capacity required")
    check("SENDER_CAPACITY",state["senders"]>=4 and state["sender_count"]<state["senders"],"At least four WAL senders and free capacity required")
    if phase=="prepare" and state.get("heartbeat_exists"):
        check("HEARTBEAT",state["heartbeat"],"Existing heartbeat must match the technical contract")
    if phase=="ready":
        check("PRIVILEGES",state["privileges"],"Runtime requires LOGIN REPLICATION NOSUPERUSER and source grants")
        check("PUBLICATION",state["publication"],"Publication must contain exactly the two source tables and heartbeat")
        check("HEARTBEAT",state["heartbeat"],"Heartbeat schema must match the technical contract")
        check("SLOT",state["slot"],"Logical slot must exist")
        check("REPLICA_IDENTITY",all(state["identities"].get(t)=="f" for t in policy.tables),"Source tables require REPLICA IDENTITY FULL")
    return SourceReport(tuple(checks),state["version"],state["lsn"],all(c.ok for c in checks))

def inspect_connection(conn, settings, policy, *, phase):
    with conn.cursor() as cur:
        cur.execute("""SELECT current_setting('server_version_num')::int AS version,
            current_setting('server_encoding') AS encoding, pg_is_in_recovery() AS recovery,
            current_setting('wal_level') AS wal_level,
            current_setting('output_plugin_libraries', true) AS plugins,
            current_setting('max_replication_slots')::int AS slots,
            current_setting('max_wal_senders')::int AS senders,
            current_setting('max_slot_wal_keep_size') AS wal_budget,
            (SELECT count(*) FROM pg_replication_slots) AS slot_count,
            (SELECT count(*) FROM pg_stat_replication) AS sender_count""")
        state=dict(cur.fetchone());state["plugins"]=state["plugins"] or ""
        # Do not require replication functions on a standby.
        cur.execute("SELECT pg_current_wal_lsn()::text AS lsn" if not state["recovery"] else "SELECT NULL::text AS lsn")
        state.update(cur.fetchone())
        columns={}; keys={}; identities={}
        for table in policy.tables:
            cur.execute("""SELECT a.attname, format_type(a.atttypid,a.atttypmod) AS type,
                NOT a.attnotnull AS nullable, c.relreplident FROM pg_attribute a
                JOIN pg_class c ON c.oid=a.attrelid WHERE a.attrelid=to_regclass(%s)
                AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum""",(table,))
            rows=cur.fetchall()
            if rows:
                columns[table]=tuple(ColumnRule(r["attname"],r["type"],r["nullable"],False,"source") for r in rows)
                identities[table]=rows[0]["relreplident"]
            cur.execute("""SELECT a.attname FROM pg_index i CROSS JOIN LATERAL
                unnest(i.indkey) WITH ORDINALITY k(attnum,ord) JOIN pg_attribute a
                ON a.attrelid=i.indrelid AND a.attnum=k.attnum
                WHERE i.indrelid=to_regclass(%s) AND i.indisprimary ORDER BY k.ord""",(table,))
            keys[table]=tuple(r["attname"] for r in cur.fetchall())
        state.update(columns=columns,keys=keys,identities=identities)
        cur.execute("SELECT database, plugin, slot_type, active FROM pg_replication_slots WHERE slot_name=%s",(settings.slot_name,))
        slot=cur.fetchone();state["slot"]=bool(slot)
        state["slot_compatible"]=not slot or (slot["database"]==settings.source_database and slot["plugin"]=="pgoutput" and slot["slot_type"]=="logical")
        cur.execute("SELECT schemaname || '.' || tablename AS name FROM pg_publication_tables WHERE pubname=%s",(settings.publication_name,))
        state["publication"]={r["name"] for r in cur.fetchall()}==set(policy.tables)|{"cdc.heartbeat"}
        cur.execute("""SELECT a.attname,format_type(a.atttypid,a.atttypmod) AS type,a.attnotnull
            FROM pg_attribute a WHERE a.attrelid=to_regclass('cdc.heartbeat') AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum""")
        heartbeat_rows=cur.fetchall()
        state["heartbeat_exists"]=bool(heartbeat_rows)
        state["heartbeat"]=[tuple(r.values()) for r in heartbeat_rows]==[("id","integer",True),("updated_at","timestamp with time zone",True)]
        cur.execute("""SELECT array_agg(a.attname ORDER BY k.ord) AS keys FROM pg_index i
            CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(attnum,ord)
            JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum
            WHERE i.indrelid=to_regclass('cdc.heartbeat') AND i.indisprimary""")
        state["heartbeat"] &= cur.fetchone()["keys"] == ["id"]
        cur.execute("SELECT rolcanlogin AND rolreplication AND NOT rolsuper AS ok FROM pg_roles WHERE rolname=%s",(settings.source_user,))
        role=cur.fetchone();privileges=bool(role and role["ok"])
        if phase=="ready" and privileges:
            cur.execute("SELECT has_database_privilege(%s,current_database(),'CONNECT') AS ok",(settings.source_user,))
            privileges &= cur.fetchone()["ok"]
            for schema in {t.split('.')[0] for t in policy.tables}|{"cdc"}:
                cur.execute("SELECT has_schema_privilege(%s,%s,'USAGE') AS ok",(settings.source_user,schema))
                privileges &= cur.fetchone()["ok"]
            for table in set(policy.tables)|{"cdc.heartbeat"}:
                cur.execute("SELECT has_table_privilege(%s,to_regclass(%s),%s) AS ok",(settings.source_user,table,"SELECT,INSERT,UPDATE" if table=="cdc.heartbeat" else "SELECT"))
                privileges &= bool(cur.fetchone()["ok"])
        state["privileges"]=privileges
        return evaluate_source(state,policy,phase=phase)

def inspect_source(settings: Settings, policy: ColumnPolicy, *, phase: Literal["prepare","ready"]) -> SourceReport:
    try:
        with connect_source(settings,admin=phase=="prepare") as conn:
            return inspect_connection(conn,settings,policy,phase=phase)
    except psycopg.errors.InsufficientPrivilege:
        raise CdcError("PRIVILEGES","Source inspection privileges are missing") from None
    except psycopg.Error:
        raise CdcError("DEPENDENCY","Source inspection failed; check endpoint and source configuration") from None
