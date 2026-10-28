import psycopg
import pytest

from tohaku_cdc.policy import ColumnRule
from tohaku_cdc.settings import CdcError
from tohaku_cdc import source
from tohaku_cdc.source import collect_facts, connect_source, inspect_source

from fakes import FakeConn

GIB_IN_MB = "1024"

ANSWERS = {
    "settings": [
        ("server_version_num", "170011", None),
        ("server_encoding", "UTF8", None),
        ("wal_level", "logical", None),
        ("max_replication_slots", "4", None),
        ("max_wal_senders", "4", None),
        ("max_slot_wal_keep_size", GIB_IN_MB, "MB"),
        ("output_plugin_libraries", "pgoutput, test_decoding", None),
    ],
    "state": [(False, "0/16B3748")],
    "role": [("tohaku_cdc", False, True, True)],
    "slots": [("tohaku_payments_cdc", "pgoutput", "logical", "psp", True, "reserved")],
    "publication_exists": [(1,)],
    "publication_tables": [("public.payment_attempt",), ("cdc.heartbeat",)],
    "columns": [
        ("public.payment_intent", "payment_id", "character varying(64)", False),
        ("public.payment_intent", "status", "enum:IntentStatus", False),
        ("public.payment_intent", "order_details", "jsonb[]", True),
    ],
    "primary_keys": [("public.payment_intent", ["payment_id", "merchant_id"])],
    "replica_identity": [("public.payment_intent", "f"), ("public.payment_attempt", "d")],
    "schema_privileges": [("schema:public:USAGE", True), ("schema:cdc:USAGE", None)],
    "table_privileges": [("table:public.payment_intent:SELECT", True), ("table:cdc.heartbeat:INSERT", None)],
}


def test_rows_become_facts(policy, settings):
    facts = collect_facts(FakeConn(ANSWERS), settings, policy)
    assert facts.server_version_num == 170011 and facts.server_encoding == "UTF8"
    assert facts.in_recovery is False and facts.current_lsn == "0/16B3748"
    assert facts.wal_level == "logical" and facts.max_replication_slots == 4 and facts.max_wal_senders == 4
    assert facts.wal_budget_bytes == 1024 * 1024 * 1024
    assert facts.output_plugin_libraries == "pgoutput, test_decoding"
    assert facts.slots[0].name == "tohaku_payments_cdc" and facts.slots[0].active is True
    assert facts.publication_tables == ("cdc.heartbeat", "public.payment_attempt")
    assert facts.columns["public.payment_intent"][1] == ColumnRule(
        "status", "enum:IntentStatus", False, True, "observed in source")
    assert facts.columns["public.payment_intent"][2].pg_type == "jsonb[]"
    assert facts.primary_keys == {"public.payment_intent": ("payment_id", "merchant_id")}
    assert facts.replica_identity["public.payment_attempt"] == "d"
    assert facts.role.replication is True and facts.role.superuser is False
    assert facts.privileges["schema:cdc:USAGE"] is None
    assert facts.privileges["table:public.payment_intent:SELECT"] is True


def test_unlimited_budget_and_missing_whitelist_are_none(policy, settings):
    answers = {**ANSWERS, "settings": [
        ("server_version_num", "170011", None), ("server_encoding", "UTF8", None),
        ("wal_level", "logical", None), ("max_replication_slots", "4", None),
        ("max_wal_senders", "4", None), ("max_slot_wal_keep_size", "-1", "MB"),
    ]}
    facts = collect_facts(FakeConn(answers), settings, policy)
    assert facts.wal_budget_bytes is None and facts.output_plugin_libraries is None


def test_absent_publication_and_role_are_none(policy, settings):
    answers = {**ANSWERS, "publication_exists": [], "publication_tables": [], "role": []}
    facts = collect_facts(FakeConn(answers), settings, policy)
    assert facts.publication_tables is None and facts.role is None


def test_collecting_facts_never_writes_and_binds_values(policy, settings):
    conn = FakeConn(ANSWERS)
    collect_facts(conn, settings, policy)
    assert conn.executed and all(sql.lstrip().upper().startswith("SELECT") for sql, _ in conn.executed)
    bound = [p for _, p in conn.executed if p is not None]
    assert any(settings.publication_name in p for p in bound)
    assert any("public.payment_intent" in (p[0] if isinstance(p[0], list) else p) for p in bound)


def test_prepare_inspects_with_the_admin_when_configured_and_always_closes(policy, settings):
    seen, conn = [], FakeConn(ANSWERS)

    def connect(s, *, as_admin=False):
        seen.append(as_admin)
        return conn

    import dataclasses
    from pathlib import Path
    admin = dataclasses.replace(settings, admin_user="boss", admin_password_file=Path("x"))
    inspect_source(admin, policy, phase="prepare", connect=connect)
    inspect_source(admin, policy, phase="ready", connect=connect)
    assert seen == [True, False] and conn.closed


def test_prepare_falls_back_to_the_runtime_user_without_an_admin(policy, settings):
    seen = []

    def connect(s, *, as_admin=False):
        seen.append(as_admin)
        return FakeConn(ANSWERS)

    inspect_source(settings, policy, phase="prepare", connect=connect)
    assert seen == [False]


def test_connect_passes_parameters_and_reads_the_password_from_the_file(settings, monkeypatch):
    captured = {}
    monkeypatch.setattr(psycopg, "connect", lambda **kw: captured.update(kw) or "connection")
    assert connect_source(settings) == "connection"
    assert captured["host"] == "oltp" and captured["port"] == 5432 and captured["dbname"] == "psp"
    assert captured["user"] == "tohaku_cdc" and captured["password"] == "s3cret"
    assert captured["sslmode"] == "disable" and captured["connect_timeout"] == 5


def test_unreachable_source_is_reported_without_driver_details(settings, monkeypatch):
    def refuse(**kwargs):
        raise psycopg.OperationalError('connection to server at "10.0.0.5" failed: password=s3cret')

    monkeypatch.setattr(psycopg, "connect", refuse)
    with pytest.raises(CdcError) as exc:
        connect_source(settings)
    assert exc.value.code == "SOURCE_UNREACHABLE"
    assert "s3cret" not in exc.value.public_message and "10.0.0.5" not in exc.value.public_message


def test_admin_connection_needs_admin_settings(settings):
    with pytest.raises(CdcError) as exc:
        connect_source(settings, as_admin=True)
    assert exc.value.code == "CONFIG_MISSING"


def test_every_query_in_the_sql_file_is_loaded():
    assert {"settings", "state", "role", "slots", "publication_exists", "publication_tables",
            "columns", "primary_keys", "replica_identity", "schema_privileges", "table_privileges"} == set(source.QUERIES)
