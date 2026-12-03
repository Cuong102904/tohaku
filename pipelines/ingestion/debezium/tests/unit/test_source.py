import pytest

from tohaku_cdc import bootstrap, source
from tohaku_cdc.policy import ColumnPolicy, ColumnRule
from tohaku_cdc.settings import CdcError, Settings
from tohaku_cdc.source import evaluate_source

POLICY = ColumnPolicy(
    {"public.payment_intent": (ColumnRule("id", "integer", False, True, "key"),)},
    {"public.payment_intent": ("id",)},
)


def valid():
    return dict(
        version=170011,
        encoding="UTF8",
        recovery=False,
        wal_level="logical",
        plugins="pgoutput",
        slots=4,
        senders=4,
        slot_count=0,
        sender_count=0,
        wal_budget="1GB",
        columns=POLICY.tables,
        keys=POLICY.keys,
        identities={"public.payment_intent": "f"},
        privileges=True,
        publication=True,
        heartbeat=True,
        slot=True,
        slot_compatible=True,
        lsn="0/123",
    )


@pytest.mark.parametrize(
    "field,value,code",
    [
        ("version", 170010, "VERSION"),
        ("wal_level", "replica", "WAL_LEVEL"),
        ("plugins", "other", "PGOUTPUT"),
        ("keys", {}, "PRIMARY_KEY"),
        ("slot_compatible", False, "SLOT_OWNERSHIP"),
        ("privileges", False, "PRIVILEGES"),
        ("slots", 0, "SLOT_CAPACITY"),
        ("senders", 0, "SENDER_CAPACITY"),
    ],
)
def test_invalid(field, value, code):
    state = valid()
    state[field] = value
    assert any(
        c.code == code and not c.ok for c in evaluate_source(state, POLICY, phase="ready").checks
    )


def test_prepare():
    state = valid()
    state.update(publication=False, slot=False, heartbeat=False, privileges=False, identities={})
    assert evaluate_source(state, POLICY, phase="prepare").ok
    assert not evaluate_source(state, POLICY, phase="ready").ok


@pytest.mark.parametrize("kind", ["bytea", "jsonb"])
def test_new_column(kind):
    state = valid()
    state["columns"] = {
        "public.payment_intent": POLICY.tables["public.payment_intent"]
        + (ColumnRule("new", kind, True, False, "unknown"),)
    }
    assert not evaluate_source(state, POLICY, phase="prepare").ok


def test_connection_uses_admin_before_runtime_exists(monkeypatch, tmp_path):
    password = tmp_path / "admin"
    password.write_text("admin-secret\n")
    settings = Settings(
        "source",
        5432,
        "payments_test",
        'cdc"user',
        tmp_path / "missing-runtime",
        admin_user="admin",
        admin_password_file=password,
    )
    captured = {}
    monkeypatch.setattr(source.psycopg, "connect", lambda **kw: captured.update(kw))
    source.connect_source(settings, admin=True)
    assert captured["user"] == "admin" and captured["password"] == "admin-secret"


def test_connection_error_redacted(monkeypatch, tmp_path):
    password = tmp_path / "pw"
    password.write_text("secret")
    settings = Settings("source", 5432, "payments_test", "cdc", password)

    def fail(*a, **kw):
        raise source.psycopg.OperationalError("password=secret")

    monkeypatch.setattr(source, "connect_source", fail)
    with pytest.raises(CdcError) as caught:
        source.inspect_source(settings, POLICY, phase="ready")
    assert caught.value.code == "DEPENDENCY" and "secret" not in str(caught.value)


def test_bootstrap_rejects_schema_before_ddl(monkeypatch, tmp_path):
    class Connection:
        calls = []

        def __enter__(self):
            return self

        def __exit__(self, *a):
            pass

        def execute(self, q, args=None):
            self.calls.append(q)

    conn = Connection()
    settings = Settings("source", 5432, "payments_test", 'cdc"user', tmp_path / "pw")
    state = valid()
    state["columns"] = {}
    monkeypatch.setattr(bootstrap, "connect_source", lambda *a, **k: conn)
    monkeypatch.setattr(
        bootstrap,
        "inspect_connection",
        lambda *a, **k: source.evaluate_source(state, POLICY, phase="prepare"),
    )
    assert not bootstrap.bootstrap_source(settings, POLICY).ok
    assert len(conn.calls) == 1 and "pg_advisory_lock" in conn.calls[0]


def test_quote_identifiers_are_literal():
    from psycopg import sql

    assert (
        sql.SQL("ALTER TABLE {} REPLICA IDENTITY FULL")
        .format(sql.Identifier("public", 'a";DROP TABLE x;--'))
        .as_string()
        == 'ALTER TABLE "public"."a"";DROP TABLE x;--" REPLICA IDENTITY FULL'
    )


@pytest.mark.parametrize(
    "owned,slot,expected", [(True, True, True), (False, True, False), (False, False, False)]
)
def test_full_senders_only_allow_verified_existing_consumer(owned, slot, expected):
    state = valid()
    state.update(sender_count=4, slot=slot, active_slot_owned=owned)
    report = source.evaluate_source(state, POLICY, phase="prepare")
    assert next(c.ok for c in report.checks if c.code == "SENDER_CAPACITY") == expected


class PublicationCursor:
    def __init__(self, flags, rows):
        self.results = iter([flags, rows])
        self.current = None

    def execute(self, *args):
        self.current = next(self.results)

    def fetchone(self):
        return self.current

    def fetchall(self):
        return self.current


@pytest.mark.parametrize(
    "change", ["insert", "update", "delete", "filter", "columns", "compatible"]
)
def test_publication_rejects_partial_capture(change):
    flags = dict(
        pubinsert=True,
        pubupdate=True,
        pubdelete=True,
        pubtruncate=True,
        puballtables=False,
        schema_publication=False,
    )
    rows = [
        dict(name=t, filtered=False, column_list=False)
        for t in set(POLICY.tables) | {"cdc.heartbeat"}
    ]
    if change in {"insert", "update", "delete"}:
        flags["pub" + change] = False
    elif change == "filter":
        rows[0]["filtered"] = True
    elif change == "columns":
        rows[0]["column_list"] = True
    assert source.publication_state(PublicationCursor(flags, rows), "pub", POLICY) == (
        True,
        change == "compatible",
    )


@pytest.mark.parametrize("missing", ["SELECT", "INSERT", "UPDATE"])
def test_each_heartbeat_privilege_is_required(missing):
    class Cursor:
        def execute(self, query, args):
            assert "," not in args[-1]
            self.ok = args[-1] != missing

        def fetchone(self):
            return {"ok": self.ok}

    assert not source.table_privileges(
        Cursor(), "runtime", "cdc.heartbeat", ("SELECT", "INSERT", "UPDATE")
    )


def test_bootstrap_emits_quoted_identifiers(monkeypatch, tmp_path):
    from contextlib import nullcontext

    from psycopg import sql

    class Result:
        def __init__(self, row=None):
            self.row = row

        def fetchone(self):
            return self.row

    class Connection:
        def __init__(self):
            self.calls = []

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def cursor(self):
            return nullcontext(object())

        def transaction(self):
            return nullcontext()

        def execute(self, query, args=None):
            rendered = query.as_string() if isinstance(query, sql.Composable) else query
            self.calls.append(rendered)
            if "FROM pg_roles" in rendered:
                return Result(dict(rolcanlogin=True, rolreplication=True, rolsuper=False))
            return Result()

    conn = Connection()
    table = 'public.a";DROP TABLE x;--'
    policy = ColumnPolicy({table: POLICY.tables["public.payment_intent"]}, {table: ("id",)})
    settings = Settings(
        "source", 5432, 'db"name', 'cdc"user', tmp_path / "pw", publication_name='pub"name'
    )
    report = source.evaluate_source(valid(), POLICY, phase="prepare")
    monkeypatch.setattr(bootstrap, "connect_source", lambda *a, **kw: conn)
    monkeypatch.setattr(bootstrap, "inspect_connection", lambda *a, **kw: report)
    monkeypatch.setattr(bootstrap, "inspect_source", lambda *a, **kw: report)
    monkeypatch.setattr(bootstrap, "publication_detail", lambda *a: ("missing", ()))
    assert bootstrap.bootstrap_source(settings, policy).ok
    assert 'ALTER TABLE "public"."a"";DROP TABLE x;--" REPLICA IDENTITY FULL' in conn.calls
    assert 'GRANT CONNECT ON DATABASE "db""name" TO "cdc""user"' in conn.calls
    assert any(q.startswith('CREATE PUBLICATION "pub""name" FOR TABLE ') for q in conn.calls)


def test_publication_detail_states_and_blocklist_keyless():
    flags = dict(
        pubinsert=True,
        pubupdate=True,
        pubdelete=True,
        pubtruncate=True,
        puballtables=False,
        schema_publication=False,
    )
    full_rows = [
        dict(name="public.payment_intent", filtered=False, column_list=False),
        dict(name="public.blocklist", filtered=False, column_list=False),
        dict(name="cdc.heartbeat", filtered=False, column_list=False),
    ]
    two_table_policy = ColumnPolicy(
        {
            "public.payment_intent": POLICY.tables["public.payment_intent"],
            "public.blocklist": (
                ColumnRule("merchant_id", "varchar(64)", False, True, "key"),
                ColumnRule("fingerprint_id", "varchar(64)", False, True, "key"),
                ColumnRule("profile_id", "varchar(64)", True, True, "key"),
            ),
        },
        {"public.payment_intent": ("id",), "public.blocklist": ()},
        {"public.blocklist": ("merchant_id", "fingerprint_id", "profile_id")},
    )
    assert source.publication_detail(PublicationCursor(None, []), "pub", two_table_policy) == (
        "missing",
        (),
    )
    assert source.publication_detail(
        PublicationCursor(flags, full_rows), "pub", two_table_policy
    ) == ("exact", ())
    subset_rows = [
        dict(name="public.payment_intent", filtered=False, column_list=False),
        dict(name="cdc.heartbeat", filtered=False, column_list=False),
    ]
    assert source.publication_detail(
        PublicationCursor(flags, subset_rows), "pub", two_table_policy
    ) == ("upgradeable", ("public.blocklist",))
    extra_rows = full_rows + [dict(name="public.foreign", filtered=False, column_list=False)]
    assert source.publication_detail(
        PublicationCursor(flags, extra_rows), "pub", two_table_policy
    ) == ("incompatible", ())

    state = valid()
    state.update(
        columns=two_table_policy.tables,
        keys=two_table_policy.keys,
        identities={"public.payment_intent": "f", "public.blocklist": "f"},
    )
    assert evaluate_source(state, two_table_policy, phase="ready").ok
    state["identities"]["public.blocklist"] = "d"
    assert not evaluate_source(state, two_table_policy, phase="ready").ok


@pytest.mark.parametrize("phase", ["prepare", "ready"])
@pytest.mark.parametrize("owned", [False, True])
def test_active_slot_ownership_required_with_spare_senders(phase, owned):
    state = valid()
    state.update(slot_active=True, active_slot_owned=owned, sender_count=1)
    report = source.evaluate_source(state, POLICY, phase=phase)
    assert next(c.ok for c in report.checks if c.code == "SLOT_OWNERSHIP") == owned


def test_prepare_before_bootstrap_has_no_heartbeat_table():
    policy = ColumnPolicy(
        {**POLICY.tables, "cdc.heartbeat": (ColumnRule("id", "integer", False, True, "key"),)},
        {**POLICY.keys, "cdc.heartbeat": ("id",)},
    )
    state = valid()
    state.update(
        publication=False,
        slot=False,
        heartbeat=False,
        privileges=False,
        identities={},
        heartbeat_exists=False,
        columns=POLICY.tables,
        keys={**POLICY.keys, "cdc.heartbeat": ()},
    )
    assert evaluate_source(state, policy, phase="prepare").ok
    assert not evaluate_source(state, policy, phase="ready").ok


def test_ready_runtime_role_cannot_read_plugin_setting_but_slot_proves_pgoutput():
    # output_plugin_libraries is superuser-only: a NOSUPERUSER runtime role sees no value.
    state = valid()
    state["plugins"] = None
    assert evaluate_source(state, POLICY, phase="ready").ok
    state.update(slot=False)
    assert any(
        c.code == "PGOUTPUT" and not c.ok
        for c in evaluate_source(state, POLICY, phase="ready").checks
    )
    state = valid()
    state.update(
        plugins=None,
        publication=False,
        slot=False,
        heartbeat=False,
        privileges=False,
        identities={},
    )
    assert any(
        c.code == "PGOUTPUT" and not c.ok
        for c in evaluate_source(state, POLICY, phase="prepare").checks
    )
