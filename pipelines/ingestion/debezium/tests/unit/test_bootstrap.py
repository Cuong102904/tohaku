import dataclasses
from pathlib import Path

import pytest

from tohaku_cdc.bootstrap import bootstrap_source
from tohaku_cdc.settings import CdcError

from fakes import FakeConn, source_answers


@pytest.fixture
def admin_settings(settings, tmp_path):
    secret = tmp_path / "admin-password"
    secret.write_text("adm1n-secret\n", encoding="utf-8")
    return dataclasses.replace(settings, admin_user="boss", admin_password_file=secret)


def run(admin_settings, policy, conn, **kwargs):
    return bootstrap_source(admin_settings, policy, connect=lambda s, as_admin=False: conn, **kwargs)


def fresh(policy, settings, **kw):
    # Role is absent for the existence check; everything else is answered by inspect queries.
    return FakeConn(source_answers(policy, settings, bootstrapped=False), strict=False, **kw)


def statements(conn):
    return [e for e in conn.events if e not in {"BEGIN", "COMMIT", "ROLLBACK"}]


def test_a_fresh_source_gets_role_grants_heartbeat_publication_identity_and_slot(admin_settings, policy):
    conn = fresh(policy, admin_settings)
    run(admin_settings, policy, conn)
    text = "\n".join(statements(conn))
    assert 'CREATE ROLE "tohaku_cdc" LOGIN REPLICATION NOSUPERUSER PASSWORD' in text
    assert 'GRANT CONNECT ON DATABASE "psp" TO "tohaku_cdc"' in text
    assert 'GRANT SELECT ON TABLE "public"."payment_intent" TO "tohaku_cdc"' in text
    assert 'CREATE TABLE IF NOT EXISTS "cdc"."heartbeat"' in text
    assert 'GRANT SELECT, INSERT, UPDATE ON TABLE "cdc"."heartbeat" TO "tohaku_cdc"' in text
    assert ('CREATE PUBLICATION "tohaku_payments_pub" FOR TABLE "public"."payment_intent", '
            '"public"."payment_attempt", "cdc"."heartbeat"') in text
    assert 'ALTER TABLE "public"."payment_attempt" REPLICA IDENTITY FULL' in text
    assert "pg_create_logical_replication_slot" in text


def test_the_ddl_runs_in_one_locked_transaction_and_the_slot_is_created_after_it(admin_settings, policy):
    conn = fresh(policy, admin_settings)
    run(admin_settings, policy, conn)
    events = conn.events
    begin, commit = events.index("BEGIN"), events.index("COMMIT")
    assert "pg_advisory_xact_lock" in events[begin + 1]
    slot = next(i for i, e in enumerate(events) if "pg_create_logical_replication_slot" in e)
    ddl = [i for i, e in enumerate(events) if e.startswith(("CREATE ", "GRANT ", "ALTER "))]
    assert ddl and all(begin < i < commit for i in ddl)
    assert slot > commit


def test_the_password_is_sent_as_a_scram_verifier_never_in_plaintext(admin_settings, policy):
    conn = fresh(policy, admin_settings)
    run(admin_settings, policy, conn)
    text = "\n".join(statements(conn))
    assert "SCRAM-SHA-256$4096:fakesalt$fakeverifier" in text
    assert "s3cret" not in text and "adm1n-secret" not in text


def test_bootstrap_never_drops_deletes_or_truncates(admin_settings, policy):
    conn = fresh(policy, admin_settings)
    run(admin_settings, policy, conn)
    upper = "\n".join(statements(conn)).upper()
    assert not any(word in upper for word in ("DROP ", "DELETE ", "TRUNCATE ", "pg_drop_replication_slot".upper()))


def test_identifiers_are_quoted_so_a_hostile_name_cannot_inject_sql(admin_settings, policy):
    hostile = dataclasses.replace(admin_settings, source_user='we"ird; DROP ROLE x')
    conn = fresh(policy, hostile)
    run(hostile, policy, conn)
    text = "\n".join(statements(conn))
    assert 'CREATE ROLE "we""ird; DROP ROLE x" LOGIN' in text


def test_rerunning_on_a_bootstrapped_source_creates_nothing_new(admin_settings, policy):
    conn = FakeConn(source_answers(policy, admin_settings, bootstrapped=True), strict=False,
                    adhoc=lambda q, p: [(1,)] if "pg_roles" in q else [])
    report = run(admin_settings, policy, conn)
    text = "\n".join(statements(conn))
    assert "CREATE ROLE" not in text and "CREATE PUBLICATION" not in text
    assert "pg_create_logical_replication_slot" not in text
    assert report.ok


def test_failed_preflight_blocks_every_write(admin_settings, policy):
    answers = source_answers(policy, admin_settings, bootstrapped=False)
    answers["settings"][2] = ("wal_level", "replica", None)
    conn = FakeConn(answers, strict=False)
    with pytest.raises(CdcError) as exc:
        run(admin_settings, policy, conn)
    assert exc.value.code == "PREFLIGHT_FAILED" and "WAL_LEVEL" in exc.value.public_message
    assert all(s.upper().startswith("SELECT") for s in statements(conn))
    assert "BEGIN" not in conn.events


def test_a_publication_with_other_tables_is_never_overwritten(admin_settings, policy):
    answers = source_answers(policy, admin_settings, bootstrapped=False)
    answers["publication_exists"] = [(1,)]
    answers["publication_tables"] = [("public.payment_intent",)]
    conn = FakeConn(answers, strict=False)
    with pytest.raises(CdcError) as exc:
        run(admin_settings, policy, conn)
    assert exc.value.code == "PREFLIGHT_FAILED" and "PUBLICATION" in exc.value.public_message
    assert not any("PUBLICATION" in s.upper() and not s.upper().startswith("SELECT") for s in statements(conn))


def test_an_active_slot_is_kept_only_when_its_owner_is_verified(admin_settings, policy):
    answers = source_answers(policy, admin_settings, bootstrapped=True)
    answers["slots"] = [(admin_settings.slot_name, "pgoutput", "logical", admin_settings.source_database, True, "reserved")]
    adhoc = lambda q, p: [(1,)] if "pg_roles" in q else []  # noqa: E731
    with pytest.raises(CdcError) as exc:
        run(admin_settings, policy, FakeConn(answers, strict=False, adhoc=adhoc))
    assert exc.value.code == "SLOT_IN_USE"
    conn = FakeConn(answers, strict=False, adhoc=adhoc)
    assert run(admin_settings, policy, conn, slot_owner_verified=lambda: True).ok
    assert "pg_create_logical_replication_slot" not in "\n".join(statements(conn))


def test_an_admin_login_is_required(settings, policy):
    with pytest.raises(CdcError) as exc:
        bootstrap_source(settings, policy)
    assert exc.value.code == "CONFIG_MISSING"


def test_the_admin_connection_is_always_closed(admin_settings, policy):
    conn = fresh(policy, admin_settings)
    run(admin_settings, policy, conn)
    assert conn.closed


def test_a_rerun_never_touches_tables_whose_replica_identity_is_already_full(admin_settings, policy):
    # ALTER TABLE ... REPLICA IDENTITY takes ACCESS EXCLUSIVE on a payments table; a re-run must not.
    conn = FakeConn(source_answers(policy, admin_settings, bootstrapped=True), strict=False,
                    adhoc=lambda q, p: [(1,)] if "pg_roles" in q else [])
    run(admin_settings, policy, conn)
    assert not [s for s in statements(conn) if s.startswith("ALTER TABLE")]


def test_only_the_tables_that_need_it_are_altered(admin_settings, policy):
    answers = source_answers(policy, admin_settings, bootstrapped=True)
    answers["replica_identity"] = [("public.payment_intent", "f"), ("public.payment_attempt", "d")]
    conn = FakeConn(answers, strict=False, adhoc=lambda q, p: [(1,)] if "pg_roles" in q else [])
    run(admin_settings, policy, conn)
    altered = [s for s in statements(conn) if s.startswith("ALTER TABLE")]
    assert altered == ['ALTER TABLE "public"."payment_attempt" REPLICA IDENTITY FULL']


def test_ddl_gives_up_quickly_instead_of_queueing_behind_a_long_query(admin_settings, policy):
    conn = fresh(policy, admin_settings)
    run(admin_settings, policy, conn)
    begin = conn.events.index("BEGIN")
    first_three = conn.events[begin + 1:begin + 3]
    assert "pg_advisory_xact_lock" in first_three[0]
    assert first_three[1] == "SET LOCAL lock_timeout = '5s'"


def _active_slot(admin_settings, policy, pid=4242):
    answers = source_answers(policy, admin_settings, bootstrapped=True)
    answers["slots"] = [(admin_settings.slot_name, "pgoutput", "logical", admin_settings.source_database, True,
                         "reserved", pid)]
    return answers


def test_an_active_slot_held_by_another_login_is_refused_even_if_the_connector_is_registered(admin_settings, policy):
    def adhoc(query, params):
        if "pg_roles" in query:
            return [(1,)]
        if "pg_stat_activity" in query:
            return [("someone_else",)]
        return []

    conn = FakeConn(_active_slot(admin_settings, policy), strict=False, adhoc=adhoc)
    with pytest.raises(CdcError) as exc:
        run(admin_settings, policy, conn, slot_owner_verified=lambda: True)
    assert exc.value.code == "SLOT_IN_USE" and "different login" in exc.value.public_message


def test_an_active_slot_held_by_our_own_login_is_kept(admin_settings, policy):
    def adhoc(query, params):
        if "pg_roles" in query:
            return [(1,)]
        if "pg_stat_activity" in query:
            return [(admin_settings.source_user,)]
        return []

    conn = FakeConn(_active_slot(admin_settings, policy), strict=False, adhoc=adhoc)
    assert run(admin_settings, policy, conn, slot_owner_verified=lambda: True).ok
    assert any("pg_stat_activity" in s for s in statements(conn))
