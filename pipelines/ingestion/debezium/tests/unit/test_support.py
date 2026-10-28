import dataclasses

import pytest

from support import TestContext
from tohaku_cdc.settings import CdcError, load_settings

from fakes import FakeConn


@pytest.fixture
def env(valid_env, tmp_path):
    admin = tmp_path / "admin-password"
    admin.write_text("adm1n\n", encoding="utf-8")
    return {
        **valid_env,
        "TOHAKU_SOURCE_DATABASE": "psp_test", "TOHAKU_ADMIN_USER": "boss",
        "TOHAKU_ADMIN_PASSWORD_FILE": str(admin), "TOHAKU_TEST_RUN_ID": "r1",
        "TOHAKU_SLOT_NAME": "tohaku_r1_cdc", "TOHAKU_PUBLICATION_NAME": "tohaku_r1_pub",
        "TOHAKU_CONNECTOR_NAME": "tohaku-r1-cdc", "TOHAKU_TOPIC_PREFIX": "tohaku.r1",
    }


def make(env, policy, **overrides):
    conn = FakeConn({}, strict=False)
    ctx = TestContext(load_settings({**env, **overrides}), "r1", policy=policy, connect=lambda s, as_admin=False: conn)
    return ctx, conn


def writes(conn):
    return [sql for sql, _ in conn.executed]


def test_a_safe_namespace_passes(env, policy):
    make(env, policy)[0].assert_safe()


@pytest.mark.parametrize("override", [
    {"TOHAKU_SOURCE_DATABASE": "psp"},
    {"TOHAKU_SLOT_NAME": "tohaku_payments_cdc"},
    {"TOHAKU_TOPIC_PREFIX": "tohaku.oltp"},
])
def test_nothing_is_written_outside_the_run_namespace(env, policy, override):
    ctx, conn = make(env, policy, **override)
    with pytest.raises(CdcError) as exc:
        ctx.insert_pair("p1", "m1")
    assert exc.value.code == "UNSAFE_TARGET" and conn.executed == []


def test_insert_pair_writes_both_rows_with_bound_values_and_remembers_them(env, policy):
    ctx, conn = make(env, policy)
    ctx.insert_pair("p1", "m1", intent_extra={"description": "canary"}, attempt_extra={"error_message": "canary"})
    text = "\n".join(writes(conn))
    assert 'INSERT INTO "public"."payment_intent"' in text and 'INSERT INTO "public"."payment_attempt"' in text
    assert '"description"' in text and "canary" not in text, "values must be bound, not inlined"
    assert any(p and "p1_1" in p for _, p in conn.executed), "the attempt id is <payment_id>_1"
    assert conn.closed


def test_column_names_must_belong_to_the_reviewed_manifest(env, policy):
    ctx, conn = make(env, policy)
    with pytest.raises(CdcError) as exc:
        ctx.insert_pair("p1", "m1", intent_extra={'x"; DROP TABLE payment_intent; --': "1"})
    assert exc.value.code == "UNSAFE_TARGET" and conn.executed == []


def test_only_rows_this_context_created_can_be_changed_or_deleted(env, policy):
    ctx, conn = make(env, policy)
    with pytest.raises(CdcError):
        ctx.update_attempt("someone_elses_1", "m1", status="charged")
    with pytest.raises(CdcError):
        ctx.delete_pair("someone_else", "m1")
    assert conn.executed == []


def test_update_attempt_binds_values_and_scopes_by_the_full_key(env, policy):
    ctx, conn = make(env, policy)
    ctx.insert_pair("p1", "m1")
    conn.executed.clear()
    ctx.update_attempt("p1_1", "m1", status="charged")
    sql, params = conn.executed[-1]
    assert sql.startswith('UPDATE "public"."payment_attempt" SET "status" = %s') and 'WHERE "attempt_id" = %s AND "merchant_id" = %s' in sql
    assert list(params)[-2:] == ["p1_1", "m1"]


def test_cleanup_deletes_only_what_was_created_and_never_truncates_or_drops(env, policy):
    ctx, conn = make(env, policy)
    ctx.insert_pair("p1", "m1")
    ctx.insert_pair("p1", "m2")
    conn.executed.clear()
    ctx.cleanup()
    text = "\n".join(writes(conn)).upper()
    assert text.count("DELETE FROM") == 4
    assert "TRUNCATE" not in text and "DROP" not in text
    conn.executed.clear()
    ctx.cleanup()
    assert conn.executed == [], "a second cleanup has nothing left to do"


def test_read_only_queries_may_select_but_never_write(env, policy):
    ctx, conn = make(env, policy)
    ctx.read("SELECT 1", ())
    with pytest.raises(CdcError):
        ctx.read("DELETE FROM public.payment_intent", ())
    assert [s for s, _ in conn.executed] == ["SELECT 1"]


def test_a_later_phase_can_adopt_rows_an_earlier_phase_created(env, policy):
    ctx, conn = make(env, policy)
    with pytest.raises(CdcError):
        ctx.update_attempt("p1_1", "m1", status="charged")
    ctx.adopt([("p1", "m1")])
    ctx.update_attempt("p1_1", "m1", status="charged")
    assert conn.executed


def test_phase_state_survives_between_pytest_processes(tmp_path, monkeypatch):
    from support import load_state, save_state

    monkeypatch.setenv("TOHAKU_EVIDENCE_DIR", str(tmp_path))
    save_state("r1", "worker_restart", {"pairs": [["p1", "m1"]], "n": 3})
    assert load_state("r1", "worker_restart") == {"pairs": [["p1", "m1"]], "n": 3}
    assert (tmp_path / "r1" / "worker_restart.json").is_file()


def test_missing_phase_state_is_a_clear_error_not_a_guess(tmp_path, monkeypatch):
    from support import load_state

    monkeypatch.setenv("TOHAKU_EVIDENCE_DIR", str(tmp_path))
    with pytest.raises(CdcError) as exc:
        load_state("r1", "never_prepared")
    assert exc.value.code == "CONFIG_INVALID" and "prepare" in exc.value.public_message


def test_wal_generation_needs_the_explicit_fault_flag(env, policy, monkeypatch):
    monkeypatch.delenv("TOHAKU_ALLOW_WAL_FAULT", raising=False)
    ctx, conn = make(env, policy)
    with pytest.raises(CdcError) as exc:
        ctx.generate_wal(max_bytes=1024, timeout_s=1)
    assert exc.value.code == "UNSAFE_TARGET" and "TOHAKU_ALLOW_WAL_FAULT" in exc.value.public_message
    assert conn.executed == []


def test_wal_generation_stops_at_its_byte_budget_and_never_touches_tables(env, policy, monkeypatch):
    monkeypatch.setenv("TOHAKU_ALLOW_WAL_FAULT", "1")
    ctx, conn = make(env, policy)
    written = ctx.generate_wal(max_bytes=3_000_000, timeout_s=30, chunk_bytes=1_000_000)
    assert written >= 3_000_000
    statements = " ".join(s for s, _ in conn.executed).upper()
    assert "PG_LOGICAL_EMIT_MESSAGE" in statements and "PAYMENT_" not in statements
