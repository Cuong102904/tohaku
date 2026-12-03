"""Source acceptance: requires Task 5's handed-over, isolated source fixtures."""

import pytest

from tohaku_cdc.bootstrap import bootstrap_source
from tohaku_cdc.policy import normalize_pg_type
from tohaku_cdc.source import inspect_connection, inspect_source

pytestmark = pytest.mark.source


def test_catalog_schema_matches_policy_all_13_tables(source_db, cdc, policy):
    cdc.assert_safe()
    report = inspect_connection(source_db, cdc.settings, policy, phase="prepare")
    drift_checks = [c for c in report.checks if c.code == "SCHEMA_DRIFT"]
    assert len(drift_checks) == len(policy.tables)
    assert all(c.ok for c in drift_checks), [c for c in drift_checks if not c.ok]
    pk_check = next(c for c in report.checks if c.code == "PRIMARY_KEY")
    assert pk_check.ok, pk_check

    with source_db.cursor() as cursor:
        for table, expected_cols in policy.tables.items():
            if table == "cdc.heartbeat":
                continue
            cursor.execute(
                """SELECT a.attnum, a.attname, format_type(a.atttypid, a.atttypmod) AS pg_type,
                NOT a.attnotnull AS nullable
                FROM pg_attribute a
                WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped
                ORDER BY a.attnum""",
                (table,),
            )
            actual = [
                (r["attname"], normalize_pg_type(r["pg_type"]), bool(r["nullable"]))
                for r in cursor.fetchall()
            ]
            expected = [(c.name, normalize_pg_type(c.pg_type), c.nullable) for c in expected_cols]
            if table in {"public.payment_intent", "public.payment_attempt"}:
                assert sorted(actual) == sorted(expected), f"Catalog mismatch on {table}"
            else:
                assert actual == expected, f"Catalog or ordinal_position mismatch on {table}"


def test_bootstrap_rerun_preserves_slot_publication_and_runtime_login(source_db, cdc, api, policy):
    cdc.assert_safe()
    settings = cdc.settings
    assert bootstrap_source(settings, policy).ok

    def snapshot():
        with source_db.cursor() as cursor:
            cursor.execute(
                "SELECT slot_name,plugin,database,restart_lsn::text FROM pg_replication_slots WHERE slot_name=%s",
                (settings.slot_name,),
            )
            slot = cursor.fetchone()
            cursor.execute(
                "SELECT schemaname,tablename FROM pg_publication_tables WHERE pubname=%s ORDER BY schemaname,tablename",
                (settings.publication_name,),
            )
            tables = cursor.fetchall()
            cursor.execute(
                "SELECT rolcanlogin,rolreplication,rolsuper FROM pg_roles WHERE rolname=%s",
                (settings.source_user,),
            )
            role = cursor.fetchone()
            return slot, tables, role

    before = snapshot()
    assert bootstrap_source(settings, policy).ok
    assert snapshot() == before
    # New runtime connection confirms original password still works after rerun.
    assert inspect_source(settings, policy, phase="ready").ok


def test_bootstrap_upgrades_2_table_publication_to_13_tables(source_db, cdc, api, policy):
    from tohaku_cdc.policy import ColumnPolicy

    cdc.assert_safe()
    settings = cdc.settings
    subset_tables = {
        t: policy.tables[t]
        for t in ("public.payment_intent", "public.payment_attempt", "cdc.heartbeat")
    }
    policy_2 = ColumnPolicy(
        subset_tables,
        {t: policy.keys[t] for t in subset_tables},
    )
    with source_db.cursor() as cursor:
        cursor.execute(f'DROP PUBLICATION IF EXISTS "{settings.publication_name}"')
    source_db.commit()

    assert bootstrap_source(settings, policy_2).ok
    with source_db.cursor() as cursor:
        cursor.execute(
            "SELECT schemaname || '.' || tablename AS name FROM pg_publication_tables WHERE pubname=%s ORDER BY 1",
            (settings.publication_name,),
        )
        assert [r["name"] for r in cursor.fetchall()] == [
            "cdc.heartbeat",
            "public.payment_attempt",
            "public.payment_intent",
        ]

    assert bootstrap_source(settings, policy).ok
    with source_db.cursor() as cursor:
        cursor.execute(
            "SELECT schemaname || '.' || tablename AS name FROM pg_publication_tables WHERE pubname=%s ORDER BY 1",
            (settings.publication_name,),
        )
        assert set(r["name"] for r in cursor.fetchall()) == set(policy.tables) | {"cdc.heartbeat"}
        for table in policy.tables:
            cursor.execute(
                "SELECT relreplident, has_table_privilege(%s, oid, 'SELECT') AS can_select "
                "FROM pg_class WHERE oid = to_regclass(%s)",
                (settings.source_user, table),
            )
            row = cursor.fetchone()
            assert row["relreplident"] == "f", f"{table} missing REPLICA IDENTITY FULL"
            assert row["can_select"], f"{table} missing SELECT privilege"
    assert inspect_source(settings, policy, phase="ready").ok
