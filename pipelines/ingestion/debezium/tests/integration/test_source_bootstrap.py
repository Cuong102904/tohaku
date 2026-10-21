"""Source acceptance: requires Task 5's handed-over, isolated source fixtures."""

import pytest

from tohaku_cdc.bootstrap import bootstrap_source
from tohaku_cdc.source import inspect_source

pytestmark = pytest.mark.source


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
