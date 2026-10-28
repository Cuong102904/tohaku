"""Bootstrap against a handed-over TEST source. Without one these skip with a BLOCKED reason."""

import dataclasses
import os

import pytest

from tohaku_cdc.bootstrap import bootstrap_source
from tohaku_cdc.policy import ColumnPolicy, ColumnRule
from tohaku_cdc.settings import CdcError, assert_test_target, load_settings
from tohaku_cdc.source import connect_source

pytestmark = pytest.mark.source


@pytest.fixture
def source_settings():
    needed = ("TOHAKU_SOURCE_HOST", "TOHAKU_ADMIN_USER", "TOHAKU_TEST_RUN_ID")
    if not all(os.environ.get(name) for name in needed):
        pytest.skip("BLOCKED: no test source handed over (needs TOHAKU_SOURCE_*, TOHAKU_ADMIN_*, TOHAKU_TEST_RUN_ID)")
    settings = load_settings(os.environ)
    assert_test_target(settings, os.environ["TOHAKU_TEST_RUN_ID"])
    return settings


def _admin_query(settings, query, params):
    conn = connect_source(settings, as_admin=True)
    try:
        return conn.execute(query, params).fetchall()
    finally:
        conn.close()


def _snapshot(settings):
    slots = _admin_query(settings, "SELECT slot_name, plugin, slot_type, database FROM pg_replication_slots "
                                   "WHERE slot_name = %s", (settings.slot_name,))
    tables = _admin_query(settings, "SELECT schemaname || '.' || tablename FROM pg_publication_tables "
                                    "WHERE pubname = %s ORDER BY 1", (settings.publication_name,))
    role = _admin_query(settings, "SELECT rolsuper, rolreplication FROM pg_roles WHERE rolname = %s",
                        (settings.source_user,))
    return slots, tables, role


def test_running_bootstrap_twice_changes_nothing(source_settings, policy):
    assert bootstrap_source(source_settings, policy).ok
    first = _snapshot(source_settings)
    assert bootstrap_source(source_settings, policy).ok
    assert _snapshot(source_settings) == first

    slots, tables, role = first
    assert len(slots) == 1 and slots[0][1:] == ("pgoutput", "logical", source_settings.source_database)
    assert len(tables) == 3
    assert role == [(False, True)], "the runtime role must be replication-capable and never superuser"
    connect_source(source_settings).close()  # the password set at creation still works


def test_schema_drift_stops_bootstrap_before_any_ddl(source_settings, policy):
    fresh = dataclasses.replace(
        source_settings, source_user=f"{source_settings.source_user}_drift", slot_name=f"{source_settings.slot_name}_drift")
    assert not _admin_query(fresh, "SELECT 1 FROM pg_roles WHERE rolname = %s", (fresh.source_user,)), "run id reused"
    tables = dict(policy.tables)
    tables["public.payment_intent"] += (ColumnRule("not_in_source", "varchar(8)", True, True, "forces drift"),)
    drifted = ColumnPolicy(tables=tables, keys=policy.keys)

    with pytest.raises(CdcError) as exc:
        bootstrap_source(fresh, drifted)
    assert exc.value.code == "PREFLIGHT_FAILED" and "SCHEMA_DRIFT" in exc.value.public_message
    assert not _admin_query(fresh, "SELECT 1 FROM pg_roles WHERE rolname = %s", (fresh.source_user,))
    assert not _admin_query(fresh, "SELECT 1 FROM pg_replication_slots WHERE slot_name = %s", (fresh.slot_name,))
