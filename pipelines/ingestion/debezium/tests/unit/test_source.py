import dataclasses

import pytest

from tohaku_cdc.policy import ColumnRule
from tohaku_cdc.source import SlotInfo, evaluate_source

INTENT = "public.payment_intent"


def failed(report):
    return {c.code for c in report.checks if not c.ok}


def test_a_healthy_source_passes_both_phases(good_facts, policy, settings):
    for phase in ("prepare", "ready"):
        report = evaluate_source(good_facts, policy, settings, phase=phase)
        assert report.ok and not failed(report), phase
    assert report.server_version_num == 170011
    assert report.current_lsn == "0/16B3748"


def test_wrong_server_version_is_reported(good_facts, policy, settings):
    facts = dataclasses.replace(good_facts, server_version_num=170010)
    assert "VERSION" in failed(evaluate_source(facts, policy, settings, phase="prepare"))


def test_replica_wal_level_is_rejected(good_facts, policy, settings):
    facts = dataclasses.replace(good_facts, wal_level="replica")
    report = evaluate_source(facts, policy, settings, phase="prepare")
    assert not report.ok
    assert any(c.code == "WAL_LEVEL" and not c.ok for c in report.checks)


@pytest.mark.parametrize("libraries", ["test_decoding", "", "wal2json"])
def test_pgoutput_must_be_whitelisted_when_the_setting_exists(good_facts, policy, settings, libraries):
    facts = dataclasses.replace(good_facts, output_plugin_libraries=libraries)
    assert "OUTPUT_PLUGIN" in failed(evaluate_source(facts, policy, settings, phase="prepare"))


def test_servers_without_the_whitelist_setting_are_accepted(good_facts, policy, settings):
    facts = dataclasses.replace(good_facts, output_plugin_libraries=None)
    assert "OUTPUT_PLUGIN" not in failed(evaluate_source(facts, policy, settings, phase="prepare"))


def test_standby_servers_and_wrong_encoding_are_rejected(good_facts, policy, settings):
    assert "PRIMARY" in failed(evaluate_source(
        dataclasses.replace(good_facts, in_recovery=True), policy, settings, phase="prepare"))
    assert "ENCODING" in failed(evaluate_source(
        dataclasses.replace(good_facts, server_encoding="SQL_ASCII"), policy, settings, phase="prepare"))


def test_unlimited_slot_wal_retention_is_rejected(good_facts, policy, settings):
    facts = dataclasses.replace(good_facts, wal_budget_bytes=None)
    assert "WAL_BUDGET" in failed(evaluate_source(facts, policy, settings, phase="prepare"))


def test_too_few_slots_or_senders_are_rejected(good_facts, policy, settings):
    few_slots = dataclasses.replace(good_facts, max_replication_slots=3)
    few_senders = dataclasses.replace(good_facts, max_wal_senders=3)
    assert "SLOT_CAPACITY" in failed(evaluate_source(few_slots, policy, settings, phase="prepare"))
    assert "WAL_SENDERS" in failed(evaluate_source(few_senders, policy, settings, phase="prepare"))


def test_no_free_slot_blocks_creation_but_an_existing_slot_does_not(good_facts, policy, settings):
    other = tuple(SlotInfo(f"other_{i}", "pgoutput", "logical", "other_db", False, "reserved") for i in range(4))
    full = dataclasses.replace(good_facts, slots=other)
    assert "SLOT_FREE" in failed(evaluate_source(full, policy, settings, phase="prepare"))
    with_ours = dataclasses.replace(good_facts, slots=other[:3] + good_facts.slots)
    assert "SLOT_FREE" not in failed(evaluate_source(with_ours, policy, settings, phase="prepare"))


def test_missing_primary_key_is_rejected(good_facts, policy, settings):
    keys = {**good_facts.primary_keys}
    del keys[INTENT]
    facts = dataclasses.replace(good_facts, primary_keys=keys)
    assert "PRIMARY_KEY" in failed(evaluate_source(facts, policy, settings, phase="prepare"))


def test_a_new_unreviewed_bytea_column_is_schema_drift(good_facts, policy, settings):
    columns = {**good_facts.columns}
    columns[INTENT] = columns[INTENT] + (ColumnRule("secret_blob", "bytea", True, True, "observed"),)
    facts = dataclasses.replace(good_facts, columns=columns)
    report = evaluate_source(facts, policy, settings, phase="prepare")
    assert "SCHEMA_DRIFT" in failed(report)
    assert any("secret_blob" in c.message for c in report.checks)


@pytest.mark.parametrize("override", [{"database": "other_db"}, {"plugin": "wal2json"}, {"slot_type": "physical"}, {"wal_status": "lost"}])
def test_a_slot_that_is_not_ours_to_use_is_rejected_in_both_phases(good_facts, policy, settings, override):
    slot = dataclasses.replace(good_facts.slots[0], **override)
    facts = dataclasses.replace(good_facts, slots=(slot,))
    for phase in ("prepare", "ready"):
        assert "SLOT" in failed(evaluate_source(facts, policy, settings, phase=phase)), phase


def test_prepare_allows_what_bootstrap_will_create(good_facts, policy, settings):
    facts = dataclasses.replace(
        good_facts, slots=(), publication_tables=None, replica_identity={}, role=None, privileges={},
        columns={t: c for t, c in good_facts.columns.items() if t != "cdc.heartbeat"},
        primary_keys={t: k for t, k in good_facts.primary_keys.items() if t != "cdc.heartbeat"},
    )
    assert evaluate_source(facts, policy, settings, phase="prepare").ok


def test_ready_requires_everything_bootstrap_creates(good_facts, policy, settings):
    facts = dataclasses.replace(
        good_facts, slots=(), publication_tables=None, replica_identity={}, role=None, privileges={},
        columns={t: c for t, c in good_facts.columns.items() if t != "cdc.heartbeat"},
    )
    assert {"SLOT", "PUBLICATION", "REPLICA_IDENTITY", "ROLE", "PRIVILEGES", "SCHEMA_DRIFT"} <= failed(
        evaluate_source(facts, policy, settings, phase="ready"))


def test_a_publication_with_other_tables_is_rejected_in_both_phases(good_facts, policy, settings):
    facts = dataclasses.replace(good_facts, publication_tables=(INTENT, "public.other_table"))
    for phase in ("prepare", "ready"):
        assert "PUBLICATION" in failed(evaluate_source(facts, policy, settings, phase=phase)), phase


def test_replica_identity_must_be_full_in_ready(good_facts, policy, settings):
    facts = dataclasses.replace(good_facts, replica_identity={**good_facts.replica_identity, INTENT: "d"})
    assert "REPLICA_IDENTITY" in failed(evaluate_source(facts, policy, settings, phase="ready"))
    assert "REPLICA_IDENTITY" not in failed(evaluate_source(facts, policy, settings, phase="prepare"))


@pytest.mark.parametrize("role", [
    {"superuser": True}, {"replication": False}, {"can_login": False},
])
def test_the_runtime_role_must_be_a_plain_replication_login(good_facts, policy, settings, role):
    facts = dataclasses.replace(good_facts, role=dataclasses.replace(good_facts.role, **role))
    assert "ROLE" in failed(evaluate_source(facts, policy, settings, phase="ready"))


@pytest.mark.parametrize("key", [
    "schema:public:USAGE", "schema:cdc:USAGE", f"table:{INTENT}:SELECT",
    "table:cdc.heartbeat:INSERT", "table:cdc.heartbeat:UPDATE",
])
def test_every_missing_grant_is_reported(good_facts, policy, settings, key):
    facts = dataclasses.replace(good_facts, privileges={**good_facts.privileges, key: False})
    report = evaluate_source(facts, policy, settings, phase="ready")
    assert any(c.code == "PRIVILEGES" and not c.ok and key.split(":", 1)[1] in c.message for c in report.checks)


def _message(report, code):
    return next(c.message for c in report.checks if c.code == code)


def test_plugin_messages_say_what_was_actually_seen(good_facts, policy, settings):
    listed = evaluate_source(good_facts, policy, settings, phase="prepare")
    assert "whitelisted" in _message(listed, "OUTPUT_PLUGIN")
    hidden = evaluate_source(dataclasses.replace(good_facts, output_plugin_libraries=None), policy, settings, phase="ready")
    assert "not visible" in _message(hidden, "OUTPUT_PLUGIN")
    missing = evaluate_source(dataclasses.replace(good_facts, output_plugin_libraries="test_decoding"), policy, settings, phase="prepare")
    assert "not in output_plugin_libraries" in _message(missing, "OUTPUT_PLUGIN")
