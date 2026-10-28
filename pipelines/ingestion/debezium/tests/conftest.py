import dataclasses
from pathlib import Path

import pytest

POLICY_PATH = Path(__file__).resolve().parents[1] / "connectors" / "column-policy.yaml"


@pytest.fixture
def policy():
    from tohaku_cdc.policy import load_policy

    return load_policy(POLICY_PATH)


@pytest.fixture
def valid_env(tmp_path):
    secret = tmp_path / "source-password"
    secret.write_text("s3cret\n", encoding="utf-8")
    return {
        "TOHAKU_SOURCE_HOST": "oltp",
        "TOHAKU_SOURCE_DATABASE": "psp",
        "TOHAKU_SOURCE_USER": "tohaku_cdc",
        "TOHAKU_SOURCE_PASSWORD_FILE": str(secret),
    }


@pytest.fixture
def actual_schema(policy):
    """A source schema that matches the manifest exactly."""
    return dict(policy.tables)


@pytest.fixture
def changed_schema(policy):
    """Source schema where payment_attempt.amount changed from BIGINT to DOUBLE PRECISION."""
    tables = dict(policy.tables)
    tables["public.payment_attempt"] = tuple(
        dataclasses.replace(c, pg_type="double precision") if c.name == "amount" else c
        for c in tables["public.payment_attempt"]
    )
    return tables


@pytest.fixture
def schema_with_new_column(policy):
    """Source schema where payment_intent gained a column the manifest has not reviewed."""
    from tohaku_cdc.policy import ColumnRule

    tables = dict(policy.tables)
    tables["public.payment_intent"] = tables["public.payment_intent"] + (
        ColumnRule("brand_new_column", "varchar(64)", True, True, "added by source"),
    )
    return tables


@pytest.fixture
def settings(valid_env):
    from tohaku_cdc.settings import load_settings

    return load_settings(valid_env)


@pytest.fixture
def good_facts(policy, settings):
    """Facts of a source that passes every check in phase 'ready'."""
    from tohaku_cdc.source import RoleInfo, SlotInfo, SourceFacts

    business = [t for t in policy.tables if t != "cdc.heartbeat"]
    privileges = {"schema:public:USAGE": True, "schema:cdc:USAGE": True}
    for table in business:
        privileges[f"table:{table}:SELECT"] = True
    for priv in ("SELECT", "INSERT", "UPDATE"):
        privileges[f"table:cdc.heartbeat:{priv}"] = True
    return SourceFacts(
        server_version_num=170011,
        server_encoding="UTF8",
        in_recovery=False,
        current_lsn="0/16B3748",
        wal_level="logical",
        max_replication_slots=4,
        max_wal_senders=4,
        wal_budget_bytes=1024**3,
        output_plugin_libraries="pgoutput, test_decoding",
        slots=(SlotInfo(settings.slot_name, "pgoutput", "logical", settings.source_database, True, "reserved"),),
        publication_tables=tuple(sorted(policy.tables)),
        columns=dict(policy.tables),
        primary_keys=dict(policy.keys),
        replica_identity={t: "f" for t in business},
        role=RoleInfo(settings.source_user, superuser=False, replication=True, can_login=True),
        privileges=privileges,
    )
