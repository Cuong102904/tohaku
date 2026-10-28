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
