import dataclasses

import pytest

from tohaku_cdc.policy import column_include_list, load_policy, validate_schema
from tohaku_cdc.settings import CdcError

INTENT = "public.payment_intent"
ATTEMPT = "public.payment_attempt"

INTENT_SCALAR_EXCLUDED = {
    "description", "return_url", "extended_return_url", "statement_descriptor_name",
    "statement_descriptor_suffix", "client_secret", "merchant_order_reference_id", "created_by",
}
ATTEMPT_SCALAR_EXCLUDED = {
    "error_message", "error_reason", "unified_message", "issuer_error_message",
    "cancellation_reason", "payment_token", "encoded_data", "connector_transaction_data",
    "processor_transaction_data", "created_by", "payment_account_reference",
}


def _by_name(policy, table):
    return {c.name: c for c in policy.tables[table]}


def test_manifest_lists_every_source_column(policy):
    assert len(policy.tables[INTENT]) == 82
    assert len(policy.tables[ATTEMPT]) == 97


def test_composite_keys_match_the_source(policy):
    assert policy.keys[INTENT] == ("payment_id", "merchant_id")
    assert policy.keys[ATTEMPT] == ("attempt_id", "merchant_id")
    assert policy.keys["cdc.heartbeat"] == ("id",)


def test_key_columns_are_always_included(policy):
    for table, key in policy.keys.items():
        cols = _by_name(policy, table)
        assert all(cols[k].include for k in key), table


def test_payment_method_data_is_excluded(policy):
    assert not _by_name(policy, ATTEMPT)["payment_method_data"].include


@pytest.mark.parametrize("table", [INTENT, ATTEMPT])
def test_every_binary_and_json_column_is_excluded(policy, table):
    risky = [c for c in policy.tables[table] if c.pg_type in {"bytea", "json", "jsonb", "jsonb[]"}]
    assert risky, "fixture sanity: the tables do have such columns"
    assert not [c.name for c in risky if c.include]


def test_scalar_columns_named_in_the_spec_are_excluded(policy):
    intent, attempt = _by_name(policy, INTENT), _by_name(policy, ATTEMPT)
    assert not [n for n in INTENT_SCALAR_EXCLUDED if intent[n].include]
    assert not [n for n in ATTEMPT_SCALAR_EXCLUDED if attempt[n].include]


def test_business_dimensions_are_kept(policy):
    attempt, intent = _by_name(policy, ATTEMPT), _by_name(policy, INTENT)
    for name in ("status", "amount", "currency", "connector", "error_code", "unified_code",
                 "card_network", "payment_method", "created_at", "modified_at"):
        assert attempt[name].include, name
    for name in ("status", "amount", "currency", "created_at", "modified_at"):
        assert intent[name].include, name


def test_heartbeat_columns_are_included(policy):
    assert all(c.include for c in policy.tables["cdc.heartbeat"])
    assert {c.name for c in policy.tables["cdc.heartbeat"]} == {"id", "updated_at"}


def test_include_list_escapes_names_and_leaves_out_excluded_columns(policy):
    include = column_include_list(policy)
    assert "public\\.payment_attempt\\.merchant_id" in include
    assert "cdc\\.heartbeat\\.updated_at" in include
    assert "payment_method_data" not in include
    assert "client_secret" not in include
    assert "," in include and " " not in include


def test_identical_schema_has_no_drift(policy, actual_schema):
    results = validate_schema(actual_schema, policy)
    assert results and all(r.ok for r in results)


def test_changed_column_type_is_drift(policy, changed_schema):
    results = validate_schema(changed_schema, policy)
    assert any(r.code == "SCHEMA_DRIFT" and not r.ok for r in results)


def test_unreviewed_new_column_is_drift(policy, schema_with_new_column):
    results = validate_schema(schema_with_new_column, policy)
    bad = [r for r in results if r.code == "SCHEMA_DRIFT" and not r.ok]
    assert any("brand_new_column" in r.message for r in bad)


def test_missing_table_is_drift(policy, actual_schema):
    del actual_schema[INTENT]
    results = validate_schema(actual_schema, policy)
    assert any(r.code == "SCHEMA_DRIFT" and not r.ok and INTENT in r.message for r in results)


def test_changed_nullability_is_drift(policy, actual_schema):
    actual_schema[INTENT] = tuple(
        dataclasses.replace(c, nullable=not c.nullable) if c.name == "currency" else c
        for c in actual_schema[INTENT]
    )
    assert any(not r.ok for r in validate_schema(actual_schema, policy))


def test_postgres_type_spellings_are_not_drift(policy, actual_schema):
    spelled = {
        "varchar(64)": "character varying(64)",
        "timestamp": "timestamp without time zone",
        "integer": "int4",
        "timestamptz": "timestamp with time zone",
    }
    actual_schema = {
        table: tuple(dataclasses.replace(c, pg_type=spelled.get(c.pg_type, c.pg_type)) for c in columns)
        for table, columns in actual_schema.items()
    }
    assert "timestamp with time zone" in {c.pg_type for c in actual_schema["cdc.heartbeat"]}
    assert all(r.ok for r in validate_schema(actual_schema, policy))


def _write(tmp_path, columns, key="[a]"):
    path = tmp_path / "policy.yaml"
    path.write_text(
        "tables:\n  public.t:\n    key: " + key + "\n    columns:\n" + columns, encoding="utf-8"
    )
    return path


def test_load_policy_rejects_an_included_json_column(tmp_path):
    cols = (
        '      - {name: a, pg_type: "bigint", nullable: false, include: true, reason: "pk"}\n'
        '      - {name: b, pg_type: "jsonb", nullable: true, include: true, reason: "oops"}\n'
    )
    with pytest.raises(CdcError) as exc:
        load_policy(_write(tmp_path, cols))
    assert exc.value.code == "POLICY_INVALID"


def test_load_policy_rejects_an_excluded_key_column(tmp_path):
    cols = '      - {name: a, pg_type: "bigint", nullable: false, include: false, reason: "no"}\n'
    with pytest.raises(CdcError) as exc:
        load_policy(_write(tmp_path, cols))
    assert exc.value.code == "POLICY_INVALID"


def test_load_policy_rejects_duplicate_column_names(tmp_path):
    row = '      - {name: a, pg_type: "bigint", nullable: false, include: true, reason: "pk"}\n'
    with pytest.raises(CdcError) as exc:
        load_policy(_write(tmp_path, row + row))
    assert exc.value.code == "POLICY_INVALID"
