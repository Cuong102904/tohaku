import re
from dataclasses import replace

import pytest
import yaml

from tohaku_cdc.policy import (
    CONVERTERS,
    column_include_list,
    effective_keys,
    load_policy,
    message_key_columns_param,
    validate_schema,
)
from tohaku_cdc.settings import CdcError


def test_policy_covers_all_13_oltp_tables_and_487_columns(policy):
    expected_counts = {
        "public.address": (20, 7),
        "public.blocklist": (8, 6),
        "public.business_profile": (68, 42),
        "public.captures": (19, 15),
        "public.customers": (21, 9),
        "public.dispute": (27, 23),
        "public.fraud_check": (20, 15),
        "public.gateway_status_map": (20, 17),
        "public.merchant_account": (37, 19),
        "public.merchant_connector_account": (29, 15),
        "public.payment_attempt": (97, 70),
        "public.payment_intent": (82, 57),
        "public.refund": (39, 27),
    }
    oltp = {t: cols for t, cols in policy.tables.items() if t != "cdc.heartbeat"}
    assert set(oltp) == set(expected_counts)
    assert sum(len(cols) for cols in oltp.values()) == 487
    for table, (total, included) in expected_counts.items():
        cols = oltp[table]
        assert len(cols) == total
        assert sum(c.include for c in cols) == included


def test_blocklist_message_keys_and_effective_keys(policy):
    assert policy.keys["public.blocklist"] == ()
    assert policy.message_keys["public.blocklist"] == (
        "merchant_id",
        "fingerprint_id",
        "profile_id",
    )
    assert effective_keys(policy, "public.blocklist") == (
        "merchant_id",
        "fingerprint_id",
        "profile_id",
    )
    assert effective_keys(policy, "public.refund") == ("merchant_id", "refund_id")
    assert (
        message_key_columns_param(policy)
        == "public.blocklist:merchant_id,fingerprint_id,profile_id"
    )


def test_forbids_text_array_include_and_keyless_without_message_keys(tmp_path):
    base = {
        "tables": {
            "public.demo": [
                {
                    "name": "id",
                    "pg_type": "VARCHAR(64)",
                    "nullable": False,
                    "include": True,
                    "reason": "key",
                },
                {
                    "name": "domains",
                    "pg_type": "TEXT[]",
                    "nullable": True,
                    "include": True,
                    "reason": "bad",
                },
            ]
        },
        "keys": {"public.demo": ["id"]},
    }
    p = tmp_path / "policy.yaml"
    p.write_text(yaml.safe_dump(base))
    with pytest.raises(CdcError):
        load_policy(p)

    base["tables"]["public.demo"][1]["include"] = False
    base["keys"]["public.demo"] = []
    p.write_text(yaml.safe_dump(base))
    with pytest.raises(CdcError):
        load_policy(p)


def _jsonb_policy(tmp_path, **extra):
    col = {
        "name": "doc",
        "pg_type": "JSONB",
        "nullable": True,
        "include": True,
        "reason": "x",
        **extra,
    }
    key = {
        "name": "id",
        "pg_type": "VARCHAR(64)",
        "nullable": False,
        "include": True,
        "reason": "k",
    }
    p = tmp_path / "policy.yaml"
    p.write_text(
        yaml.safe_dump({"tables": {"public.demo": [key, col]}, "keys": {"public.demo": ["id"]}})
    )
    return p


def test_jsonb_include_needs_a_registered_converter(tmp_path):
    with pytest.raises(CdcError):
        load_policy(_jsonb_policy(tmp_path))
    with pytest.raises(CdcError):
        load_policy(_jsonb_policy(tmp_path, converter="unregistered"))
    with pytest.raises(CdcError):  # converter on an excluded column makes no sense
        load_policy(_jsonb_policy(tmp_path, converter="card_issuing_country", include=False))
    ok = load_policy(_jsonb_policy(tmp_path, converter="card_issuing_country"))
    assert ok.tables["public.demo"][1].converter == "card_issuing_country"


def test_converter_only_on_jsonb(tmp_path):
    p = _jsonb_policy(tmp_path, converter="card_issuing_country", pg_type="VARCHAR(64)")
    with pytest.raises(CdcError):
        load_policy(p)


def test_manifest(policy):
    assert len(policy.tables["public.payment_intent"]) == 82
    assert len(policy.tables["public.payment_attempt"]) == 97
    assert policy.keys["public.payment_attempt"] == ("attempt_id", "merchant_id")
    for table, cols in policy.tables.items():
        assert len({c.name for c in cols}) == len(cols)
        for c in cols:
            assert c.reason
            if c.name in policy.keys[table]:
                assert c.include
            if c.pg_type.lower() in {"bytea", "json", "jsonb", "jsonb[]"}:
                assert not c.include or c.converter in CONVERTERS
    pmd = next(
        c for c in policy.tables["public.payment_attempt"] if c.name == "payment_method_data"
    )
    assert pmd.include and pmd.converter == "card_issuing_country"
    assert r"public\.payment_attempt\.merchant_id" in column_include_list(policy)
    assert all(c.ok for c in validate_schema(policy.tables, policy))


def test_drift(policy, changed_schema):
    assert any(
        c.code == "SCHEMA_DRIFT" and not c.ok for c in validate_schema(changed_schema, policy)
    )
    actual = dict(policy.tables)
    actual["public.payment_attempt"] += (
        replace(actual["public.payment_attempt"][0], name="new_column"),
    )
    assert any(not c.ok for c in validate_schema(actual, policy))


def test_type_aliases(policy):
    actual = {
        t: tuple(
            replace(
                c,
                pg_type=c.pg_type.replace("VARCHAR", "character varying")
                .replace("TIMESTAMP WITH TIME ZONE", "timestamptz")
                .replace("TIMESTAMP", "timestamp without time zone")
                .replace("BIGINT", "int8"),
            )
            for c in cols
        )
        for t, cols in policy.tables.items()
    }
    assert all(c.ok for c in validate_schema(actual, policy))


def test_metadata_drift(policy):
    for field, value in [
        ("pg_type", "VARCHAR(65)"),
        ("pg_type", "OtherEnum"),
        ("pg_type", "JSONB[]"),
        ("nullable", True),
    ]:
        actual = dict(policy.tables)
        cols = actual["public.payment_intent"]
        actual["public.payment_intent"] = (replace(cols[0], **{field: value}),) + cols[1:]
        assert any(not c.ok for c in validate_schema(actual, policy))


def test_scalar_exclusions(policy):
    excluded = {
        "payment_intent": "description return_url extended_return_url statement_descriptor_name statement_descriptor_suffix client_secret merchant_order_reference_id created_by",
        "payment_attempt": "error_message error_reason unified_message issuer_error_message cancellation_reason payment_token encoded_data connector_transaction_data processor_transaction_data created_by payment_account_reference",
    }
    for table, names in excluded.items():
        columns = {c.name: c for c in policy.tables["public." + table]}
        assert all(not columns[name].include for name in names.split())
    kept = {c.name: c.include for c in policy.tables["public.payment_attempt"]}
    assert all(kept[n] for n in ("error_code", "unified_code", "card_network"))


def test_hyperswitch_enums_match_quoted_source_types(policy):
    # format_type() on Hyperswitch returns quoted, case-sensitive enum names such as "IntentStatus".
    builtin = (
        "varchar",
        "timestamp",
        "bigint",
        "smallint",
        "integer",
        "boolean",
        "text",
        "bytea",
        "json",
    )
    actual = {
        t: tuple(
            replace(
                c,
                pg_type=c.pg_type
                if c.pg_type.lower().startswith(builtin)
                else '"' + c.pg_type.strip('"') + '"',
            )
            for c in cols
        )
        for t, cols in policy.tables.items()
    }
    assert all(c.ok for c in validate_schema(actual, policy))


# Columns that can carry card data or personal data (AGENTS.md: no sensitive data in the lake).
SENSITIVE_COLUMN = re.compile(
    r"^(card_(number|cvc|cvv|holder_name|exp_(month|year))|pan|cvc|cvv|first_name|last_name"
    r"|line[123]|zip|city|state|email|phone(_number|_country_code)?|name|date_of_birth|dob"
    r"|password|secret|api_key|payment_token|payment_method_data|encrypted_.*"
    r"|customer_details|metadata|connector_metadata|feature_metadata|description)$"
)


def test_no_sensitive_column_is_captured(policy):
    leaked = [
        f"{table}.{c.name}"
        for table, cols in policy.tables.items()
        for c in cols
        if c.include and SENSITIVE_COLUMN.match(c.name) and c.converter not in CONVERTERS
    ]
    assert not leaked, (
        f"{leaked} would put card or personal data into the lake. Set include: false in "
        "column-policy.yaml; do not widen the capture (docs/decisions/008, AGENTS.md data rules)."
    )
