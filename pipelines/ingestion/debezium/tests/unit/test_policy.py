from dataclasses import replace

from tohaku_cdc.policy import column_include_list, validate_schema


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
                assert not c.include
    assert not next(
        c for c in policy.tables["public.payment_attempt"] if c.name == "payment_method_data"
    ).include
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
