import json

import pytest

from tohaku_cdc.connector import IDENTITY_KEYS, connector_owns_slot, register, render_connector
from tohaku_cdc.policy import column_include_list
from tohaku_cdc.settings import CdcError

PASSWORD_REF = "${file:/run/secrets/cdc.properties:password}"


def test_connector_preserves_envelope(settings, policy):
    config = render_connector(settings, policy)
    assert config["database.password"] == PASSWORD_REF
    assert config["snapshot.mode"] == "initial"
    assert config["slot.drop.on.stop"] == "false"
    assert config.get("transforms", "") == ""
    assert config["value.converter.schemas.enable"] == "true"
    assert config["key.converter.schemas.enable"] == "true"


@pytest.mark.parametrize(("key", "value"), [
    ("publication.autocreate.mode", "disabled"),
    ("errors.tolerance", "none"),
    ("event.processing.failure.handling.mode", "fail"),
    ("errors.log.include.messages", "false"),
    ("skip.messages.without.change", "false"),
    ("tombstones.on.delete", "true"),
    ("provide.transaction.metadata", "true"),
    ("tasks.max", "1"),
    ("plugin.name", "pgoutput"),
    ("decimal.handling.mode", "precise"),
])
def test_protective_settings_follow_the_spec(settings, policy, key, value):
    assert render_connector(settings, policy)[key] == value


@pytest.mark.parametrize("key", ["exactly.once.support", "transaction.boundary"])
def test_exactly_once_is_not_requested(settings, policy, key):
    # Decision 011: delivery is at-least-once; Bronze deduplicates.
    assert key not in render_connector(settings, policy)


def test_identity_and_endpoint_come_from_settings(settings, policy):
    config = render_connector(settings, policy)
    assert config["connector.class"] == "io.debezium.connector.postgresql.PostgresConnector"
    assert config["database.hostname"] == "oltp" and config["database.port"] == "5432"
    assert config["database.dbname"] == "psp" and config["database.user"] == "tohaku_cdc"
    assert config["database.sslmode"] == "disable"
    assert config["slot.name"] == "tohaku_payments_cdc"
    assert config["publication.name"] == "tohaku_payments_pub"
    assert config["topic.prefix"] == "tohaku.oltp"


def test_only_the_three_reviewed_tables_and_columns_are_captured(settings, policy):
    config = render_connector(settings, policy)
    assert config["table.include.list"] == r"public\.payment_intent,public\.payment_attempt,cdc\.heartbeat"
    assert config["column.include.list"] == column_include_list(policy)
    assert "client_secret" not in config["column.include.list"]


def test_heartbeat_upserts_one_technical_row(settings, policy):
    config = render_connector(settings, policy)
    assert config["heartbeat.interval.ms"] == "10000"
    assert "cdc.heartbeat" in config["heartbeat.action.query"]
    assert "ON CONFLICT (id) DO UPDATE" in config["heartbeat.action.query"]


def test_every_value_is_a_string_as_connect_requires(settings, policy):
    assert all(isinstance(v, str) for v in render_connector(settings, policy).values())


def test_rendering_never_reads_or_emits_the_password(settings, policy, tmp_path):
    import dataclasses

    missing = dataclasses.replace(settings, source_password_file=tmp_path / "does-not-exist")
    rendered = json.dumps(render_connector(missing, policy))
    assert PASSWORD_REF in rendered and "s3cret" not in rendered


class FakeApi:
    def __init__(self, current=None, errors=()):
        self.current, self.errors = current, list(errors)
        self.calls: list[tuple] = []

    def get_config(self, name):
        self.calls.append(("get", name))
        return self.current

    def validate(self, config):
        self.calls.append(("validate", config["name"]))
        return self.errors

    def put_config(self, name, config):
        self.calls.append(("put", name))
        self.current = {"name": name, **config}


def test_register_creates_a_missing_connector_after_validating(settings, policy):
    api = FakeApi()
    assert register(settings, policy, api) == "created"
    assert [c[0] for c in api.calls] == ["get", "validate", "put"]


def test_register_twice_is_unchanged_and_sends_nothing(settings, policy):
    api = FakeApi()
    register(settings, policy, api)
    api.calls.clear()
    assert register(settings, policy, api) == "unchanged"
    assert [c[0] for c in api.calls] == ["get"]


def test_register_updates_a_changed_non_identity_setting(settings, policy):
    api = FakeApi()
    register(settings, policy, api)
    api.current["max.batch.size"] = "1"
    api.calls.clear()
    assert register(settings, policy, api) == "updated"
    assert [c[0] for c in api.calls] == ["get", "validate", "put"]


@pytest.mark.parametrize("key", IDENTITY_KEYS)
def test_register_refuses_to_change_the_connector_identity(settings, policy, key):
    api = FakeApi()
    register(settings, policy, api)
    api.current[key] = "something-else"
    api.calls.clear()
    with pytest.raises(CdcError) as exc:
        register(settings, policy, api)
    assert exc.value.code == "IDENTITY_CHANGED" and key in exc.value.public_message
    assert [c[0] for c in api.calls] == ["get"]


def test_validation_errors_stop_the_put(settings, policy):
    api = FakeApi(errors=["database.hostname: unreachable"])
    with pytest.raises(CdcError) as exc:
        register(settings, policy, api)
    assert exc.value.code == "CONNECTOR_INVALID" and "database.hostname" in exc.value.public_message
    assert ("put", "tohaku-payments-cdc") not in api.calls


def test_connector_owns_the_slot_only_when_identity_matches(settings, policy):
    api = FakeApi()
    assert connector_owns_slot(settings, api) is False
    register(settings, policy, api)
    assert connector_owns_slot(settings, api) is True
    api.current["slot.name"] = "someone_elses_slot"
    assert connector_owns_slot(settings, api) is False


def test_an_unreachable_connect_does_not_count_as_ownership(settings):
    class Down:
        def get_config(self, name):
            raise CdcError("CONNECT_UNREACHABLE", "down")

    assert connector_owns_slot(settings, Down()) is False
