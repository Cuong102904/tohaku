from pathlib import Path

import pytest

from tohaku_cdc.connector import register, render_connector
from tohaku_cdc.settings import CdcError, Settings, SourceReport


def test_connector_preserves_envelope(policy, tmp_path):
    c = render_connector(
        Settings("source", 5432, "payments_test", "cdc", tmp_path / "secret"), policy
    )
    assert c["database.password"] == "${file:/run/secrets/cdc.properties:password}"
    assert c["snapshot.mode"] == "initial"
    assert c["slot.drop.on.stop"] == "false"
    assert c.get("transforms", "") == ""
    for side in ("key", "value"):
        assert c[side + ".converter"] == "io.apicurio.registry.utils.converter.AvroConverter"
        prefix = side + ".converter.apicurio.registry."
        assert c[prefix + "url"] == "http://registry:8080/apis/registry/v3"
        assert {k[len(prefix) :]: v for k, v in c.items() if k.startswith(prefix)} == {
            "url": "http://registry:8080/apis/registry/v3",
            "auto-register": "true",
            "find-latest": "true",
            "as-confluent": "true",
            "headers.enabled": "false",
            "use-id": "contentId",
        }
    assert c["schema.name.adjustment.mode"] == "avro"
    assert not any(k.endswith("schemas.enable") for k in c)


def test_register_paths(policy, tmp_path, monkeypatch):
    from tohaku_cdc import connector

    s = Settings("source", 5432, "payments_test", "cdc", tmp_path / "secret")
    monkeypatch.setattr(
        connector, "inspect_source", lambda *a, **kw: SourceReport((), 170011, "0/1", True)
    )
    monkeypatch.setattr(connector, "registry_ready", lambda settings: True)

    class API:
        config = None
        errors = []
        puts = 0

        def get_config(self, name):
            return self.config

        def validate(self, config):
            return self.errors

        def put_config(self, name, config):
            self.puts += 1
            self.config = config

    api = API()
    api.errors = ["invalid"]
    with pytest.raises(CdcError):
        register(s, policy, api)
    assert api.puts == 0
    api.errors = []
    assert register(s, policy, api) == "created"
    assert register(s, policy, api) == "unchanged"
    assert api.puts == 1
    api.config["slot.name"] = "foreign"
    with pytest.raises(CdcError, match="identity"):
        register(s, policy, api)
    assert api.puts == 1


def test_register_refuses_when_registry_check_is_red(policy, tmp_path, monkeypatch):
    from tohaku_cdc import connector

    s = Settings("source", 5432, "payments_test", "cdc", tmp_path / "secret")
    monkeypatch.setattr(
        connector, "inspect_source", lambda *a, **kw: SourceReport((), 170011, "0/1", True)
    )
    monkeypatch.setattr(connector, "registry_ready", lambda settings: False)

    class API:
        puts = 0

        def get_config(self, name):
            return None

        def validate(self, config):
            return []

        def put_config(self, name, config):
            self.puts += 1

    api = API()
    with pytest.raises(CdcError, match="registry"):
        register(s, policy, api)
    assert api.puts == 0


def test_secret_canary_is_never_read(policy, tmp_path):
    secret = tmp_path / "missing-secret"
    s = Settings("source", 5432, "payments_test", "cdc", secret)
    assert "canary" not in str(render_connector(s, policy))


def test_cli_render_does_not_open_password(monkeypatch, tmp_path, capsys):
    from tohaku_cdc import settings
    from tohaku_cdc.cli import main

    for key, value in {
        "SOURCE_HOST": "source",
        "SOURCE_DATABASE": "p_test",
        "SOURCE_USER": "cdc",
        "SOURCE_PASSWORD_FILE": str(tmp_path / "missing"),
    }.items():
        monkeypatch.setenv("TOHAKU_" + key, value)
    monkeypatch.setattr(settings, "read_password", lambda path: pytest.fail("render opened secret"))
    assert main(["render"]) == 0
    assert "${file:/run/secrets/cdc.properties:password}" in capsys.readouterr().out


def test_output_topics_match_runtime_topic_bootstrap(policy):
    import json
    import re

    from tohaku_cdc.connector import output_topics
    from tohaku_cdc.settings import Settings

    script = (
        Path(__file__).resolve().parents[5] / "infra/services/kafka/init-topics.sh"
    ).read_text()
    line = next(text for text in script.splitlines() if "tohaku.oltp.public.payment_intent" in text)
    bootstrapped = re.search(r"for topic in (.+?); do", line).group(1).split()
    topics = output_topics("tohaku.oltp", policy)
    assert len(topics) == 16
    assert sorted(topics) == sorted(bootstrapped)
    assert "__debezium-heartbeat.tohaku.oltp.r1" in output_topics("tohaku.oltp.r1", policy)

    s = Settings("source", 5432, "payments_test", "cdc", Path("/tmp/missing-secret"))
    c = render_connector(s, policy)
    assert len(c["table.include.list"].split(",")) == 14
    assert r"public\.blocklist" in c["table.include.list"]
    assert r"cdc\.heartbeat" in c["table.include.list"]
    assert c["message.key.columns"] == "public.blocklist:merchant_id,fingerprint_id,profile_id"
    payments_template = json.loads(
        (Path(__file__).resolve().parents[2] / "connectors/payments.json").read_text()
    )
    assert "unavailable.value.placeholder" not in payments_template


def test_connector_config_has_converter_and_kafka_signal(policy, tmp_path):
    c = render_connector(
        Settings("source", 5432, "payments_test", "cdc", tmp_path / "secret"), policy
    )
    assert c["converters"] == "card_issuing_country"
    assert c["card_issuing_country.type"] == "io.tohaku.cdc.converters.CardIssuingCountryConverter"
    assert c["card_issuing_country.selector"] == r"public\.payment_attempt\.payment_method_data"
    assert c["signal.enabled.channels"] == "kafka"
    assert c["signal.kafka.topic"] == "tohaku.oltp.signal"
    assert c["signal.kafka.bootstrap.servers"] == "kafka:9092"
    assert c["read.only"] == "true"
    assert "signal.data.collection" not in c  # no signal table in the source
    assert r"public\.payment_attempt\.payment_method_data" in c["column.include.list"]


def test_converter_properties_absent_without_converter_columns(policy, tmp_path):
    from dataclasses import replace

    plain = {
        t: tuple(replace(r, converter=None, include=False) if r.converter else r for r in cols)
        for t, cols in policy.tables.items()
    }
    c = render_connector(
        Settings("source", 5432, "payments_test", "cdc", tmp_path / "secret"),
        replace(policy, tables=plain),
    )
    assert "converters" not in c
