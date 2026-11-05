"""The sink connector template renders to the config the spike proved, with run-scoped names."""

import json
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[5]
MODULE = REPO / "pipelines" / "ingestion" / "iceberg-sink"
RENDER = MODULE / "scripts" / "render.sh"


def render(*args: str, commit_ms: str | None = None) -> dict:
    env = {"PATH": "/usr/bin:/bin"}
    if commit_ms:
        env["COMMIT_MS"] = commit_ms
    result = subprocess.run(
        ["bash", str(RENDER), *args], capture_output=True, text=True, check=True, env=env
    )
    return json.loads(result.stdout)


@pytest.fixture
def config() -> dict:
    return render(
        "tohaku.oltp.abc123", "test_abc123", "test-abc123", "tohaku-iceberg-control-test-abc123"
    )


def test_topics_are_the_two_run_scoped_table_topics(config):
    assert config["topics"] == (
        "tohaku.oltp.abc123.public.payment_intent,tohaku.oltp.abc123.public.payment_attempt"
    )


def test_routing_targets_the_namespace_and_escapes_the_prefix(config):
    assert config["iceberg.tables"] == (
        "test_abc123.cdc_payment_intent_raw,test_abc123.cdc_payment_attempt_raw"
    )
    assert config["iceberg.tables.route-field"] == "_kafka.topic"
    assert config["iceberg.table.test_abc123.cdc_payment_attempt_raw.route-regex"] == (
        r"tohaku\.oltp\.abc123\.public\.payment_attempt"
    )
    assert config["iceberg.table.test_abc123.cdc_payment_intent_raw.route-regex"] == (
        r"tohaku\.oltp\.abc123\.public\.payment_intent"
    )


def test_names_and_control_topic(config):
    assert config["name"] == "tohaku-iceberg-test-abc123"
    assert config["iceberg.control.topic"] == "tohaku-iceberg-control-test-abc123"


def test_delivery_semantics(config):
    assert config["consumer.override.isolation.level"] == "read_committed"
    assert config["errors.tolerance"] == "none"


def test_raw_nested_mode_without_cdc_or_upsert(config):
    assert config["transforms"] == "received,kafkameta"
    assert (
        config["transforms.received.type"]
        == "org.apache.kafka.connect.transforms.InsertField$Value"
    )
    assert config["transforms.received.timestamp.field"] == "received_at"
    assert config["transforms.kafkameta.nested"] == "true"
    for key, value in config.items():
        assert "upsert" not in key.lower(), key
        # Table names contain "cdc_payment_*"; no config key may select a cdc mode.
        assert "cdc" not in key.replace("cdc_payment", ""), key
        assert "DebeziumTransform" not in str(value), key


def test_table_properties_are_set_by_config_not_sink_defaults(config):
    assert config["iceberg.tables.default-partition-by"] == "days(received_at)"
    props = "iceberg.tables.auto-create-props."
    assert config[props + "write.format.default"] == "parquet"
    assert config[props + "write.parquet.compression-codec"] == "zstd"
    assert config[props + "write.target-file-size-bytes"] == "134217728"
    assert config[props + "history.expire.max-snapshot-age-ms"] == "259200000"
    assert config[props + "write.metadata.delete-after-commit.enabled"] == "true"
    assert config[props + "write.metadata.previous-versions-max"] == "20"


def test_commit_interval_defaults_to_production_and_is_overridable():
    args = ("tohaku.oltp", "bronze", "cdc", "tohaku-iceberg-control")
    assert render(*args)["iceberg.control.commit.interval-ms"] == "300000"
    assert render(*args, commit_ms="60000")["iceberg.control.commit.interval-ms"] == "60000"


def test_no_placeholder_is_left_after_rendering(config):
    assert "{{" not in json.dumps(config)


def test_defaults_are_the_production_names():
    config = render()
    assert config["name"] == "tohaku-iceberg-cdc"
    assert config["topics"].startswith("tohaku.oltp.public.payment_intent")
    assert config["iceberg.control.topic"] == "tohaku-iceberg-control"


def test_rejects_unsafe_arguments():
    with pytest.raises(subprocess.CalledProcessError):
        render("tohaku.oltp", 'bronze"; x', "cdc", "ctl")
