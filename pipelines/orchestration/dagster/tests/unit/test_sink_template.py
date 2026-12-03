"""The sink connector template renders to the config the spike proved, with run-scoped names."""

import json
import subprocess
from pathlib import Path

import pytest

from tohaku_lake.maintenance import RAW_RETENTION_CAP_HOURS

REPO = Path(__file__).resolve().parents[5]
MODULE = REPO / "pipelines" / "ingestion" / "iceberg-sink"
RENDER = MODULE / "scripts" / "render.sh"


def _run(*args: str, commit_ms: str | None = None, **env_vars: str):
    env = {"PATH": "/usr/bin:/bin", **env_vars}
    if commit_ms:
        env["COMMIT_MS"] = commit_ms
    return subprocess.run(["bash", str(RENDER), *args], capture_output=True, text=True, env=env)


def render(*args: str, commit_ms: str | None = None, **env_vars: str) -> dict:
    result = _run(*args, commit_ms=commit_ms, **env_vars)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


@pytest.fixture
def config() -> dict:
    return render(
        "tohaku.oltp.abc123", "test_abc123", "test-abc123", "tohaku-iceberg-control-test-abc123"
    )


EXPECTED_TABLES = (
    "payment_intent",
    "payment_attempt",
    "merchant_account",
    "business_profile",
    "merchant_connector_account",
    "gateway_status_map",
    "captures",
    "refund",
    "dispute",
    "customers",
    "address",
    "blocklist",
    "fraud_check",
)


def test_topics_are_the_all_13_run_scoped_table_topics(config):
    assert config["topics"] == ",".join(
        f"tohaku.oltp.abc123.public.{table}" for table in EXPECTED_TABLES
    )


def test_routing_targets_the_namespace_and_escapes_the_prefix(config):
    assert config["iceberg.tables"] == ",".join(f"test_abc123.{table}" for table in EXPECTED_TABLES)
    assert config["iceberg.tables.route-field"] == "_kafka.topic"
    for table in EXPECTED_TABLES:
        assert (
            config[f"iceberg.table.test_abc123.{table}.route-regex"]
            == rf"tohaku\.oltp\.abc123\.public\.{table}"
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
    assert config["transforms.received.timestamp.field"] == "kafka_ts"
    assert config["transforms.kafkameta.nested"] == "true"
    for key, value in config.items():
        assert "upsert" not in key.lower(), key
        assert "cdc" not in key, key
        assert "DebeziumTransform" not in str(value), key


def test_table_properties_are_set_by_config_not_sink_defaults(config):
    assert config["iceberg.tables.default-partition-by"] == "days(kafka_ts)"
    props = "iceberg.tables.auto-create-props."
    assert config[props + "write.format.default"] == "parquet"
    assert config[props + "write.parquet.compression-codec"] == "zstd"
    assert config[props + "write.target-file-size-bytes"] == "134217728"
    # Never shorter than the longest raw retention of the maintenance job: an engine that expires
    # by the table property alone must not drop the snapshot the next events load starts from.
    assert int(config[props + "history.expire.max-snapshot-age-ms"]) == (
        RAW_RETENTION_CAP_HOURS * 3600 * 1000
    )
    assert config[props + "write.metadata.delete-after-commit.enabled"] == "true"
    assert config[props + "write.metadata.previous-versions-max"] == "2016"


def test_commit_interval_defaults_to_production_and_is_overridable():
    args = ("tohaku.oltp", "raw", "cdc", "tohaku-iceberg-control")
    assert render(*args)["iceberg.control.commit.interval-ms"] == "300000"
    assert render(*args, commit_ms="60000")["iceberg.control.commit.interval-ms"] == "60000"


def test_no_placeholder_is_left_after_rendering(config):
    assert "{{" not in json.dumps(config)


def test_defaults_are_the_production_names():
    config = render()
    assert config["name"] == "tohaku-iceberg-cdc"
    assert config["topics"].startswith("tohaku.oltp.public.payment_intent")
    assert config["iceberg.control.topic"] == "tohaku-iceberg-control"
    assert config["iceberg.tables"] == ",".join(f"raw.{table}" for table in EXPECTED_TABLES)


def test_rejects_unsafe_arguments():
    assert _run("tohaku.oltp", 'raw"; x', "cdc", "ctl").returncode == 2


# -- spec 2026-11-12 section 5.1 items 1 and 4 ------------------------------------------------------


def test_previous_versions_max_is_2016(config):
    # 7 days of 5-minute commits: a catalog backup restored within that window finds its metadata.
    key = "iceberg.tables.auto-create-props.write.metadata.previous-versions-max"
    assert config[key] == "2016"
    assert (
        config["iceberg.tables.auto-create-props.write.metadata.delete-after-commit.enabled"]
        == "true"
    )


def test_endpoints_default_to_local(config):
    assert (
        config["value.converter.apicurio.registry.url"] == "http://registry:8080/apis/registry/v3"
    )
    assert config["key.converter.apicurio.registry.url"] == "http://registry:8080/apis/registry/v3"
    assert config["iceberg.catalog.uri"] == "http://lakekeeper:8181/catalog"
    assert config["iceberg.catalog.s3.endpoint"] == "http://rustfs:9000"
    assert config["iceberg.kafka.bootstrap.servers"] == "kafka:9092"
    assert "iceberg.catalog.credential" not in config


def test_endpoints_from_env():
    config = render(
        REGISTRY_URL="https://registry.prod:8443",
        CATALOG_URI="https://catalog.prod/catalog",
        S3_ENDPOINT="https://s3.prod",
        KAFKA_BOOTSTRAP="kafka-0.prod:9093,kafka-1.prod:9093",
    )
    assert (
        config["value.converter.apicurio.registry.url"]
        == "https://registry.prod:8443/apis/registry/v3"
    )
    assert config["iceberg.catalog.uri"] == "https://catalog.prod/catalog"
    assert config["iceberg.catalog.s3.endpoint"] == "https://s3.prod"
    assert config["iceberg.kafka.bootstrap.servers"] == "kafka-0.prod:9093,kafka-1.prod:9093"
    assert "{{" not in json.dumps(config)


def test_catalog_credential_optional():
    config = render(CATALOG_CREDENTIAL_KEY="catalog-credential")
    assert config["iceberg.catalog.credential"] == (
        "${file:/run/secrets/iceberg-sink.properties:catalog-credential}"
    )


@pytest.mark.parametrize(
    "name, value",
    [
        ("CATALOG_URI", "http://x;rm -rf /"),
        ("S3_ENDPOINT", "http://a|b"),
        ("KAFKA_BOOTSTRAP", "kafka:9092 x"),
        ("CATALOG_CREDENTIAL_KEY", "a b"),
    ],
)
def test_unsafe_value_rejected(name, value):
    assert _run(**{name: value}).returncode == 2
