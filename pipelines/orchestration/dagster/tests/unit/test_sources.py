"""The source tables and their keys are declared once (column_handling.yml -> type map meta) and
every other list of tables agrees with it."""

import json
from pathlib import Path

import pytest
import yaml

from tohaku_lake.sources import DEFAULT_DBT_PROJECT_DIR, SOURCE_TABLES, load_source_tables

DAGSTER = Path(__file__).resolve().parents[2]
REPO = DAGSTER.parents[2]
AVRO = DAGSTER / "tests" / "fixtures" / "avro"
SINK_TEMPLATE = REPO / "pipelines" / "ingestion" / "iceberg-sink" / "connectors" / "cdc-oltp.json"
DEBEZIUM_CONNECTOR = (
    REPO / "pipelines" / "ingestion" / "debezium" / "src" / "tohaku_cdc" / "connector.py"
)


def test_source_tables_come_from_the_type_maps():
    assert SOURCE_TABLES == {
        "payment_intent": ("payment_id", "merchant_id"),
        "payment_attempt": ("attempt_id", "merchant_id"),
        "merchant_account": ("merchant_id",),
        "business_profile": ("profile_id",),
        "merchant_connector_account": ("merchant_connector_id",),
        "gateway_status_map": ("connector", "flow", "sub_flow", "code", "message"),
        "captures": ("capture_id",),
        "refund": ("merchant_id", "refund_id"),
        "dispute": ("dispute_id",),
        "customers": ("customer_id", "merchant_id"),
        "address": ("address_id",),
        "blocklist": ("merchant_id", "fingerprint_id", "profile_id"),
        "fraud_check": ("frm_id",),
    }


@pytest.mark.parametrize("table", sorted(SOURCE_TABLES))
def test_primary_key_is_the_debezium_key(table):
    """Debezium's Key schema carries the Postgres primary key: the declared key must match it."""
    key_schema = json.loads((AVRO / f"{table}-key.avsc").read_text())
    assert SOURCE_TABLES[table] == tuple(field["name"] for field in key_schema["fields"])


@pytest.mark.parametrize("table", sorted(SOURCE_TABLES))
def test_stg_model_takes_its_key_from_the_type_map(table):
    sql = (DEFAULT_DBT_PROJECT_DIR / "models" / "core" / f"stg_{table}.sql").read_text()
    assert f"cdc_primary_key('raw', '{table}')" in sql


def test_sink_template_routes_exactly_the_source_tables():
    template = json.loads(SINK_TEMPLATE.read_text())
    topics = {topic.rsplit(".", 1)[-1] for topic in template["topics"].split(",")}
    tables = {name.rsplit(".", 1)[-1] for name in template["iceberg.tables"].split(",")}
    assert topics == tables == set(SOURCE_TABLES)


def test_debezium_captures_every_source_table():
    policy_path = (
        REPO / "pipelines" / "ingestion" / "debezium" / "connectors" / "column-policy.yaml"
    )
    policy = yaml.safe_load(policy_path.read_text())
    captured = set(policy["tables"])
    assert {f"public.{table}" for table in SOURCE_TABLES} <= captured
    assert "table.include.list" in DEBEZIUM_CONNECTOR.read_text()


def test_type_map_without_primary_key_is_rejected(tmp_path):
    (tmp_path / "type_maps").mkdir()
    document = {"version": 2, "sources": [{"name": "raw", "tables": [{"name": "t", "meta": {}}]}]}
    (tmp_path / "type_maps" / "t.yml").write_text(yaml.safe_dump(document))
    with pytest.raises(ValueError, match="no meta.primary_key"):
        load_source_tables(tmp_path)


def test_project_without_type_maps_is_rejected(tmp_path):
    (tmp_path / "type_maps").mkdir()
    with pytest.raises(ValueError, match="no type map"):
        load_source_tables(tmp_path)
