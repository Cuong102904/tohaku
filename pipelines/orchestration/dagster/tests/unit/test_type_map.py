"""gen-type-map.py: Avro Value schema -> type map consumed by the dbt macro cdc_flatten."""

import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

DAGSTER = Path(__file__).resolve().parents[2]
SCRIPT = DAGSTER / "scripts" / "gen-type-map.py"
AVRO = DAGSTER / "tests" / "fixtures" / "avro"
TYPE_MAPS = DAGSTER.parents[1] / "transform" / "dbt" / "type_maps"
TABLES = ("payment_intent", "payment_attempt")


def _generate(avsc: Path) -> dict:
    result = subprocess.run(
        [sys.executable, "-I", str(SCRIPT), str(avsc)], capture_output=True, text=True, check=True
    )
    return yaml.safe_load(result.stdout)


def _columns(document: dict) -> list[dict]:
    (source,) = document["sources"]
    (table,) = source["tables"]
    return table["meta"]["type_map"]


def test_every_avsc_column_present_and_nothing_else():
    avsc = AVRO / "payment_attempt.Value.avsc"
    expected = [field["name"] for field in json.loads(avsc.read_text())["fields"]]
    columns = _columns(_generate(avsc))
    assert [column["name"] for column in columns] == expected


def test_created_at_is_timestamp():
    columns = {c["name"]: c for c in _columns(_generate(AVRO / "payment_attempt.Value.avsc"))}
    created_at = columns["created_at"]
    assert created_at["raw_type"] == "io.debezium.time.MicroTimestamp"
    assert created_at["target_type"] == "timestamp(6)"
    assert created_at["cast"] == "from_unixtime_nanos(x * 1000)"
    assert columns["amount"]["target_type"] == "bigint"
    assert columns["amount"]["cast"] is None
    assert columns["status"]["target_type"] == "varchar"
    assert columns["multiple_capture_count"]["target_type"] == "integer"


def test_raw_table_name_follows_the_record_namespace():
    (source,) = _generate(AVRO / "payment_intent.Value.avsc")["sources"]
    assert source["name"] == "raw"
    assert source["schema"] == "{{ var('schema_prefix', '') }}raw"
    assert source["tables"][0]["name"] == "payment_intent"


def _write(tmp_path: Path, field_type) -> Path:
    avsc = tmp_path / "t.Value.avsc"
    avsc.write_text(
        json.dumps(
            {
                "type": "record",
                "name": "Value",
                "namespace": "p.public.t",
                "fields": [{"name": "c", "type": field_type}],
            }
        )
    )
    return avsc


@pytest.mark.parametrize(
    ("field_type", "target", "cast"),
    [
        (
            {
                "type": "bytes",
                "connect.name": "org.apache.kafka.connect.data.Decimal",
                "connect.parameters": {"scale": "4", "connect.decimal.precision": "20"},
            },
            "decimal(38,4)",
            None,
        ),
        (
            {"type": "bytes", "logicalType": "decimal", "precision": 12, "scale": 2},
            "decimal(38,2)",
            None,
        ),
        (
            {"type": "string", "connect.name": "io.debezium.time.ZonedTimestamp"},
            "timestamp(6) with time zone",
            "from_iso8601_timestamp(x)",
        ),
        (
            {"type": "int", "connect.name": "io.debezium.time.Date"},
            "date",
            "date_add('day', x, DATE '1970-01-01')",
        ),
        (
            {"type": "long", "connect.name": "io.debezium.time.MicroTime"},
            "time(6)",
            "at_timezone(from_unixtime_nanos(x * 1000), 'UTC')",
        ),
        (["null", "long"], "bigint", None),
        ("boolean", "boolean", None),
    ],
)
def test_rules(tmp_path, field_type, target, cast):
    (column,) = _columns(_generate(_write(tmp_path, field_type)))
    assert column["target_type"] == target
    assert column["cast"] == cast


def test_unknown_type_fails(tmp_path):
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            str(SCRIPT),
            str(_write(tmp_path, {"type": "array", "items": "int"})),
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0


@pytest.mark.parametrize("table", TABLES)
def test_committed_type_map_matches_avro(table):
    """The YAML in the dbt project is the generator's output, not hand-edited."""
    generated = _generate(AVRO / f"{table}.Value.avsc")
    committed = yaml.safe_load((TYPE_MAPS / f"{table}.yml").read_text())
    assert committed == generated
