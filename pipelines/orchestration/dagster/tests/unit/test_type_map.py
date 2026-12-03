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
POLICY = DAGSTER.parents[1] / "ingestion" / "debezium" / "connectors" / "column-policy.yaml"
HANDLING = TYPE_MAPS / "column_handling.yml"
TABLES = (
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


def _run(avsc: Path, policy: Path = POLICY, handling: Path = HANDLING):
    return subprocess.run(
        [
            sys.executable,
            "-I",
            str(SCRIPT),
            str(avsc),
            "--policy",
            str(policy),
            "--handling",
            str(handling),
        ],
        capture_output=True,
        text=True,
    )


def _generate(avsc: Path, policy: Path = POLICY, handling: Path = HANDLING) -> dict:
    result = _run(avsc, policy, handling)
    assert result.returncode == 0, result.stderr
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


def _aux(tmp_path: Path, pg_type: str, handling_table: dict, extra_columns=()) -> tuple[Path, Path]:
    """A policy file with column ``c`` (plus ``extra_columns``) of table ``t``, and a handling file."""
    columns = [{"name": "c", "pg_type": pg_type, "include": True}, *extra_columns]
    policy = tmp_path / "policy.yaml"
    policy.write_text(yaml.safe_dump({"tables": {"public.t": columns}}))
    handling = tmp_path / "handling.yml"
    handling.write_text(yaml.safe_dump({"t": {"primary_key": ["c"], **handling_table}}))
    return policy, handling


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
    avsc = _write(tmp_path, field_type)
    (column,) = _columns(_generate(avsc, *_aux(tmp_path, "BIGINT", {})))
    assert column["target_type"] == target
    assert column["cast"] == cast


def test_unknown_type_fails(tmp_path):
    result = _run(_write(tmp_path, {"type": "array", "items": "int"}), *_aux(tmp_path, "TEXT", {}))
    assert result.returncode != 0


@pytest.mark.parametrize("pg_type", ["TEXT", "JSON", "JSONB", "BYTEA", "JSONB[]", "VARCHAR"])
def test_toast_prone_without_handling_rejected(tmp_path, pg_type):
    result = _run(_write(tmp_path, "string"), *_aux(tmp_path, pg_type, {}))
    assert result.returncode == 1
    assert "c" in result.stderr
    assert "TOAST" in result.stderr


def test_bounded_varchar_is_not_toast_prone(tmp_path):
    (column,) = _columns(_generate(_write(tmp_path, "string"), *_aux(tmp_path, "VARCHAR(64)", {})))
    assert column["toast"] is None


def test_toast_handling_marks_column(tmp_path):
    avsc = _write(tmp_path, "string")
    (column,) = _columns(_generate(avsc, *_aux(tmp_path, "TEXT", {"toast": {"c": "fail"}})))
    assert column["toast"] == "fail"


def test_unsupported_toast_handling_rejected(tmp_path):
    result = _run(_write(tmp_path, "string"), *_aux(tmp_path, "TEXT", {"toast": {"c": "carry"}}))
    assert result.returncode == 1


def test_ignored_column_left_out_and_listed(tmp_path):
    avsc = tmp_path / "t.Value.avsc"
    avsc.write_text(
        json.dumps(
            {
                "type": "record",
                "name": "Value",
                "namespace": "p.public.t",
                "fields": [
                    {"name": "c", "type": "long"},
                    {"name": "extra", "type": ["null", "string"]},
                ],
            }
        )
    )
    handling = {"ignored_columns": [{"name": "extra", "reason": "not needed"}]}
    policy, handling_file = _aux(tmp_path, "BIGINT", handling)
    document = _generate(avsc, policy, handling_file)
    assert [column["name"] for column in _columns(document)] == ["c"]
    (table,) = document["sources"][0]["tables"]
    assert table["meta"]["ignored_columns"] == [{"name": "extra", "reason": "not needed"}]


@pytest.mark.parametrize("table", TABLES)
def test_committed_handling_covers_every_toast_prone_column(table):
    handling = yaml.safe_load(HANDLING.read_text())[table]
    assert set(handling["toast"].values()) <= {"fail"}
    for name in handling["toast"]:
        assert name in {c["name"] for c in _columns(_generate(AVRO / f"{table}.Value.avsc"))}


def test_refund_error_code_has_toast_fail():
    cols = {c["name"]: c for c in _columns(_generate(AVRO / "refund.Value.avsc"))}
    assert cols["refund_error_code"]["toast"] == "fail"


@pytest.mark.parametrize("table", TABLES)
def test_committed_type_map_matches_avro(table):
    """The YAML in the dbt project is the generator's output, not hand-edited."""
    generated = _generate(AVRO / f"{table}.Value.avsc")
    committed = yaml.safe_load((TYPE_MAPS / f"{table}.yml").read_text())
    assert committed == generated


def test_primary_key_is_copied_from_column_handling():
    document = _generate(AVRO / "payment_attempt.Value.avsc")
    assert document["sources"][0]["tables"][0]["meta"]["primary_key"] == [
        "attempt_id",
        "merchant_id",
    ]


@pytest.mark.parametrize(
    ("entry", "message"),
    [
        ({}, "declare primary_key"),
        ({"primary_key": ["attempt_id", "nope"]}, "not in the type map"),
    ],
)
def test_bad_primary_key_is_refused(tmp_path, entry, message):
    handling = yaml.safe_load(HANDLING.read_text())
    table = handling["payment_attempt"]
    table.pop("primary_key")
    table.update(entry)
    path = tmp_path / "column_handling.yml"
    path.write_text(yaml.safe_dump(handling))
    result = _run(AVRO / "payment_attempt.Value.avsc", handling=path)
    assert result.returncode == 1
    assert message in result.stderr
