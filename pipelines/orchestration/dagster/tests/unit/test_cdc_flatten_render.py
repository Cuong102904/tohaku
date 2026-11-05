"""Render the dbt macros with plain Jinja (no Trino): the SQL shape of cdc_flatten / insert_only."""

import re
from pathlib import Path
from types import SimpleNamespace

import jinja2
import pytest
import yaml

DBT = Path(__file__).resolve().parents[4] / "transform" / "dbt"
MACROS = ["insert_only.sql", "cdc_flatten.sql"]


def _type_map(table: str) -> list[dict]:
    document = yaml.safe_load((DBT / "type_maps" / f"{table}.yml").read_text())
    return document["sources"][0]["tables"][0]["meta"]["type_map"]


def _render(table: str, pks: list[str], incremental: bool, variables: dict | None = None) -> str:
    variables = variables or {}
    environment = jinja2.Environment(extensions=["jinja2.ext.do"])
    source = "".join((DBT / "macros" / name).read_text() for name in MACROS)
    template = environment.from_string(
        source + "{{ cdc_flatten(raw, type_map, pks) }}",
        globals={
            "raw": f"iceberg.bronze.cdc_{table}_raw",
            "type_map": _type_map(table),
            "pks": pks,
            "this": f"iceberg.bronze.cdc_{table}",
            "is_incremental": lambda: incremental,
            "var": lambda name, default=None: variables.get(name, default),
            "modules": SimpleNamespace(re=re),
        },
    )
    return template.render()


@pytest.fixture(scope="module")
def incremental_sql() -> str:
    return _render("payment_attempt", ["attempt_id", "merchant_id"], incremental=True)


def test_type_casts_are_applied(incremental_sql):
    assert "from_unixtime_nanos" in incremental_sql
    assert re.search(
        r"from_unixtime_nanos\(\(CASE WHEN op = 'd' THEN before\.\"created_at\"", incremental_sql
    )
    assert "* 1000)" in incremental_sql


def test_delete_rows_read_before(incremental_sql):
    assert "CASE WHEN op = 'd' THEN before." in incremental_sql
    assert "ELSE after." in incremental_sql
    assert "(op = 'd') AS is_deleted" in incremental_sql


def test_every_type_map_column_is_selected(incremental_sql):
    for column in _type_map("payment_attempt"):
        assert f's."{column["name"]}"' in incremental_sql


def test_not_exists_uses_both_pk_columns_and_lsn(incremental_sql):
    assert "NOT EXISTS" in incremental_sql
    for column in ("attempt_id", "merchant_id", "source_lsn"):
        assert f"t.{column} = s.{column}" in incremental_sql
    # Replay-stable prune: bounded by the batch's business days, never by received_at.
    assert "t.source_ts_ms >= (SELECT min(source_ts_ms) FROM ranked)" in incremental_sql
    assert "t.source_ts_ms < (SELECT max(source_ts_ms) FROM ranked) + INTERVAL '1' DAY" in (
        incremental_sql
    )
    assert "t.received_at" not in incremental_sql


def test_default_window_is_max_received_at_minus_overlap(incremental_sql):
    assert "max(received_at)" in incremental_sql
    assert "INTERVAL '1' HOUR" in incremental_sql
    assert "FROM iceberg.bronze.cdc_payment_attempt)" in incremental_sql


def test_dedup_partition_includes_both_pk_columns(incremental_sql):
    assert "PARTITION BY attempt_id, merchant_id, source_lsn" in incremental_sql


def _column_expr(column: dict) -> str:
    environment = jinja2.Environment(extensions=["jinja2.ext.do"])
    source = "".join((DBT / "macros" / name).read_text() for name in MACROS)
    template = environment.from_string(
        source + "{{ cdc_column_expr(column) | trim }}",
        globals={"column": column, "modules": SimpleNamespace(re=re)},
    )
    return template.render().strip()


_RAW = 'CASE WHEN op = \'d\' THEN before."{n}" ELSE after."{n}" END'


def test_time_column_is_cast_to_time6():
    column = {
        "name": "t",
        "raw_type": "io.debezium.time.MicroTime",
        "target_type": "time(6)",
        "cast": "at_timezone(from_unixtime_nanos(x * 1000), 'UTC')",
    }
    raw = _RAW.format(n="t")
    assert _column_expr(column) == (
        f"CAST(at_timezone(from_unixtime_nanos(({raw}) * 1000), 'UTC') AS time(6))"
    )


def test_timestamp_and_plain_columns():
    stamp = {
        "name": "c",
        "raw_type": "io.debezium.time.MicroTimestamp",
        "target_type": "timestamp(6)",
        "cast": "from_unixtime_nanos(x * 1000)",
    }
    assert _column_expr(stamp).startswith("CAST(at_timezone(from_unixtime_nanos((CASE")
    assert _column_expr(stamp).endswith("'UTC') AS timestamp(6))")
    plain = {"name": "a", "raw_type": "long", "target_type": "bigint", "cast": None}
    assert _column_expr(plain) == _RAW.format(n="a")


def test_full_refresh_has_no_filter_and_no_not_exists():
    sql = _render("payment_intent", ["payment_id", "merchant_id"], incremental=False)
    assert "NOT EXISTS" not in sql
    assert "WHERE received_at" not in sql
    assert "cdc_payment_intent_raw" in sql


def test_explicit_window_overrides_default():
    sql = _render(
        "payment_attempt",
        ["attempt_id", "merchant_id"],
        incremental=True,
        variables={
            "received_window_start": "2026-11-06T00:00:00Z",
            "received_window_end": "2026-11-07T00:00:00Z",
        },
    )
    assert "received_at >= CAST('2026-11-06T00:00:00Z'" in sql
    assert "received_at < CAST('2026-11-07T00:00:00Z'" in sql
    assert "max(received_at)" not in sql


def test_bronze_models_refuse_full_refresh_by_default():
    """cdc_ is the permanent history and _raw keeps 3 days: --full-refresh would drop history.
    Only the allow_full_refresh var (IC-08) unlocks it."""
    project = yaml.safe_load((DBT / "dbt_project.yml").read_text())
    bronze = project["models"]["tohaku_bronze"]["bronze"]
    guard = bronze["+full_refresh"]
    assert "var('allow_full_refresh', false)" in guard and "as_bool" in guard
    assert "allow_full_refresh" not in project["vars"]  # unset: the default false applies
    assert bronze["+on_schema_change"] == "append_new_columns"
