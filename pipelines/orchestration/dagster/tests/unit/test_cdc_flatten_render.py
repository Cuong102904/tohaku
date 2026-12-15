"""Render the dbt macros with plain Jinja (no Trino): the SQL shape of cdc_flatten / events_load.

dbt's ``run_query`` is replaced by a scripted fake that answers the four queries the macros
issue (SHOW COLUMNS of raw, newest raw snapshot, watermark of the target, snapshot lookup).
"""

import json
import re
from pathlib import Path
from types import SimpleNamespace

import jinja2
import pytest
import yaml

DBT = Path(__file__).resolve().parents[4] / "transform" / "dbt"
MACROS = ["cdc_flatten.sql", "events_load.sql"]
END_ID = 111
END_AT = "2026-11-08 10:00:00.000 UTC"


class Relation:
    database, schema = "iceberg", "raw"

    def __init__(self, identifier: str) -> None:
        self.identifier = identifier

    def __str__(self) -> str:
        return f"{self.database}.{self.schema}.{self.identifier}"


def _type_map(table: str) -> list[dict]:
    document = yaml.safe_load((DBT / "type_maps" / f"{table}.yml").read_text())
    return document["sources"][0]["tables"][0]["meta"]["type_map"]


def _before_type(table: str, missing: tuple[str, ...] = ()) -> str:
    fields = [c["name"] for c in _type_map(table) if c["name"] not in missing]
    return "row(" + ", ".join(f"{name} varchar" for name in fields) + ")"


class _Warehouse:
    """Scripted answers; ``watermark`` None means the target holds no rows yet."""

    def __init__(self, table: str, watermark, known_snapshots, missing_before=(), end=END_ID):
        self.table, self.watermark = table, watermark
        self.known, self.missing_before, self.end = known_snapshots, missing_before, end
        self.queries: list[str] = []

    def run_query(self, sql: str):
        self.queries.append(sql)
        if sql.startswith("SHOW COLUMNS"):
            rows = [
                ("before", _before_type(self.table, self.missing_before), "", ""),
                ("after", "row(x varchar)", "", ""),
            ]
        elif "raw_snapshot_id FROM" in sql:
            rows = [] if self.watermark is None else [(self.watermark,)]
        elif "count(*)" in sql:
            match = re.search(r"snapshot_id = (\d+)", sql)
            rows = [(1 if int(match.group(1)) in self.known else 0,)]
        else:
            rows = [(self.end, END_AT)]
        return SimpleNamespace(rows=rows)


def _raise(message: str):
    raise ValueError(message)


def _render(
    table: str,
    incremental: bool,
    warehouse: _Warehouse | None = None,
    *,
    raw_exists: bool = True,
) -> str:
    warehouse = warehouse or _Warehouse(table, watermark=100, known_snapshots={100, END_ID})
    raw_rel = Relation(table)
    environment = jinja2.Environment(extensions=["jinja2.ext.do"])
    source = "".join((DBT / "macros" / name).read_text() for name in MACROS)
    template = environment.from_string(
        source + "{{ events_load(raw, type_map) }}",
        globals={
            "raw": raw_rel,
            "type_map": _type_map(table),
            "this": f"iceberg.events.{table}",
            "execute": True,
            "run_query": warehouse.run_query,
            "is_incremental": lambda: incremental,
            "fromjson": json.loads,
            "modules": SimpleNamespace(re=re),
            "exceptions": SimpleNamespace(raise_compiler_error=_raise),
            "adapter": SimpleNamespace(
                get_relation=lambda database, schema, identifier: raw_rel if raw_exists else None
            ),
        },
    )
    return template.render()


@pytest.fixture(scope="module")
def incremental_sql() -> str:
    return _render("payment_attempt", incremental=True)


def test_no_dedup_and_no_not_exists(incremental_sql):
    for forbidden in ("row_number", "NOT EXISTS", "dedup", "received_at", "loaded_at "):
        assert forbidden not in incremental_sql, forbidden
    assert "events_loaded_at" in incremental_sql


def test_first_run_reads_whole_raw_with_end_snapshot():
    sql = _render("payment_intent", incremental=False)
    assert "FROM iceberg.raw.payment_intent" in sql
    assert "table_changes" not in sql
    assert f"CAST({END_ID} AS bigint) AS raw_snapshot_id" in sql
    assert f"CAST('{END_AT}' AS timestamp(6) with time zone) AS raw_committed_at" in sql


def test_incremental_reads_table_changes_between_snapshots(incremental_sql):
    assert "iceberg.system.table_changes(" in incremental_sql
    assert "schema_name => 'raw'" in incremental_sql
    assert "table_name => 'payment_attempt'" in incremental_sql
    assert "start_snapshot_id => 100" in incremental_sql
    assert f"end_snapshot_id => {END_ID}" in incremental_sql
    assert "_change_version_id AS raw_snapshot_id" in incremental_sql
    assert (
        "CAST(_change_timestamp AS timestamp(6) with time zone) AS raw_committed_at"
        in incremental_sql
    )


def test_no_new_snapshot_selects_zero_rows():
    warehouse = _Warehouse("payment_attempt", watermark=END_ID, known_snapshots={END_ID})
    sql = _render("payment_attempt", incremental=True, warehouse=warehouse)
    assert "WHERE false" in sql
    assert "table_changes" not in sql


def test_unknown_start_snapshot_fails_with_full_refresh_hint():
    warehouse = _Warehouse("payment_attempt", watermark=7, known_snapshots={END_ID})
    with pytest.raises(ValueError, match=r"run: dbt run --full-refresh"):
        _render("payment_attempt", incremental=True, warehouse=warehouse)


def test_empty_target_reads_whole_raw_even_when_incremental():
    warehouse = _Warehouse("payment_attempt", watermark=None, known_snapshots={END_ID})
    sql = _render("payment_attempt", incremental=True, warehouse=warehouse)
    assert "table_changes" not in sql
    assert f"CAST({END_ID} AS bigint) AS raw_snapshot_id" in sql


def test_before_column_missing_from_struct_is_null():
    warehouse = _Warehouse("payment_attempt", 100, {100, END_ID}, missing_before=("modified_at",))
    sql = _render("payment_attempt", incremental=True, warehouse=warehouse)
    assert 'before."modified_at"' not in sql
    assert "CASE WHEN op = 'd' THEN NULL ELSE after.\"modified_at\" END" in sql


def test_delete_rows_read_before_present_columns(incremental_sql):
    assert 'CASE WHEN op = \'d\' THEN before."attempt_id" ELSE after."attempt_id" END' in (
        incremental_sql
    )
    assert "(op = 'd') AS is_deleted" in incremental_sql


def test_every_type_map_column_and_metadata_is_selected(incremental_sql):
    for column in _type_map("payment_attempt"):
        assert f'AS "{column["name"]}"' in incremental_sql
    for name in (
        "source_lsn",
        "source_ts",
        "source_txid",
        "source_snapshot",
        "kafka_offset",
        "raw_snapshot_id",
        "raw_committed_at",
        "events_loaded_at",
    ):
        assert f"AS {name}" in incremental_sql, name
    assert "  kafka_ts,\n" in incremental_sql
    assert "AS timestamp(6)) AS source_ts" in incremental_sql


def _column_expr(column: dict, before_fields: list[str], table: str | None = None) -> str:
    environment = jinja2.Environment(extensions=["jinja2.ext.do"])
    source = (DBT / "macros" / "cdc_flatten.sql").read_text()
    template = environment.from_string(
        source + "{{ cdc_column_expr(column, before_fields, table) | trim }}",
        globals={
            "column": column,
            "before_fields": before_fields,
            "table": table,
            "modules": SimpleNamespace(re=re),
        },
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
    assert _column_expr(column, ["t"]) == (
        f"CAST(at_timezone(from_unixtime_nanos(({raw}) * 1000), 'UTC') AS time(6))"
    )


def test_type_casts_are_applied(incremental_sql):
    assert "from_unixtime_nanos" in incremental_sql
    assert re.search(
        r"from_unixtime_nanos\(\(CASE WHEN op = 'd' THEN before\.\"created_at\"", incremental_sql
    )
    assert "* 1000)" in incremental_sql


def test_timestamp_and_plain_columns():
    stamp = {
        "name": "c",
        "raw_type": "io.debezium.time.MicroTimestamp",
        "target_type": "timestamp(6)",
        "cast": "from_unixtime_nanos(x * 1000)",
    }
    assert _column_expr(stamp, ["c"]).startswith("CAST(at_timezone(from_unixtime_nanos((CASE")
    assert _column_expr(stamp, ["c"]).endswith("'UTC') AS timestamp(6))")
    plain = {"name": "a", "raw_type": "long", "target_type": "bigint", "cast": None}
    assert _column_expr(plain, ["a"]) == _RAW.format(n="a")


def test_before_fields_parse_nested_and_quoted_types():
    environment = jinja2.Environment(extensions=["jinja2.ext.do"])
    source = (DBT / "macros" / "cdc_flatten.sql").read_text()
    template = environment.from_string(
        source + "{{ cdc_before_fields(raw) }}",
        globals={
            "raw": Relation("payment_intent"),
            "execute": True,
            "run_query": lambda sql: SimpleNamespace(
                rows=[
                    (
                        "before",
                        'row(a varchar, "b c" decimal(38,2), d timestamp(6) with time zone)',
                        "",
                        "",
                    )
                ]
            ),
        },
    )
    assert json.loads(template.render()) == ["a", "b c", "d"]


def test_snapshot_id_stamp_is_always_bigint_even_before_the_first_commit():
    """An integer-typed first stamp would make events.raw_snapshot_id integer and every later
    insert of a 64-bit snapshot id fail with a type mismatch."""
    empty = _Warehouse("payment_attempt", watermark=None, known_snapshots=set())
    empty.run_query_rows_override = []
    original = empty.run_query

    def no_snapshots(sql: str):
        if sql.startswith("SELECT snapshot_id, committed_at"):
            return SimpleNamespace(rows=[])
        return original(sql)

    empty.run_query = no_snapshots
    sql = _render("payment_attempt", incremental=False, warehouse=empty)
    assert "WHERE false" in sql
    assert "CAST(0 AS bigint) AS raw_snapshot_id" in sql


def test_table_changes_path_reads_only_inserted_rows(incremental_sql):
    """A snapshot that drops whole data files reports them as _change_type = 'delete'; they
    must not be loaded again as new events."""
    assert "WHERE _change_type = 'insert'" in incremental_sql
    assert "_change_type" not in _render("payment_intent", incremental=False)


def test_toast_fail_wraps_raw_value():
    guarded = {"name": "g", "raw_type": "string", "target_type": "varchar", "cast": None}
    guarded["toast"] = "fail"
    raw = _RAW.format(n="g")
    assert _column_expr(guarded, ["g"], "payment_x") == (
        f"IF(({raw}) = '__debezium_unavailable_value', "
        "CAST(fail('payment_x.g: unavailable TOAST value') AS varchar), "
        f"({raw}))"
    )
    plain = {"name": "a", "raw_type": "long", "target_type": "bigint", "cast": None, "toast": None}
    assert "fail(" not in _column_expr(plain, ["a"], "payment_x")
    assert "__debezium_unavailable_value" not in _column_expr(plain, ["a"], "payment_x")


def test_toast_guard_applies_before_the_cast():
    column = {
        "name": "g",
        "raw_type": "io.debezium.time.ZonedTimestamp",
        "target_type": "timestamp(6) with time zone",
        "cast": "from_iso8601_timestamp(x)",
        "toast": "fail",
    }
    expr = _column_expr(column, ["g"], "t")
    assert expr.startswith("CAST(from_iso8601_timestamp((IF(")


def test_flatten_guards_only_declared_toast_columns():
    sql = _render("payment_attempt", incremental=False)
    assert "fail('payment_attempt.payment_method: unavailable TOAST value')" in sql
    assert "fail('payment_attempt.preprocessing_step_id: unavailable TOAST value')" in sql
    # The converter passes the TOAST placeholder through unchanged (decisions/014).
    assert "fail('payment_attempt.payment_method_data: unavailable TOAST value')" in sql
    assert sql.count("__debezium_unavailable_value") == 3


def test_missing_raw_table_renders_empty_events_contract():
    warehouse = _Warehouse("fraud_check", watermark=None, known_snapshots=set())
    sql = _render("fraud_check", incremental=False, warehouse=warehouse, raw_exists=False)
    assert warehouse.queries == []
    assert sql.strip().endswith("WHERE false")
    for column in _type_map("fraud_check"):
        assert f'CAST(NULL AS {column["target_type"]}) AS "{column["name"]}"' in sql
    assert "CAST(NULL AS bigint) AS raw_snapshot_id" in sql
    assert "CAST(NULL AS timestamp(6)) AS source_ts" in sql
