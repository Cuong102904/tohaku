#!/usr/bin/env python3
"""Generate the dbt type map of one table from its Debezium Avro value schema.

    gen-type-map.py <payment_attempt.Value.avsc> \\
        --policy pipelines/ingestion/debezium/connectors/column-policy.yaml \\
        --handling pipelines/transform/dbt/type_maps/column_handling.yml \\
        > pipelines/transform/dbt/type_maps/payment_attempt.yml

Output is a dbt property file declaring the sink's table ``raw.<table>`` as
a source whose ``meta.type_map`` is a list of ``{name, raw_type, target_type, cast}`` in Avro
field order. (A source, not the model, carries it: dbt allows one property entry per model, and
that entry holds the contract tests.) ``raw_type`` is the Debezium/Connect
logical type (or the Avro primitive); ``target_type`` is the Trino type of the events column;
``cast`` is the expression turning the raw value ``x`` into it (null when the raw value is
already right). Rules (spec 4.2):

    io.debezium.time.MicroTimestamp  long   -> timestamp(6)
    io.debezium.time.Timestamp       long   -> timestamp(6)   (milliseconds)
    io.debezium.time.ZonedTimestamp  string -> timestamp(6) with time zone
    io.debezium.time.Date            int    -> date
    io.debezium.time.MicroTime       long   -> time(6)
    Connect Decimal / Avro decimal   bytes  -> decimal(38,<scale>)   (value kept as is)
    everything else keeps its primitive: string, long, int, boolean, ...

Column handling (spec 6.2). ``--policy`` is the Debezium column policy (``pg_type`` per column,
tables keyed ``public.<table>``); ``--handling`` is the hand-written ``column_handling.yml``
(``<table>: {primary_key: [...], ignored_columns: [{name, reason}], toast: {<column>: fail}}``);
``primary_key`` is copied to ``meta.primary_key``, the single declaration of the table's key. A column whose
Postgres type can be stored out of line (TEXT, JSON, JSONB, BYTEA, arrays, VARCHAR without a
length) may arrive from Debezium as the placeholder ``__debezium_unavailable_value``; such a
column must declare ``toast: fail`` (the flatten step then fails the run on the placeholder)
or the generator refuses it. ``fail`` is only supported for string columns. Columns listed in
``ignored_columns`` are left out of ``type_map`` and recorded in ``meta.ignored_columns``.
Each type map entry carries ``toast: fail | null``.

Any other temporal logical type, or a non-primitive field, is an error: the map must never
guess. The Avro file is the single source; the committed YAML is checked against it in tests.
"""

import argparse
import json
import re
import sys
from pathlib import Path

import yaml

PRIMITIVES = {
    "string": "varchar",
    "long": "bigint",
    "int": "integer",
    "boolean": "boolean",
    "float": "real",
    "double": "double",
    "bytes": "varbinary",
}

# connect.name -> (expected avro type, target type, cast)
TEMPORAL = {
    "io.debezium.time.MicroTimestamp": ("long", "timestamp(6)", "from_unixtime_nanos(x * 1000)"),
    "io.debezium.time.Timestamp": ("long", "timestamp(6)", "from_unixtime_nanos(x * 1000000)"),
    "io.debezium.time.ZonedTimestamp": (
        "string",
        "timestamp(6) with time zone",
        "from_iso8601_timestamp(x)",
    ),
    "io.debezium.time.Date": ("int", "date", "date_add('day', x, DATE '1970-01-01')"),
    "io.debezium.time.MicroTime": (
        "long",
        "time(6)",
        "at_timezone(from_unixtime_nanos(x * 1000), 'UTC')",
    ),
}
SOURCE_NAME = "raw"
DECIMAL_NAME = "org.apache.kafka.connect.data.Decimal"


TOAST_TYPES = {"TEXT", "JSON", "JSONB", "BYTEA"}
TOAST_MODES = {"fail"}


def is_toast_prone(pg_type: str) -> bool:
    """True when Postgres may store a value of this type out of line (TOAST)."""
    normalized = re.sub(r"\s+", "", pg_type).upper()
    return normalized in TOAST_TYPES or normalized.endswith("[]") or normalized == "VARCHAR"


def _unwrap(avro_type):
    """Drop the ``null`` branch of a nullable union; reject other unions."""
    if isinstance(avro_type, list):
        branches = [branch for branch in avro_type if branch != "null"]
        if len(branches) != 1:
            raise ValueError(f"unsupported union: {avro_type}")
        return branches[0]
    return avro_type


def _column(field: dict) -> dict:
    name = field["name"]
    avro_type = _unwrap(field["type"])
    if isinstance(avro_type, str):
        avro_type = {"type": avro_type}
    kind = avro_type["type"]
    logical = avro_type.get("connect.name")

    if logical in TEMPORAL:
        expected, target, cast = TEMPORAL[logical]
        if kind != expected:
            raise ValueError(f"{name}: {logical} must be {expected}, got {kind}")
        return {"name": name, "raw_type": logical, "target_type": target, "cast": cast}

    if logical and logical.startswith("io.debezium.time."):
        raise ValueError(f"{name}: no rule for temporal type {logical}")

    if logical == DECIMAL_NAME or avro_type.get("logicalType") == "decimal":
        if kind != "bytes":
            raise ValueError(f"{name}: decimal must be bytes, got {kind}")
        scale = avro_type.get("scale")
        if scale is None:
            scale = avro_type.get("connect.parameters", {}).get("scale")
        if scale is None:
            raise ValueError(f"{name}: decimal without scale")
        return {
            "name": name,
            "raw_type": logical or "decimal",
            "target_type": f"decimal(38,{int(scale)})",
            "cast": None,
        }

    if kind not in PRIMITIVES:
        raise ValueError(f"{name}: unsupported Avro type {kind}")
    return {"name": name, "raw_type": kind, "target_type": PRIMITIVES[kind], "cast": None}


def _load_yaml(path: Path) -> dict:
    # The policy file is JSON with comment lines: YAML reads both.
    return yaml.safe_load(path.read_text())


def _apply_handling(columns: list[dict], table: str, policy: dict, handling: dict) -> list[dict]:
    """Drop ignored columns, attach each column's TOAST handling, reject undeclared TOAST risk."""
    policy_columns = {c["name"]: c for c in policy.get("tables", {}).get(f"public.{table}", [])}
    table_handling = handling.get(table) or {}
    ignored = {entry["name"] for entry in table_handling.get("ignored_columns") or []}
    toast = table_handling.get("toast") or {}
    for name, mode in toast.items():
        if mode not in TOAST_MODES:
            raise ValueError(f"{table}.{name}: unsupported toast handling {mode!r}")
    kept = []
    for column in columns:
        name = column["name"]
        if name in ignored:
            continue
        mode = toast.get(name)
        prone = is_toast_prone(policy_columns[name]["pg_type"]) if name in policy_columns else False
        if prone and mode is None:
            raise ValueError(
                f"{table}.{name}: type {policy_columns[name]['pg_type']} can be TOAST-ed "
                "(__debezium_unavailable_value); declare it under toast: in column_handling.yml"
            )
        if mode == "fail" and column["raw_type"] != "string":
            raise ValueError(f"{table}.{name}: toast: fail supports string columns only")
        kept.append({**column, "toast": mode})
    return kept


def _primary_key(table: str, columns: list[dict], handling: dict) -> list[str]:
    """The table's primary key from column_handling.yml; every column must be a mapped column
    (dedup, checks and maintenance key on it, so it can be neither missing nor ignored)."""
    key = (handling.get(table) or {}).get("primary_key") or []
    if not key:
        raise ValueError(f"{table}: declare primary_key in column_handling.yml")
    mapped = {column["name"] for column in columns}
    missing = [name for name in key if name not in mapped]
    if missing:
        raise ValueError(f"{table}: primary_key columns not in the type map: {missing}")
    return list(key)


def generate(avsc: Path, policy: dict, handling: dict) -> dict:
    schema = json.loads(avsc.read_text())
    table = schema["namespace"].rsplit(".", 1)[-1]
    columns = _apply_handling([_column(f) for f in schema["fields"]], table, policy, handling)
    ignored = (handling.get(table) or {}).get("ignored_columns") or []
    primary_key = _primary_key(table, columns, handling)
    return {
        "version": 2,
        "sources": [
            {
                "name": SOURCE_NAME,
                # The run's raw namespace: <schema_prefix>raw (the prefix is empty in production).
                "schema": "{{ var('schema_prefix', '') }}raw",
                "tables": [
                    {
                        "name": table,
                        "meta": {
                            "primary_key": primary_key,
                            "type_map": columns,
                            "ignored_columns": ignored,
                        },
                    }
                ],
            }
        ],
    }


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Generate a dbt type map from an Avro schema.")
    parser.add_argument("avsc", type=Path)
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("--handling", type=Path, required=True)
    args = parser.parse_args(argv[1:])
    try:
        document = generate(args.avsc, _load_yaml(args.policy), _load_yaml(args.handling))
    except ValueError as error:
        print(f"gen-type-map: {error}", file=sys.stderr)
        return 1
    print(f"# Generated by gen-type-map.py from {args.avsc.name}; do not edit by hand.")
    yaml.safe_dump(document, sys.stdout, sort_keys=False, default_flow_style=False, width=120)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
