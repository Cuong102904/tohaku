#!/usr/bin/env python3
"""Generate the dbt type map of one table from its Debezium Avro value schema.

    gen-type-map.py <payment_attempt.Value.avsc> > pipelines/transform/dbt/type_maps/payment_attempt.yml

Output is a dbt property file declaring the sink's raw table ``bronze_raw.cdc_<table>_raw`` as
a source whose ``meta.type_map`` is a list of ``{name, raw_type, target_type, cast}`` in Avro
field order. (A source, not the model, carries it: dbt allows one property entry per model, and
that entry holds the contract tests.) ``raw_type`` is the Debezium/Connect
logical type (or the Avro primitive); ``target_type`` is the Trino type of the bronze column;
``cast`` is the expression turning the raw value ``x`` into it (null when the raw value is
already right). Rules (spec 4.2):

    io.debezium.time.MicroTimestamp  long   -> timestamp(6)
    io.debezium.time.Timestamp       long   -> timestamp(6)   (milliseconds)
    io.debezium.time.ZonedTimestamp  string -> timestamp(6) with time zone
    io.debezium.time.Date            int    -> date
    io.debezium.time.MicroTime       long   -> time(6)
    Connect Decimal / Avro decimal   bytes  -> decimal(38,<scale>)   (value kept as is)
    everything else keeps its primitive: string, long, int, boolean, ...

Any other temporal logical type, or a non-primitive field, is an error: the map must never
guess. The Avro file is the single source; the committed YAML is checked against it in tests.
"""

import json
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
SOURCE_NAME = "bronze_raw"
DECIMAL_NAME = "org.apache.kafka.connect.data.Decimal"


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


def generate(avsc: Path) -> dict:
    schema = json.loads(avsc.read_text())
    table = schema["namespace"].rsplit(".", 1)[-1]
    return {
        "version": 2,
        "sources": [
            {
                "name": SOURCE_NAME,
                # The namespace of the run: the schema var, else the profile schema.
                "schema": "{{ var('schema', target.schema) }}",
                "tables": [
                    {
                        "name": f"cdc_{table}_raw",
                        "meta": {"type_map": [_column(field) for field in schema["fields"]]},
                    }
                ],
            }
        ],
    }


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    try:
        document = generate(Path(argv[1]))
    except ValueError as error:
        print(f"gen-type-map: {error}", file=sys.stderr)
        return 1
    print(f"# Generated by gen-type-map.py from {Path(argv[1]).name}; do not edit by hand.")
    yaml.safe_dump(document, sys.stdout, sort_keys=False, default_flow_style=False, width=120)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
