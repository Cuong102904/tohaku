"""Contract between the source schema, the dbt type maps and ``events`` (spec 6.1).

The type maps (``type_maps/<table>.yml``) say which columns ``events`` carries and the type each
has in ``raw``. This module compares them with what is really there: the sink's ``raw.<table>``
``after`` struct, the newest Avro schema on the registry and the ``events`` columns. An ERROR
(column removed at source, retyped, ``events`` type drifted) stops ``lake_dbt`` before dbt runs;
a new column that is neither mapped nor in ``ignored_columns`` is only a WARN. The ``before``
struct is never compared: the sink adds a field to it only once an event with a non-null
``before`` carries it, so it legitimately lags ``after``.
"""

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import httpx
import yaml

from . import registry, trino
from .maintenance import SOURCE_TABLES, qualified
from .resources import LakeResource

PRIMITIVE_RAW = {
    "string": "varchar",
    "long": "bigint",
    "int": "integer",
    "boolean": "boolean",
    "float": "real",
    "double": "double",
    "bytes": "varbinary",
}
# Debezium logical type -> Trino type of the sink column (the raw value before the cast).
TEMPORAL_RAW = {
    "io.debezium.time.MicroTimestamp": "bigint",
    "io.debezium.time.Timestamp": "bigint",
    "io.debezium.time.ZonedTimestamp": "varchar",
    "io.debezium.time.Date": "integer",
    "io.debezium.time.MicroTime": "bigint",
}

# Same resolution as assets_dbt.DBT_PROJECT_DIR (not imported: that module parses dbt on import).
DEFAULT_DBT_PROJECT_DIR = Path(
    os.environ.get("TOHAKU_DBT_PROJECT_DIR")
    or Path(__file__).resolve().parents[4] / "transform" / "dbt"
)

RUNBOOK = "pipelines/transform/dbt/README.md, section 'Check hợp đồng schema đỏ'"


@dataclass(frozen=True)
class Finding:
    severity: Literal["ERROR", "WARN"]
    column: str
    message: str


class SchemaContractError(Exception):
    """Raised before dbt runs when the source no longer matches the type maps."""


def parse_row_type(type_sql: str) -> dict[str, str]:
    """Field name -> type of a Trino ``row(...)`` type, split at depth-1 commas; quoted names
    lose their quotes."""
    body = type_sql[type_sql.index("(") + 1 : type_sql.rindex(")")]
    fields: dict[str, str] = {}
    depth, part, quoted = 0, "", False
    for char in body + ",":
        if char == '"':
            quoted = not quoted
        if char == "," and depth == 0 and not quoted:
            text = part.strip()
            if text.startswith('"'):
                end = text.index('"', 1)
                name, rest = text[1:end], text[end + 1 :]
            else:
                name, _, rest = text.partition(" ")
            fields[name] = rest.strip()
            part = ""
            continue
        if not quoted:
            depth += char == "("
            depth -= char == ")"
        part += char
    return fields


def expected_raw_type(entry: dict) -> str:
    """Trino type the sink gives ``raw.<table>.after.<column>`` for a type map entry."""
    raw_type = entry["raw_type"]
    if raw_type in PRIMITIVE_RAW:
        return PRIMITIVE_RAW[raw_type]
    if raw_type in TEMPORAL_RAW:
        return TEMPORAL_RAW[raw_type]
    return entry["target_type"]  # decimal: kept as is


def load_contract(dbt_project_dir: Path, table: str) -> tuple[list[dict], list[str]]:
    """(type map, names of deliberately ignored columns) of a table."""
    document = yaml.safe_load((dbt_project_dir / "type_maps" / f"{table}.yml").read_text())
    meta = document["sources"][0]["tables"][0]["meta"]
    return meta["type_map"], [entry["name"] for entry in meta.get("ignored_columns") or []]


def compare(
    type_map: list[dict],
    ignored: list[str],
    raw_after: dict[str, str],
    latest_fields: set[str] | None,
    events_columns: dict[str, str] | None,
) -> list[Finding]:
    """``latest_fields`` is None when the registry could not be read: the removed-column rule is
    then skipped (the other rules read only the lake)."""
    findings = []
    mapped = {entry["name"] for entry in type_map}
    for entry in type_map:
        name = entry["name"]
        if latest_fields is not None and name not in latest_fields:
            findings.append(Finding("ERROR", name, "removed at source (latest registry schema)"))
        expected = expected_raw_type(entry)
        if name in raw_after and raw_after[name] != expected:
            findings.append(
                Finding(
                    "ERROR", name, f"retyped in raw: {raw_after[name]}, type map has {expected}"
                )
            )
        if (
            events_columns
            and name in events_columns
            and events_columns[name] != entry["target_type"]
        ):
            findings.append(
                Finding(
                    "ERROR",
                    name,
                    f"events column is {events_columns[name]}, type map target is "
                    f"{entry['target_type']}",
                )
            )
    for name in raw_after:
        if name not in mapped and name not in ignored:
            findings.append(
                Finding("WARN", name, "new column in raw, not in the type map or ignored_columns")
            )
    return findings


def _table_exists(lake: LakeResource, layer: str, table: str) -> bool:
    rows = trino.query(
        "SELECT table_name FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{lake.namespace(layer)}' AND table_name = '{table}'",
        lake.trino_url,
    )
    return bool(rows)


def _show_columns(lake: LakeResource, layer: str, table: str) -> dict[str, str]:
    rows = trino.query(
        f"SHOW COLUMNS FROM {qualified(layer, table, lake.schema_prefix)}", lake.trino_url
    )
    return {row[0]: row[1] for row in rows}


def contract_findings(lake: LakeResource, dbt_project_dir: Path) -> dict[str, list[Finding]]:
    """Findings per source table; a table without a ``raw`` table yet has none."""
    result: dict[str, list[Finding]] = {}
    for table in SOURCE_TABLES:
        if not _table_exists(lake, "raw", table):
            result[table] = []
            continue
        type_map, ignored = load_contract(dbt_project_dir, table)
        raw_after = parse_row_type(_show_columns(lake, "raw", table)["after"])
        latest_fields, registry_finding = _latest_fields(f"{lake.topic(table)}.Value")
        events = (
            _show_columns(lake, "events", table) if _table_exists(lake, "events", table) else None
        )
        findings = compare(type_map, ignored, raw_after, latest_fields, events)
        result[table] = [registry_finding, *findings] if registry_finding else findings
    return result


def _latest_fields(subject: str) -> tuple[set[str] | None, Finding | None]:
    """Field names of the newest registry schema, or (None, WARN) when the registry cannot answer.

    The load reads ``raw`` only, never the registry: an outage (or a subject not registered yet)
    must not stop it. Only the removed-column rule needs the registry, and a column removed at
    source also shows up later as a raw/events mismatch, which the lake-side rules catch."""
    try:
        schema = registry.fetch_schema(subject)
    except (httpx.HTTPError, KeyError, ValueError) as error:
        return None, Finding(
            "WARN",
            "*",
            f"registry unreachable for {subject} ({type(error).__name__}: {error}); "
            "removed-column rule skipped",
        )
    return {field["name"] for field in schema["fields"]}, None


def assert_contract(lake: LakeResource, dbt_project_dir: Path) -> None:
    """Raise ``SchemaContractError`` when any table has an ERROR finding."""
    lines = [
        f"{table}.{finding.column}: {finding.message}"
        for table, findings in contract_findings(lake, dbt_project_dir).items()
        for finding in findings
        if finding.severity == "ERROR"
    ]
    if lines:
        raise SchemaContractError(
            "source schema no longer matches the type maps; dbt did not run:\n  "
            + "\n  ".join(lines)
            + f"\nRunbook: {RUNBOOK}"
        )
