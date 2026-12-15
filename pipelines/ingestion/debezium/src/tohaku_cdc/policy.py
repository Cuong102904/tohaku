"""Explicit reviewed column policy and read-only schema comparison."""

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from .settings import CdcError, CheckResult


@dataclass(frozen=True)
class ColumnRule:
    name: str
    pg_type: str
    nullable: bool
    include: bool
    reason: str
    converter: str | None = None


@dataclass(frozen=True)
class ConverterSpec:
    java_class: str
    selector: str  # regex over fully qualified column names, as Debezium expects it


# Reviewed Debezium converters that reduce a jsonb column to a non-sensitive scalar
# (pipelines/ingestion/debezium/converters, docs/decisions/014). A jsonb column may only be
# included when it names one of these.
CONVERTERS = {
    "card_issuing_country": ConverterSpec(
        "io.tohaku.cdc.converters.CardIssuingCountryConverter",
        r"public\.payment_attempt\.payment_method_data",
    ),
}
_PAYLOAD_TYPES = {"bytea", "json", "jsonb", "json[]", "jsonb[]", "text[]"}


@dataclass(frozen=True)
class ColumnPolicy:
    tables: dict[str, tuple[ColumnRule, ...]]
    keys: dict[str, tuple[str, ...]]
    message_keys: dict[str, tuple[str, ...]] = field(default_factory=dict)


def normalize_pg_type(value: str) -> str:
    value = re.sub(r"\s+", " ", value.strip())
    value = re.sub(r"^ENUM\s+", "", value, flags=re.I).strip("`")
    aliases = {
        "int8": "bigint",
        "int4": "integer",
        "int2": "smallint",
        "bool": "boolean",
        "float8": "double precision",
        "timestamp": "timestamp without time zone",
        "timestamptz": "timestamp with time zone",
    }
    # Quoted enum names are case sensitive; unquoted names follow PostgreSQL folding.
    if value.startswith('"'):
        return value
    value = value.lower()
    value = re.sub(r"^character varying", "varchar", value)
    value = re.sub(r"\s*([(),\[\]])\s*", r"\1", value)
    if value.endswith("[]"):
        return normalize_pg_type(value[:-2]) + "[]"
    return aliases.get(value, value)


def load_policy(path: Path) -> ColumnPolicy:
    try:
        data = yaml.safe_load(path.read_text())
        tables = {t: tuple(ColumnRule(**c) for c in cols) for t, cols in data["tables"].items()}
        keys = {t: tuple(cols) for t, cols in data["keys"].items()}
        raw_message_keys = data.get("message_keys") or {}
        if not isinstance(raw_message_keys, dict):
            raise ValueError()
        message_keys = {t: tuple(cols) for t, cols in raw_message_keys.items()}
        if set(tables) != set(keys) or not (set(message_keys) <= set(tables)):
            raise ValueError()
        for table, columns in tables.items():
            names = {c.name for c in columns}
            msg_cols = message_keys.get(table, ())
            if table in message_keys and not msg_cols:
                raise ValueError()
            if not columns or len(names) != len(columns) or (not keys[table] and not msg_cols):
                raise ValueError()
            if not (set(keys[table]) <= names) or not (set(msg_cols) <= names):
                raise ValueError()
            for c in columns:
                if (
                    not isinstance(c.nullable, bool)
                    or not isinstance(c.include, bool)
                    or not c.reason
                    or not c.pg_type
                    or not c.name
                ):
                    raise ValueError()
                if (c.name in keys[table] or c.name in msg_cols) and not c.include:
                    raise ValueError()
                pg_type = normalize_pg_type(c.pg_type)
                if c.converter is not None and (
                    c.converter not in CONVERTERS or pg_type != "jsonb" or not c.include
                ):
                    raise ValueError()
                if pg_type in _PAYLOAD_TYPES and c.include and c.converter is None:
                    raise ValueError()
        return ColumnPolicy(tables, keys, message_keys)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, yaml.YAMLError):
        raise CdcError("CONFIG", "Invalid column policy") from None


def validate_schema(
    actual: dict[str, tuple[ColumnRule, ...]], policy: ColumnPolicy
) -> tuple[CheckResult, ...]:
    checks = []
    for table in sorted(set(actual) | set(policy.tables)):

        def signature(columns):
            return sorted((c.name, normalize_pg_type(c.pg_type), c.nullable) for c in columns)

        ok = (
            table in actual
            and table in policy.tables
            and signature(actual[table]) == signature(policy.tables[table])
        )
        checks.append(
            CheckResult(
                "SCHEMA_DRIFT",
                ok,
                f"{table}: "
                + ("schema matches policy" if ok else "schema differs from reviewed policy"),
            )
        )
    return tuple(checks)


def column_include_list(policy: ColumnPolicy) -> str:
    return ",".join(
        re.escape(table + "." + c.name)
        for table, cols in policy.tables.items()
        for c in cols
        if c.include
    )


def effective_keys(policy: ColumnPolicy, table: str) -> tuple[str, ...]:
    """Return Kafka message key columns, falling back to message_keys for keyless tables."""
    return policy.message_keys.get(table) or policy.keys[table]


def message_key_columns_param(policy: ColumnPolicy) -> str:
    """Format Debezium message.key.columns property value sorted by table name."""
    return ";".join(
        f"{table}:{','.join(policy.message_keys[table])}"
        for table in sorted(policy.message_keys)
        if policy.message_keys[table]
    )


def converter_columns(policy: ColumnPolicy) -> dict[str, dict[str, str]]:
    """{table: {column: converter name}} for included columns that go through a converter."""
    return {
        table: {c.name: c.converter for c in cols if c.converter}
        for table, cols in policy.tables.items()
        if any(c.converter for c in cols)
    }
