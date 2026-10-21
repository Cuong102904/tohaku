"""Explicit reviewed column policy and read-only schema comparison."""

import re
from dataclasses import dataclass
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


@dataclass(frozen=True)
class ColumnPolicy:
    tables: dict[str, tuple[ColumnRule, ...]]
    keys: dict[str, tuple[str, ...]]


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
        if set(tables) != set(keys):
            raise ValueError()
        for table, columns in tables.items():
            names = {c.name for c in columns}
            if not columns or len(names) != len(columns) or not keys[table]:
                raise ValueError()
            if not set(keys[table]) <= names:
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
                if c.name in keys[table] and not c.include:
                    raise ValueError()
                if (
                    normalize_pg_type(c.pg_type) in {"bytea", "json", "jsonb", "json[]", "jsonb[]"}
                    and c.include
                ):
                    raise ValueError()
        return ColumnPolicy(tables, keys)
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
