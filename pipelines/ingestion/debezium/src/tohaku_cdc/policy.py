"""Reviewed column manifest: which source columns may leave PostgreSQL, and why."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

import yaml

from tohaku_cdc.settings import CdcError, CheckResult

HEARTBEAT_TABLE = "cdc.heartbeat"
_NEVER_EXPORTED = {"bytea", "json", "jsonb", "jsonb[]"}
_ALIASES = {
    "character varying": "varchar",
    "timestamp without time zone": "timestamp",
    "timestamp with time zone": "timestamptz",
    "int4": "integer",
}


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


def business_policy(policy: ColumnPolicy) -> ColumnPolicy:
    """The policy without the technical heartbeat table, which bootstrap creates later."""
    return ColumnPolicy(
        tables={t: r for t, r in policy.tables.items() if t != HEARTBEAT_TABLE},
        keys={t: k for t, k in policy.keys.items() if t != HEARTBEAT_TABLE},
    )


def normalize_pg_type(raw: str) -> str:
    """Map PostgreSQL's alternative spellings of a type to the manifest's spelling."""
    text = " ".join(raw.lower().split())
    base, paren, rest = text.partition("(")
    return _ALIASES.get(base.strip(), base.strip()) + paren + rest


def _invalid(message: str) -> CdcError:
    return CdcError("POLICY_INVALID", message)


def _rule(table: str, raw: dict) -> ColumnRule:
    try:
        return ColumnRule(
            name=str(raw["name"]),
            pg_type=str(raw["pg_type"]),
            nullable=bool(raw["nullable"]),
            include=bool(raw["include"]),
            reason=str(raw["reason"]),
        )
    except (KeyError, TypeError):
        raise _invalid(f"{table}: column entry is missing a required field") from None


def load_policy(path: Path) -> ColumnPolicy:
    try:
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
        raw_tables = document["tables"]
    except (OSError, yaml.YAMLError, KeyError, TypeError):
        raise _invalid(f"Cannot read column manifest {path}") from None

    tables: dict[str, tuple[ColumnRule, ...]] = {}
    keys: dict[str, tuple[str, ...]] = {}
    for table, spec in raw_tables.items():
        rules = tuple(_rule(table, c) for c in spec.get("columns", []))
        key = tuple(spec.get("key", []))
        names = [r.name for r in rules]
        if len(set(names)) != len(names):
            raise _invalid(f"{table}: duplicate column names")
        by_name = {r.name: r for r in rules}
        for k in key:
            if k not in by_name or not by_name[k].include:
                raise _invalid(f"{table}: key column {k} must be listed and included")
        for r in rules:
            if r.include and normalize_pg_type(r.pg_type) in _NEVER_EXPORTED:
                raise _invalid(f"{table}.{r.name}: {r.pg_type} columns must never be included")
        tables[table] = rules
        keys[table] = key
    return ColumnPolicy(tables=tables, keys=keys)


def column_include_list(policy: ColumnPolicy) -> str:
    """Build Debezium's column.include.list: escaped schema.table.column patterns."""
    patterns = []
    for table, rules in policy.tables.items():
        schema, _, name = table.partition(".")
        for rule in rules:
            if rule.include:
                patterns.append("\\.".join(re.escape(p) for p in (schema, name, rule.name)))
    return ",".join(patterns)


def _drift(message: str) -> CheckResult:
    return CheckResult("SCHEMA_DRIFT", False, message)


def validate_schema(
    actual: dict[str, tuple[ColumnRule, ...]], policy: ColumnPolicy
) -> tuple[CheckResult, ...]:
    """Compare the source schema with the manifest; report every difference, change nothing."""
    problems: list[CheckResult] = []
    for table, reviewed in policy.tables.items():
        if table not in actual:
            problems.append(_drift(f"{table}: table is missing in the source"))
            continue
        seen = {c.name: c for c in actual[table]}
        for rule in reviewed:
            column = seen.pop(rule.name, None)
            if column is None:
                problems.append(_drift(f"{table}.{rule.name}: column is missing in the source"))
                continue
            if normalize_pg_type(column.pg_type) != normalize_pg_type(rule.pg_type):
                problems.append(
                    _drift(f"{table}.{rule.name}: type is {column.pg_type}, reviewed {rule.pg_type}")
                )
            if column.nullable != rule.nullable:
                problems.append(_drift(f"{table}.{rule.name}: nullability differs from the manifest"))
        for extra in seen:
            problems.append(_drift(f"{table}.{extra}: new source column has not been reviewed"))
    if problems:
        return tuple(problems)
    return (CheckResult("SCHEMA_OK", True, "Source schema matches the reviewed manifest"),)
