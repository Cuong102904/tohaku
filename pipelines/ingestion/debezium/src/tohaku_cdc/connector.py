"""Render the Debezium connector configuration and register it without ever resetting progress."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Literal

from tohaku_cdc.policy import ColumnPolicy, column_include_list
from tohaku_cdc.settings import CdcError, Settings

TEMPLATE = Path(__file__).resolve().parents[2] / "connectors" / "payments.json"

# Changing any of these makes Debezium treat the connector as a new one: it would lose its place
# in the WAL or snapshot again. They can only change through a deliberate migration.
IDENTITY_KEYS = (
    "connector.class",
    "database.hostname",
    "database.port",
    "database.dbname",
    "slot.name",
    "publication.name",
    "topic.prefix",
)


def _regex_tables(policy: ColumnPolicy) -> str:
    return ",".join("\\.".join(re.escape(part) for part in table.split(".")) for table in policy.tables)


def render_connector(settings: Settings, policy: ColumnPolicy) -> dict[str, str]:
    """The full connector config. The password stays a ${file:...} reference and is never read here."""
    config = json.loads(TEMPLATE.read_text(encoding="utf-8"))
    config.update({
        "database.hostname": settings.source_host,
        "database.port": str(settings.source_port),
        "database.dbname": settings.source_database,
        "database.user": settings.source_user,
        "database.sslmode": settings.source_sslmode,
        "slot.name": settings.slot_name,
        "publication.name": settings.publication_name,
        "topic.prefix": settings.topic_prefix,
        "table.include.list": _regex_tables(policy),
        "column.include.list": column_include_list(policy),
    })
    return config


def _validate(settings: Settings, config: dict[str, str], api) -> None:
    errors = api.validate({"name": settings.connector_name, **config})
    if errors:
        raise CdcError("CONNECTOR_INVALID", "Connect rejected the configuration: " + "; ".join(errors))


def register(settings: Settings, policy: ColumnPolicy, api) -> Literal["created", "updated", "unchanged"]:
    wanted = render_connector(settings, policy)
    current = api.get_config(settings.connector_name)
    if current is None:
        _validate(settings, wanted, api)
        api.put_config(settings.connector_name, wanted)
        return "created"
    current = {k: v for k, v in current.items() if k != "name"}
    for key in IDENTITY_KEYS:
        if current.get(key) != wanted.get(key):
            raise CdcError(
                "IDENTITY_CHANGED",
                f"Refusing to change {key}: the connector would lose its progress. Use a deliberate migration.",
            )
    if current == wanted:
        return "unchanged"
    _validate(settings, wanted, api)
    api.put_config(settings.connector_name, wanted)
    return "updated"


def connector_owns_slot(settings: Settings, api) -> bool:
    """True when the registered connector is the one that uses our slot, database and host."""
    try:
        current = api.get_config(settings.connector_name)
    except CdcError:
        return False
    return current is not None and (
        current.get("slot.name") == settings.slot_name
        and current.get("database.dbname") == settings.source_database
        and current.get("database.hostname") == settings.source_host
    )
