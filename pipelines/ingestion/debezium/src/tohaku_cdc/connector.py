"""Secret-free connector rendering and safe idempotent registration."""

import json
from pathlib import Path

from .policy import column_include_list
from .registry import check_registry, make_client
from .settings import CdcError
from .source import inspect_source

IDENTITY = (
    "name",
    "connector.class",
    "database.hostname",
    "database.port",
    "database.dbname",
    "slot.name",
    "publication.name",
    "topic.prefix",
)


def output_topics(prefix):
    """Every topic the connector writes; the broker does not auto-create topics."""
    return [
        prefix + ".public.payment_intent",
        prefix + ".public.payment_attempt",
        prefix + ".cdc.heartbeat",
        prefix + ".transaction",
        "__debezium-heartbeat." + prefix,
    ]


def render_connector(settings, policy):
    bundled = Path(__file__).with_name("payments.json")
    path = (
        bundled
        if bundled.exists()
        else Path(__file__).resolve().parents[2] / "connectors/payments.json"
    )
    config = json.loads(path.read_text())
    config.update(
        {
            "name": settings.connector_name,
            "database.hostname": settings.source_host,
            "database.port": str(settings.source_port),
            "database.dbname": settings.source_database,
            "database.user": settings.source_user,
            "database.sslmode": settings.source_sslmode,
            "slot.name": settings.slot_name,
            "publication.name": settings.publication_name,
            "topic.prefix": settings.topic_prefix,
            "table.include.list": r"public\.payment_intent,public\.payment_attempt,cdc\.heartbeat",
            "column.include.list": column_include_list(policy)
            + r",cdc\.heartbeat\.id,cdc\.heartbeat\.updated_at",
        }
    )
    return config


def registry_ready(settings):
    """True when the schema registry answers and enforces FULL_TRANSITIVE."""
    with make_client(settings) as client:
        return check_registry(client, settings.topic_prefix).ok


def register(settings, policy, api):
    config = render_connector(settings, policy)
    previous = api.get_config(settings.connector_name)
    if previous is not None and any(previous.get(k) != config[k] for k in IDENTITY):
        raise CdcError(
            "OWNERSHIP", "Connector identity cannot change; use a separate reviewed migration"
        )
    report = inspect_source(settings, policy, phase="ready")
    if not report.ok:
        raise CdcError("CONFIG", "Source ready preflight failed")
    if not registry_ready(settings):
        raise CdcError("CONFIG", "Schema registry preflight failed")
    if api.validate(config):
        raise CdcError("CONFIG", "Connector configuration validation failed")
    if previous == config:
        return "unchanged"
    api.put_config(settings.connector_name, config)
    return "created" if previous is None else "updated"
