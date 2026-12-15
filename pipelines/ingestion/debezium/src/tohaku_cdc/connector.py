"""Secret-free connector rendering and safe idempotent registration."""

import json
import re
from pathlib import Path

from .policy import (
    CONVERTERS,
    column_include_list,
    converter_columns,
    load_policy,
    message_key_columns_param,
)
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


def _default_policy():
    bundled = Path(__file__).with_name("column-policy.yaml")
    path = (
        bundled
        if bundled.exists()
        else Path(__file__).resolve().parents[2] / "connectors/column-policy.yaml"
    )
    return load_policy(path)


def signal_topic(prefix):
    """Input topic for Debezium signals; not an output topic, created by the Kafka bootstrap."""
    return f"{prefix}.signal"


def output_topics(prefix, policy=None):
    """Every topic the connector writes; the broker does not auto-create topics."""
    active_policy = policy if policy is not None else _default_policy()
    data_tables = [t for t in active_policy.tables if t != "cdc.heartbeat"]
    return [
        *[f"{prefix}.{t}" for t in data_tables],
        f"{prefix}.cdc.heartbeat",
        f"{prefix}.transaction",
        f"__debezium-heartbeat.{prefix}",
    ]


def render_connector(settings, policy):
    bundled = Path(__file__).with_name("payments.json")
    path = (
        bundled
        if bundled.exists()
        else Path(__file__).resolve().parents[2] / "connectors/payments.json"
    )
    config = json.loads(path.read_text())
    tables = sorted(set(policy.tables) | {"cdc.heartbeat"})
    columns = column_include_list(policy)
    if "cdc.heartbeat" not in policy.tables:
        columns += r",cdc\.heartbeat\.id,cdc\.heartbeat\.updated_at"
    updates = {
        "name": settings.connector_name,
        "database.hostname": settings.source_host,
        "database.port": str(settings.source_port),
        "database.dbname": settings.source_database,
        "database.user": settings.source_user,
        "database.sslmode": settings.source_sslmode,
        "slot.name": settings.slot_name,
        "publication.name": settings.publication_name,
        "topic.prefix": settings.topic_prefix,
        "table.include.list": ",".join(re.escape(t) for t in tables),
        "column.include.list": columns,
    }
    msg_keys = message_key_columns_param(policy)
    if msg_keys:
        updates["message.key.columns"] = msg_keys
    names = sorted({n for cols in converter_columns(policy).values() for n in cols.values()})
    if names:
        updates["converters"] = ",".join(names)
        for name in names:
            updates[f"{name}.type"] = CONVERTERS[name].java_class
            updates[f"{name}.selector"] = CONVERTERS[name].selector
    # Incremental snapshots (back-fill after a converter change) are triggered over Kafka, so the
    # connector never writes a signal table into the source (read-only watermarking).
    updates.update(
        {
            "signal.enabled.channels": "kafka",
            "signal.kafka.topic": signal_topic(settings.topic_prefix),
            "signal.kafka.bootstrap.servers": settings.kafka_bootstrap,
            "signal.kafka.groupId": f"{settings.connector_name}-signal",
            "read.only": "true",
        }
    )
    config.update(updates)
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
