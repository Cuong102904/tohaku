"""Guarded reset of the simulator source oltp_test: the only path that may TRUNCATE it (spec §4)."""

import time

from psycopg import sql

from .connector import _default_policy, output_topics
from .settings import CdcError, Settings

RESET_DATABASE = "oltp_test"
SLOT_DROP_TIMEOUT_S = 30


def assert_reset_target(settings: Settings, confirm: str, slots: list[str]) -> None:
    if settings.source_database != RESET_DATABASE:
        raise CdcError("OWNERSHIP", f"Reset only runs on {RESET_DATABASE}")
    if confirm != settings.source_database:
        raise CdcError("OWNERSHIP", "Confirmation does not match the source database")
    foreign = [s for s in slots if s != settings.slot_name]
    if foreign:
        raise CdcError(
            "OWNERSHIP",
            f"Source has {len(foreign)} replication slot(s) not owned by this connector",
        )


def _delete_topics(settings: Settings, topics: list[str]) -> None:
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    for future in admin.delete_topics(topics, operation_timeout=30).values():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                raise CdcError("DEPENDENCY", "Kafka topic deletion failed") from None


def _slots(conn) -> list[str]:
    return [
        r["slot_name"]
        for r in conn.execute("SELECT slot_name FROM pg_replication_slots").fetchall()
    ]


def reset_source(
    settings: Settings, policy, api, confirm: str, *, connect=None, delete_topics=None
) -> list[str]:
    """Connector, offsets, slot, publication, topics, then TRUNCATE; refuses before touching anything."""
    from .source import connect_source

    active_policy = policy if policy is not None else _default_policy()
    connect = connect or connect_source
    topics = output_topics(settings.topic_prefix, active_policy)
    data_tables = [t for t in active_policy.tables if t != "cdc.heartbeat"]
    truncate_sql = sql.SQL("TRUNCATE {}").format(
        sql.SQL(", ").join(sql.Identifier(*t.split(".")) for t in data_tables)
    )
    truncate_names = ", ".join(data_tables)
    steps = []
    with connect(settings, admin=True, autocommit=True) as conn:
        assert_reset_target(settings, confirm, _slots(conn))
        print(
            f"reset plan for {settings.source_database}: connector {settings.connector_name} (stop, offsets, "
            f"delete), slot {settings.slot_name}, publication {settings.publication_name}, "
            f"topics {', '.join(topics)}, TRUNCATE {truncate_names}",
            flush=True,
        )
        api.stop_connector(settings.connector_name)
        api.reset_offsets(settings.connector_name)
        api.delete_connector(settings.connector_name)
        steps.append(f"connector {settings.connector_name} deleted with its offsets")
        deadline = time.monotonic() + SLOT_DROP_TIMEOUT_S
        while settings.slot_name in _slots(conn):
            # The slot stays active until the deleted task's replication connection closes.
            conn.execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                "WHERE slot_name=%s AND NOT active",
                (settings.slot_name,),
            )
            if settings.slot_name in _slots(conn):
                if time.monotonic() > deadline:
                    raise CdcError("TIMEOUT", "Replication slot is still active")
                time.sleep(1)
        steps.append(f"slot {settings.slot_name} dropped")
        conn.execute(f'DROP PUBLICATION IF EXISTS "{settings.publication_name}"')
        steps.append(f"publication {settings.publication_name} dropped")
        (delete_topics or (lambda t: _delete_topics(settings, t)))(topics)
        steps.append(f"topics deleted: {', '.join(topics)}")
        if _slots(conn):
            raise CdcError("OWNERSHIP", "Replication slots appeared during reset; not truncating")
        conn.execute(truncate_sql)
        steps.append(f"truncate {truncate_names}")
    return steps
