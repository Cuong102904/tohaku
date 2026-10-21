"""Source independent runtime acceptance."""

import subprocess
import time
import uuid
from pathlib import Path

import httpx
import pytest
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

pytestmark = pytest.mark.runtime


def test_runtime_has_postgres_plugin():
    plugins = httpx.get("http://127.0.0.1:18083/connector-plugins", timeout=5).json()
    assert any(
        p["class"] == "io.debezium.connector.postgresql.PostgresConnector"
        and p["version"] == "3.3.2.Final"
        for p in plugins
    )
    assert httpx.get("http://127.0.0.1:18083/", timeout=5).json()["version"] == "4.1.1"


def test_runtime_topic_contract():
    admin = AdminClient({"bootstrap.servers": "127.0.0.1:19092"})
    metadata = admin.list_topics(timeout=10)
    internal = ["tohaku-connect-" + name for name in ("configs", "offsets", "status")]
    output = [
        "tohaku.oltp.public.payment_intent",
        "tohaku.oltp.public.payment_attempt",
        "tohaku.oltp.cdc.heartbeat",
        "tohaku.oltp.transaction",
        "__debezium-heartbeat.tohaku.oltp",
    ]
    for name in internal + output:
        topic = metadata.topics[name]
        assert not topic.error
        assert len(topic.partitions) == 1
        assert len(topic.partitions[0].replicas) == 1
        resource = ConfigResource(ConfigResource.Type.TOPIC, name)
        config = admin.describe_configs([resource])[resource].result(10)
        assert config["cleanup.policy"].value == ("compact" if name in internal else "delete")
        if name in output:
            assert config["retention.ms"].value == "604800000"


def test_broker_restart_preserves_acknowledged_record():
    topic = "tohaku.smoke." + uuid.uuid4().hex
    admin = AdminClient({"bootstrap.servers": "127.0.0.1:19092"})
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(10)
    try:
        errors = []
        producer = Producer({"bootstrap.servers": "127.0.0.1:19092", "acks": "all"})
        producer.produce(topic, value=b"persisted", on_delivery=lambda err, msg: errors.append(err))
        assert producer.flush(10) == 0
        assert errors == [None]
        subprocess.run(
            ["docker", "compose", "restart", "kafka"],
            check=True,
            timeout=60,
            cwd=Path(__file__).resolve().parents[5],
        )
        consumer = Consumer(
            {
                "bootstrap.servers": "127.0.0.1:19092",
                "group.id": topic,
                "auto.offset.reset": "earliest",
                "isolation.level": "read_committed",
            }
        )
        try:
            consumer.subscribe([topic])
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                msg = consumer.poll(1)
                if msg is not None and not msg.error():
                    assert msg.value() == b"persisted"
                    break
            else:
                pytest.fail("Acknowledged smoke record missing after broker restart")
        finally:
            consumer.close()
    finally:
        admin.delete_topics([topic])[topic].result(30)
