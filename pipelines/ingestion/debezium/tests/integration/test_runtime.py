"""Runtime smoke tests for the core Kafka + Connect stack. They never need the source database."""

import os
import re
import subprocess
import time
import uuid
from pathlib import Path

import httpx
import pytest
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

REPO_ROOT = Path(__file__).resolve().parents[5]
CONNECT_URL = os.environ.get("TOHAKU_CONNECT_HOST_URL", "http://127.0.0.1:18083")
BOOTSTRAP = os.environ.get("TOHAKU_KAFKA_HOST_BOOTSTRAP", "127.0.0.1:19092")
PREFIX = os.environ.get("TOHAKU_TOPIC_PREFIX", "tohaku.oltp")
TEST_PROJECT = re.compile(r"^tohaku-cdc-test-[a-z0-9-]+$")

INTERNAL_TOPICS = ("tohaku-connect-configs", "tohaku-connect-offsets", "tohaku-connect-status")
OUTPUT_TOPICS = (
    f"{PREFIX}.public.payment_intent",
    f"{PREFIX}.public.payment_attempt",
    f"{PREFIX}.cdc.heartbeat",
    f"{PREFIX}.transaction",
    f"__debezium-heartbeat.{PREFIX}",
)


def is_test_project(name: str) -> bool:
    """Fault injection is only allowed on Compose projects named tohaku-cdc-test-*."""
    return bool(TEST_PROJECT.match(name))


def _admin() -> AdminClient:
    return AdminClient({"bootstrap.servers": BOOTSTRAP})


def _topic_configs(topic: str) -> dict[str, str]:
    admin = _admin()  # keep a reference: a temporary client is destroyed before the future resolves
    resource = ConfigResource(ConfigResource.Type.TOPIC, topic)
    entries = next(iter(admin.describe_configs([resource]).values())).result(timeout=15)
    return {name: entry.value for name, entry in entries.items()}


def _partitions_and_replicas(topic: str) -> tuple[int, int]:
    meta = _admin().list_topics(topic, timeout=15).topics[topic]
    assert meta.error is None, f"{topic}: {meta.error}"
    partitions = meta.partitions
    return len(partitions), len(next(iter(partitions.values())).replicas)


@pytest.mark.parametrize(
    ("name", "allowed"),
    [
        ("tohaku-cdc-test-smoke", True),
        ("tohaku-cdc-test-run-1", True),
        ("tohaku-cdc", False),
        ("tohaku-psp", False),
        ("tohaku-cdc-test-", False),
        ("tohaku-cdc-test-Bad_Name", False),
    ],
)
def test_only_test_compose_projects_may_be_restarted(name, allowed):
    assert is_test_project(name) is allowed


@pytest.mark.runtime
def test_runtime_has_postgres_plugin():
    plugins = httpx.get(f"{CONNECT_URL}/connector-plugins", timeout=5).json()
    assert any(
        p["class"] == "io.debezium.connector.postgresql.PostgresConnector"
        and p["version"] == "3.3.2.Final"
        for p in plugins
    )


@pytest.mark.runtime
def test_connect_worker_runs_kafka_4_1_1():
    assert httpx.get(CONNECT_URL, timeout=5).json()["version"] == "4.1.1"


@pytest.mark.runtime
@pytest.mark.parametrize("topic", INTERNAL_TOPICS)
def test_connect_internal_topics_are_single_partition_compacted(topic):
    assert _partitions_and_replicas(topic) == (1, 1)
    assert _topic_configs(topic)["cleanup.policy"] == "compact"


@pytest.mark.runtime
@pytest.mark.parametrize("topic", OUTPUT_TOPICS)
def test_output_topics_keep_seven_days_without_compaction(topic):
    assert _partitions_and_replicas(topic) == (1, 1)
    configs = _topic_configs(topic)
    assert configs["cleanup.policy"] == "delete"
    assert configs["retention.ms"] == "604800000"


@pytest.mark.runtime
def test_broker_restart_keeps_acknowledged_records():
    project = os.environ.get("TOHAKU_COMPOSE_PROJECT", "")
    if not is_test_project(project):
        pytest.fail(f"Refusing to restart: TOHAKU_COMPOSE_PROJECT={project!r} is not tohaku-cdc-test-*")

    topic = f"tohaku.smoke.restart.{uuid.uuid4().hex[:8]}"
    admin = _admin()
    created = admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
    created[topic].result(timeout=15)

    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})
    delivered = []
    for i in range(3):
        producer.produce(topic, value=f"record-{i}".encode(), on_delivery=lambda e, m: delivered.append(e))
    assert producer.flush(15) == 0 and delivered == [None, None, None]

    subprocess.run(
        ["docker", "compose", "-f", str(REPO_ROOT / "docker-compose.yml"), "-p", project, "restart", "kafka"],
        check=True, timeout=180,
    )
    deadline = time.monotonic() + 90
    while True:
        try:
            _admin().list_topics(topic, timeout=5)
            break
        except Exception:
            assert time.monotonic() < deadline, "broker did not come back within 90 s"
            time.sleep(2)

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP, "group.id": f"smoke-{uuid.uuid4().hex[:8]}",
        "auto.offset.reset": "earliest", "enable.auto.commit": False,
    })
    consumer.subscribe([topic])
    seen = []
    deadline = time.monotonic() + 60
    while len(seen) < 3 and time.monotonic() < deadline:
        msg = consumer.poll(1.0)
        if msg is not None and msg.error() is None:
            seen.append(msg.value().decode())
    consumer.close()
    assert seen == ["record-0", "record-1", "record-2"]
