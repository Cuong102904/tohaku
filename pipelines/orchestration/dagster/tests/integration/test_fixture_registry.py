"""Registry round trip of the committed .avsc fixtures and the schema diff helper.

Not drift detection against the production subjects: the fixtures are registered under this
run's subjects and read back. Comparing them with what the real Debezium connector registered
is a follow-up (see tests/fixtures/avro/README.md).
"""

import copy
import json
from pathlib import Path

import pytest
from support.lake import LakeFixture
from support.producer import AVRO_DIR, TABLES, DebeziumFixtureProducer
from support.runid import new_run_id

from tohaku_lake import trino
from tohaku_lake.registry import (
    delete_subject,
    diff_schema,
    fetch_schema,
    register_schema,
)
from tohaku_lake.settings import Settings

pytestmark = pytest.mark.lake

REGISTRY = Settings.from_env().registry_url


def _fixture(name: str) -> dict:
    return json.loads(Path(AVRO_DIR, name).read_text())


@pytest.fixture
def run():
    run_id = new_run_id()
    settings = Settings.from_env()
    producer = DebeziumFixtureProducer(
        settings.kafka_bootstrap, settings.registry_url, settings.topic_prefix, run_id
    )
    prefix = f"{settings.topic_prefix}.{run_id}"
    # Only this run's subjects, ordered so a subject is deleted before the ones it references:
    # envelopes (-value) and keys, then the Value records, then the shared Source and event.block.
    subjects = []
    for table in TABLES:
        topic = producer.topic(table)
        subjects += [f"{topic}-value", f"{topic}-key"]
    subjects += [f"{producer.topic(table)}.Value" for table in TABLES]
    subjects += [
        f"{prefix}.io.debezium.connector.postgresql.Source",
        f"{prefix}.event.block",
    ]
    yield producer, subjects
    for subject in subjects:
        delete_subject(subject, REGISTRY)


def test_fixture_matches_registry(run):
    producer, subjects = run
    producer.register_schemas()
    for table in TABLES:
        topic = producer.topic(table)
        for suffix, name in (
            (".Value", f"{table}.Value.avsc"),
            ("-value", f"{table}-value.avsc"),
            ("-key", f"{table}-key.avsc"),
        ):
            assert fetch_schema(topic + suffix, REGISTRY) == _fixture(name), topic + suffix
    source_subject, block_subject = subjects[-2:]
    assert fetch_schema(source_subject, REGISTRY) == _fixture("Source.avsc")
    assert fetch_schema(block_subject, REGISTRY) == _fixture("event.block.avsc")


def test_added_nullable_column_detected(run):
    producer, _ = run
    subject = f"{producer.topic('payment_intent')}.Value"
    fixture = _fixture("payment_intent.Value.avsc")
    register_schema(subject, fixture, registry_url=REGISTRY)
    assert diff_schema(fixture, fetch_schema(subject, REGISTRY)) == []

    widened = copy.deepcopy(fixture)
    widened["fields"].append({"name": "loyalty_points", "type": ["null", "long"], "default": None})
    register_schema(subject, widened, registry_url=REGISTRY)
    assert diff_schema(fixture, fetch_schema(subject, REGISTRY)) == ["loyalty_points"]


def _schemas(lake: LakeFixture) -> set[str]:
    return {row[0] for row in trino.query("SHOW SCHEMAS FROM iceberg")} & set(lake.namespaces)


def test_lake_namespace_is_created_and_dropped():
    """LakeFixture round trip on Lakekeeper: all three layer namespaces appear and vanish."""
    lake = LakeFixture(new_run_id())
    lake.create_namespaces()
    lake.create_namespaces()  # idempotent
    assert _schemas(lake) == set(lake.namespaces)
    lake.drop_namespaces()
    lake.drop_namespaces()  # nothing left: not an error
    assert _schemas(lake) == set()
