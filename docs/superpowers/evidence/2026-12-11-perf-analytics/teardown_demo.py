"""Remove what load_demo_world.py created: sink connector, topics, schemas, namespaces.
Run from pipelines/orchestration/dagster:  uv run python <this file>"""

import sys

sys.path[:0] = ["tests", "tests/integration"]
from support.lake import LakeFixture  # noqa: E402
from support.producer import DebeziumFixtureProducer  # noqa: E402
from support.sink import SinkFixture  # noqa: E402
from test_recon_ibis_e2e import SETTINGS, _subjects  # noqa: E402

from tohaku_lake.registry import delete_subject  # noqa: E402

RUN_ID = "perfdemo01"
producer = DebeziumFixtureProducer(
    SETTINGS.kafka_bootstrap, SETTINGS.registry_url, SETTINGS.topic_prefix, RUN_ID
)
SinkFixture(RUN_ID).delete()
LakeFixture(RUN_ID).drop_namespaces()
producer.delete_topics()
for subject in _subjects(producer, RUN_ID):
    delete_subject(subject, SETTINGS.registry_url)
print("demo world removed")
