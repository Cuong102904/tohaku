"""Registry durability (AV-04, AV-05): schemas survive a restart and a backup/restore with ids intact.

Runs as phases driven by test-stack.sh registry; the wrapper restarts or rebuilds the registry
between prepare and assert-recovered.
"""

import pytest
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient
from tohaku_cdc import registry
from tohaku_cdc.avro import AvroDecoder, scan_schema_ids
from tohaku_cdc.connector import output_topics, register
from tohaku_cdc.events import consumer_config
from tohaku_cdc.status import wait_ready
from recovery import read_evidence, write_evidence

pytestmark = pytest.mark.fault


def attempt_key(cdc):
    return {"attempt_id": cdc.run_id + "_p", "merchant_id": cdc.run_id + "_m"}


def all_cdc_topics(settings):
    """Every CDC topic of the stack, not only this run's: any id in any of them must stay readable."""
    names = (
        AdminClient({"bootstrap.servers": settings.kafka_bootstrap}).list_topics(timeout=10).topics
    )
    return sorted(
        t
        for t in names
        if t.startswith("tohaku.oltp.") or t.startswith("__debezium-heartbeat.tohaku.oltp.")
    )


def prepare(cdc, policy):
    key = attempt_key(cdc)
    register(cdc.settings, policy, cdc.api)
    wait_ready(cdc.settings, cdc.api)
    cdc.insert_pair(key["attempt_id"], key["merchant_id"])
    cdc.update_attempt(key["attempt_id"], key["merchant_id"], amount=1000, status="authorized")
    cdc.events_until(lambda es: any(e.key == key and e.op == "u" for e in es))
    ids = scan_schema_ids(cdc.settings.kafka_bootstrap, output_topics(cdc.settings.topic_prefix))
    assert ids, "No Avro schema id found in the run's topics"
    with registry.make_client(cdc.settings) as client:
        max_id, versions = registry.registry_stats(client)
    write_evidence(
        cdc.evidence_root,
        cdc.run_id,
        "schemas",
        {"ids": sorted(ids), "events": len(cdc.events), "max_id": max_id, "versions": versions},
    )


def assert_recovered(cdc):
    key = attempt_key(cdc)
    before = read_evidence(cdc.evidence_root, cdc.run_id, "schemas")
    with registry.make_client(cdc.settings) as client:
        assert registry.missing_schema_ids(client, before["ids"]) == [], (
            "A schema id of the run is gone"
        )
        # Every id in every CDC topic, not just the ids this test wrote.
        ids = scan_schema_ids(cdc.settings.kafka_bootstrap, all_cdc_topics(cdc.settings))
        assert set(before["ids"]) <= ids
        assert registry.missing_schema_ids(client, ids) == [], (
            "A schema id used in a topic is missing from the registry"
        )
        assert registry.registry_stats(client)[0] >= before["max_id"]
    # Old messages decode again with a decoder that has no cache.
    old = AvroDecoder(cdc.settings.registry_url)
    cdc.decoder = old
    wait_ready(cdc.settings, cdc.api)
    cdc.update_attempt(key["attempt_id"], key["merchant_id"], amount=2000)
    events = cdc.events_until(
        lambda es: any(e.key == key and e.op == "u" and e.after["amount"] == 2000 for e in es), 180
    )
    assert any(e.key == key and e.op == "u" and e.after["amount"] == 1000 for e in events), (
        "Old message unreadable"
    )
    write_evidence(
        cdc.evidence_root, cdc.run_id, "report", {"ids": len(ids), "events": len(events)}
    )


def run(cdc, policy):
    if cdc.phase == "prepare":
        prepare(cdc, policy)
    elif cdc.phase == "assert-recovered":
        assert_recovered(cdc)


def test_schemas_survive_registry_restart(phased, policy):
    """AV-04: registry restarted; schemas and old messages still readable."""
    run(phased, policy)


def test_schemas_survive_backup_and_restore(phased, policy):
    """AV-05: registry database rebuilt from a backup; every schema id in every topic is present."""
    run(phased, policy)
