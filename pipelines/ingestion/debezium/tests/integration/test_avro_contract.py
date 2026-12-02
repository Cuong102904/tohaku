"""AV-02 and AV-11: topics carry Avro in the Confluent wire format; bad input fails with public errors."""

import pytest

from tohaku_cdc.avro import read_raw_messages, wire_schema_id
from tohaku_cdc.connector import output_topics
from tohaku_cdc.settings import CdcError

pytestmark = pytest.mark.source


def raw_by_topic(cdc, policy):
    out = {}
    for topic, key, value in read_raw_messages(
        cdc.settings.kafka_bootstrap, output_topics(cdc.settings.topic_prefix, policy)
    ):
        out.setdefault(topic, []).append((key, value))
    return out


def test_snapshot_and_stream_are_avro(streaming, policy):
    cdc = streaming
    p, m = cdc.run_id + "_p", cdc.run_id + "_m"
    cdc.insert_pair(p, m)
    cdc.update_attempt(p, m, status="authorized")
    cdc.events_until(lambda es: any(e.key.get("attempt_id") == p and e.op == "u" for e in es))
    prefix = cdc.settings.topic_prefix
    raw = raw_by_topic(cdc, policy)
    for topic in (
        prefix + ".public.payment_intent",
        prefix + ".public.payment_attempt",
        prefix + ".transaction",
    ):
        messages = raw.get(topic, [])
        assert messages, "No message in " + topic
        for key, value in messages:
            if topic.endswith(".transaction"):
                assert key is None or wire_schema_id(key) is not None
            else:
                assert wire_schema_id(key) is not None, "Key is not Avro wire format"
            assert value is None or wire_schema_id(value) is not None, (
                "Value is not Avro wire format"
            )
        # Every non-tombstone message decodes with the registry's schema.
        for _key, value in messages:
            if value is not None:
                assert isinstance(cdc.decoder.decode(topic, value, is_key=False), dict)
    ops = {
        e.op
        for e in cdc.events
        if e.topic.endswith(".payment_attempt") and e.key.get("attempt_id") == p
    }
    assert {"c", "u"} <= ops
    statuses = {
        cdc.decoder.decode(prefix + ".transaction", v, is_key=False)["status"]
        for _, v in raw[prefix + ".transaction"]
        if v
    }
    assert {"BEGIN", "END"} <= statuses


def test_malformed_messages_have_public_errors(streaming, policy):
    cdc = streaming
    p, m = cdc.run_id + "_p", cdc.run_id + "_m"
    cdc.insert_pair(p, m)
    cdc.events_until(lambda es: any(e.key.get("attempt_id") == p for e in es))
    topic = cdc.settings.topic_prefix + ".public.payment_attempt"
    valid_id = next(wire_schema_id(v) for _, v in raw_by_topic(cdc, policy)[topic] if v)
    canary = b"SYNTHETIC_CANARY_" + cdc.run_id.encode()
    cases = {
        "no magic byte": b"\x01\x00\x00\x00\x01" + canary,
        "unknown id": b"\x00" + (2_000_000_000).to_bytes(4, "big") + canary,
        "corrupt avro": b"\x00" + valid_id.to_bytes(4, "big") + canary,
    }
    for name, data in cases.items():
        with pytest.raises(CdcError) as error:
            cdc.decoder.decode(topic, data, is_key=False)
        assert error.value.code == "EVENT", name
        assert canary.decode() not in error.value.public_message, name


def test_tombstone_follows_delete_with_avro_key(streaming):
    cdc = streaming
    p, m = cdc.run_id + "_p", cdc.run_id + "_m"
    cdc.insert_pair(p, m)
    cdc.delete_pair(p, m)
    events = cdc.events_until(
        lambda es: any(e.tombstone and e.key.get("attempt_id") == p for e in es)
    )
    assert any(e.op == "d" and e.key.get("attempt_id") == p for e in events)
    assert next(e for e in events if e.tombstone and e.key.get("attempt_id") == p).key == {
        "attempt_id": p,
        "merchant_id": m,
    }
