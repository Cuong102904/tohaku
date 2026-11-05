import io
import json
from pathlib import Path

import fastavro
import pytest
from support.producer import DebeziumFixtureProducer

AVRO = Path(__file__).resolve().parents[1] / "fixtures" / "avro"
LSN, TXID, TS_MS = 12345678, 987, 1_760_000_000_000
NOW_US = TS_MS * 1000

INTENT = {
    "payment_id": "pay_1",
    "merchant_id": "m_1",
    "status": "succeeded",
    "amount": 1500,
    "created_at": NOW_US,
    "modified_at": NOW_US,
}
ATTEMPT = {
    "payment_id": "pay_1",
    "merchant_id": "m_1",
    "attempt_id": "pay_1_1",
    "status": "charged",
    "amount": 1500,
    "confirm": True,
    "created_at": NOW_US,
    "modified_at": NOW_US,
}
KEY = {"payment_id": "pay_1", "merchant_id": "m_1"}


def _load(name: str) -> dict:
    return json.loads((AVRO / name).read_text())


def _reader_schema(table: str):
    """Independent parse of the fixture envelope (shared types first), not the producer's own."""
    named: dict = {}
    for name in ("Source.avsc", "event.block.avsc", f"{table}.Value.avsc"):
        fastavro.parse_schema(_load(name), named_schemas=named)
    return fastavro.parse_schema(_load(f"{table}-value.avsc"), named_schemas=named)


def _decode(data: bytes, table: str) -> dict:
    return fastavro.schemaless_reader(io.BytesIO(data[5:]), _reader_schema(table))


@pytest.fixture
def producer():
    p = DebeziumFixtureProducer("127.0.0.1:1", "http://127.0.0.1:1", "tohaku.oltp", "abc123")
    # Schema ids normally come from the registry; unit tests need no stack.
    p._ids = {"payment_intent": (11, 12), "payment_attempt": (21, 22)}
    return p


def test_topic_names_follow_the_run_namespace(producer):
    assert producer.topic("payment_attempt") == "tohaku.oltp.abc123.public.payment_attempt"
    assert producer.topic("payment_intent") == "tohaku.oltp.abc123.public.payment_intent"


def test_invalid_run_id_is_refused():
    with pytest.raises(ValueError):
        DebeziumFixtureProducer("h:1", "http://r", "tohaku.oltp", "BAD id")


def test_create_event_round_trips(producer):
    key_bytes, value = producer._encode(
        "payment_intent", "c", KEY, None, INTENT, LSN, TXID, TS_MS, "false"
    )
    assert value[0] == 0 and int.from_bytes(value[1:5], "big") == 12
    assert key_bytes[0] == 0 and int.from_bytes(key_bytes[1:5], "big") == 11
    event = _decode(value, "payment_intent")
    assert event["op"] == "c"
    assert event["before"] is None
    assert event["after"]["payment_id"] == "pay_1"
    assert event["after"]["amount"] == 1500
    assert event["source"]["lsn"] == LSN
    assert event["source"]["txId"] == TXID
    assert event["source"]["snapshot"] == "false"
    assert event["source"]["table"] == "payment_intent"
    assert event["ts_ms"] == TS_MS


def test_delete_event_carries_before_only(producer):
    attempt_key = {"attempt_id": "pay_1_1", "merchant_id": "m_1"}
    _, value = producer._encode(
        "payment_attempt", "d", attempt_key, ATTEMPT, None, LSN, TXID, TS_MS, "false"
    )
    event = _decode(value, "payment_attempt")
    assert event["op"] == "d"
    assert event["after"] is None
    assert event["before"]["attempt_id"] == "pay_1_1"


def test_snapshot_flag_is_written(producer):
    _, value = producer._encode("payment_intent", "r", KEY, None, INTENT, LSN, TXID, TS_MS, "true")
    assert _decode(value, "payment_intent")["source"]["snapshot"] == "true"


def test_unknown_op_is_refused(producer):
    with pytest.raises(ValueError):
        producer._encode("payment_intent", "x", {}, None, INTENT, LSN, TXID, TS_MS, "false")


class FakeKafka:
    def __init__(self):
        self.sent = []

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.sent.append((topic, key, value))

    def flush(self, timeout=None):
        return 0


def test_tombstone_is_a_key_with_a_none_value(producer):
    fake = FakeKafka()
    producer._kafka = lambda: fake
    producer.emit_tombstone("payment_intent", KEY)
    ((topic, key, value),) = fake.sent
    assert topic == "tohaku.oltp.abc123.public.payment_intent"
    assert key is not None and key[0] == 0
    assert value is None
