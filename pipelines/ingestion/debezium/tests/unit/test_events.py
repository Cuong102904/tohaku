import pytest

from tohaku_cdc.events import collect_events, consumer_config, decode_event
from tohaku_cdc.settings import CdcError

KEY_BYTES = b"key"
VALUE_BYTES = b"value"
KEY = {"attempt_id": "a", "merchant_id": "m"}


class FakeDecoder:
    """Maps raw bytes to already decoded dicts, like AvroDecoder.decode."""

    def __init__(self, key=KEY, value=None):
        self.key, self.value = key, value

    def decode(self, topic, data, *, is_key):
        if data is None:
            return None
        return self.key if is_key else self.value


def envelope(op, **extra):
    return {
        "op": op,
        "before": None,
        "after": {"amount": 9007199254740993, "created_at": 1792454400123456, "nullable": None},
        "source": {"lsn": 17},
        "transaction": {"id": "3:17", "total_order": 2, "data_collection_order": 1},
        "ts_us": 1792454400123456,
        **extra,
    }


@pytest.mark.parametrize("op", ["r", "c", "u", "d"])
def test_envelope_precision_and_metadata(op):
    raw = envelope(op)
    event = decode_event("topic", 0, 7, KEY_BYTES, VALUE_BYTES, 123, FakeDecoder(value=raw))
    assert event.op == op and not event.tombstone
    assert event.after["amount"] == 9007199254740993
    assert type(event.after["amount"]) is int
    assert event.after["created_at"] == 1792454400123456
    assert event.after["nullable"] is None
    assert event.raw_value == raw and event.raw_key == KEY
    assert event.source == {"lsn": 17} and event.transaction["total_order"] == 2
    assert event.transaction["id"].split(":")[0] == "3"


def test_tombstone_keeps_avro_key():
    event = decode_event("topic", 0, 7, KEY_BYTES, None, 123, FakeDecoder())
    assert event.tombstone and event.op is None
    assert event.key == KEY and event.offset == 7


@pytest.mark.parametrize("value", [{"op": "x"}, "not a dict", {"op": "c", "after": "str"}])
def test_invalid_envelope_has_safe_error(value):
    with pytest.raises(CdcError, match="Invalid Kafka event"):
        decode_event("topic", 0, 0, KEY_BYTES, VALUE_BYTES, 1, FakeDecoder(value=value))


def test_consumer_contract():
    config = consumer_config("kafka:9092", "test")
    assert config["isolation.level"] == "read_committed"
    assert config["enable.auto.commit"] is False
    assert config["auto.offset.reset"] == "earliest"


def test_timeout_is_bounded_and_safe():
    class Consumer:
        def poll(self, timeout):
            return None

    with pytest.raises(CdcError, match="0 events"):
        collect_events(Consumer(), lambda events: False, 0.001, FakeDecoder())
