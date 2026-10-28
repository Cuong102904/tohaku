import json

import pytest

from tohaku_cdc.events import collect_events, decode_event

KEY = b'{"schema":null,"payload":{"payment_id":"p1","merchant_id":"m1"}}'


def envelope(op, before=None, after=None, **extra):
    payload = {"before": before, "after": after, "op": op, "ts_ms": 1,
               "source": {"lsn": 27011816, "txId": 771, "snapshot": "false", "table": "payment_intent"}, **extra}
    return json.dumps({"schema": {"type": "struct"}, "payload": payload}).encode()


def test_tombstone_is_not_a_delete_envelope():
    key = b'{"schema":null,"payload":{"attempt_id":"a","merchant_id":"m"}}'
    event = decode_event("topic", 0, 7, key, None, 123)
    assert event.tombstone is True
    assert event.op is None
    assert event.key == {"attempt_id": "a", "merchant_id": "m"}
    assert event.offset == 7


@pytest.mark.parametrize("op", ["r", "c", "u", "d"])
def test_every_operation_is_kept_as_is(op):
    event = decode_event("t", 0, 1, KEY, envelope(op, after={"amount": 5}), 9)
    assert event.op == op and event.tombstone is False


def test_the_raw_envelope_metadata_is_not_dropped():
    value = envelope("u", before={"amount": 1}, after={"amount": 2},
                     transaction={"id": "771:27011816", "total_order": 2, "data_collection_order": 2})
    event = decode_event("t", 3, 11, KEY, value, 42)
    assert event.before == {"amount": 1} and event.after == {"amount": 2}
    assert event.source["lsn"] == 27011816 and event.source["snapshot"] == "false"
    assert event.transaction == {"id": "771:27011816", "total_order": 2, "data_collection_order": 2}
    assert (event.topic, event.partition, event.offset, event.observed_ns) == ("t", 3, 11, 42)


def test_a_real_null_stays_null_and_is_not_replaced_by_the_previous_value():
    event = decode_event("t", 0, 1, KEY, envelope("u", before={"error_code": "E1"}, after={"error_code": None}), 1)
    assert event.after["error_code"] is None and event.before["error_code"] == "E1"


def test_a_bigint_beyond_2_to_the_53_is_not_rounded_through_a_float():
    big = 2**53 + 1
    event = decode_event("t", 0, 1, KEY, envelope("c", after={"amount": big}), 1)
    assert event.after["amount"] == big and isinstance(event.after["amount"], int)


def test_microsecond_timestamps_keep_every_digit():
    micros = 1793183093806123
    event = decode_event("t", 0, 1, KEY, envelope("c", after={"created_at": micros}), 1)
    assert event.after["created_at"] == micros


def test_non_business_messages_decode_without_an_operation():
    tx = json.dumps({"schema": None, "payload": {"status": "BEGIN", "id": "771:1", "event_count": None}}).encode()
    event = decode_event("tohaku.oltp.transaction", 0, 1, b'{"schema":null,"payload":{"id":"771:1"}}', tx, 1)
    assert event.op is None and event.tombstone is False and event.transaction["status"] == "BEGIN"


class FakeMessage:
    def __init__(self, offset, key=KEY, value=None, error=None):
        self._o, self._k, self._v, self._e = offset, key, value, error

    def error(self): return self._e
    def topic(self): return "t"
    def partition(self): return 0
    def offset(self): return self._o
    def key(self): return self._k
    def value(self): return self._v


class FakeConsumer:
    def __init__(self, messages):
        self.messages = list(messages)

    def poll(self, timeout):
        return self.messages.pop(0) if self.messages else None


def test_collect_events_stops_as_soon_as_the_predicate_holds():
    consumer = FakeConsumer([FakeMessage(i, value=envelope("c", after={"n": i})) for i in range(5)])
    events = collect_events(consumer, lambda evs: len(evs) >= 2, timeout_s=5)
    assert [e.offset for e in events] == [0, 1] and len(consumer.messages) == 3


def test_collect_events_skips_broker_errors_and_keeps_going():
    messages = [FakeMessage(0, error="boom"), FakeMessage(1, value=envelope("c", after={}))]
    assert len(collect_events(FakeConsumer(messages), lambda evs: len(evs) >= 1, timeout_s=5)) == 1


def test_a_timeout_reports_counts_and_keys_but_not_payloads():
    consumer = FakeConsumer([FakeMessage(0, value=envelope("c", after={"client_secret_canary": "LEAK-ME"}))])
    with pytest.raises(TimeoutError) as exc:
        collect_events(consumer, lambda evs: False, timeout_s=0.05)
    text = str(exc.value)
    assert "1 event" in text and "p1" in text and "LEAK-ME" not in text


def test_events_can_accumulate_into_a_caller_owned_list_even_on_timeout():
    seen = []
    consumer = FakeConsumer([FakeMessage(0, value=envelope("c", after={})), FakeMessage(1, value=envelope("c", after={}))])
    with pytest.raises(TimeoutError):
        collect_events(consumer, lambda evs: len(evs) >= 3, timeout_s=0.05, into=seen)
    assert [e.offset for e in seen] == [0, 1], "events read before the timeout must not be lost"


def test_events_can_be_filtered_so_a_huge_stream_is_not_kept_in_memory():
    messages = [FakeMessage(i, value=envelope("c", after={"n": i})) for i in range(6)]
    seen = []
    collect_events(FakeConsumer(messages), lambda evs: len(evs) >= 2, timeout_s=5, into=seen,
                   keep=lambda e: e.offset % 3 == 0)
    assert [e.offset for e in seen] == [0, 3]
