"""Decode Debezium messages from Kafka. Nothing here joins, merges or removes duplicates."""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal


@dataclass(frozen=True)
class Event:
    topic: str
    partition: int
    offset: int
    key: dict | None
    op: str | None
    before: dict | None
    after: dict | None
    source: dict
    transaction: dict | None
    observed_ns: int
    tombstone: bool


def _payload(raw: bytes | None) -> dict | None:
    """The 'payload' of a JSON-with-schema message. Integers stay exact; decimals are not floats."""
    if raw is None:
        return None
    return json.loads(raw, parse_float=Decimal).get("payload")


def decode_event(
    topic: str, partition: int, offset: int,
    key_bytes: bytes | None, value_bytes: bytes | None, observed_ns: int,
) -> Event:
    key = _payload(key_bytes)
    value = _payload(value_bytes)
    if value is None:  # a Kafka null after a delete, not a delete envelope
        return Event(topic, partition, offset, key, None, None, None, {}, None, observed_ns, True)
    # Data events carry their transaction info inside 'transaction'; BEGIN/END markers are the payload.
    transaction = value.get("transaction") if "op" in value else (value if "status" in value else None)
    return Event(
        topic, partition, offset, key, value.get("op"), value.get("before"), value.get("after"),
        value.get("source") or {}, transaction, observed_ns, False,
    )


def collect_events(
    consumer, predicate: Callable[[list[Event]], bool], timeout_s: float, *,
    into: list[Event] | None = None, keep: Callable[[Event], bool] | None = None,
) -> list[Event]:
    """Poll until `predicate(events)` holds. On timeout say how many events and which keys, not what they held.

    Pass `into` to accumulate in a list the caller owns, so events read before a timeout are kept.
    Pass `keep` to retain only the events that matter when the stream is large.
    """
    events: list[Event] = [] if into is None else into
    deadline = time.monotonic() + timeout_s
    while True:
        if predicate(events):
            return events
        if time.monotonic() >= deadline:
            keys = sorted({json.dumps(e.key, sort_keys=True) for e in events if e.key})[:5]
            raise TimeoutError(f"Timed out after {timeout_s:g}s with {len(events)} event(s); keys seen: {keys}")
        message = consumer.poll(0.2)
        if message is None or message.error():
            continue
        event = decode_event(message.topic(), message.partition(), message.offset(),
                             message.key(), message.value(), time.time_ns())
        if keep is None or keep(event):
            events.append(event)
