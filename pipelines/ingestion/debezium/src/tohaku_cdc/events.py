"""Avro envelope decoding and bounded, committed Kafka consumption."""

import time
from collections.abc import Callable

from confluent_kafka import Consumer, KafkaException

from .settings import CdcError, Event


def consumer_config(bootstrap: str, group_id: str) -> dict:
    return {
        "bootstrap.servers": bootstrap,
        "group.id": group_id,
        "isolation.level": "read_committed",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    }


def decode_event(
    topic: str,
    partition: int,
    offset: int,
    key_bytes: bytes | None,
    value_bytes: bytes | None,
    observed_ns: int,
    decoder,
) -> Event:
    try:
        raw_key = decoder.decode(topic, key_bytes, is_key=True)
        key = raw_key if raw_key is not None else {}
        raw_value = decoder.decode(topic, value_bytes, is_key=False)
        payload = {} if value_bytes is None else raw_value
        if not isinstance(key, dict) or not isinstance(payload, dict):
            raise ValueError()
        if value_bytes is not None and payload.get("op") not in {"r", "c", "u", "d"}:
            raise ValueError()
        for name in ("before", "after", "source", "transaction"):
            if payload.get(name) is not None and not isinstance(payload[name], dict):
                raise ValueError()
        return Event(
            topic,
            partition,
            offset,
            key,
            payload.get("op"),
            payload.get("before"),
            payload.get("after"),
            payload.get("source") or {},
            payload.get("transaction"),
            observed_ns,
            value_bytes is None,
            raw_key,
            raw_value,
        )
    except (ValueError, TypeError, KeyError, UnicodeError):
        raise CdcError("EVENT", "Invalid Kafka event envelope") from None


def collect_events(
    consumer: Consumer, predicate: Callable[[list[Event]], bool], timeout_s: float, decoder
) -> list[Event]:
    events = []
    deadline = time.monotonic() + timeout_s
    while not predicate(events):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise CdcError("TIMEOUT", f"Kafka predicate timed out after {len(events)} events")
        try:
            message = consumer.poll(min(remaining, 0.5))
        except KafkaException:
            raise CdcError("DEPENDENCY", "Kafka poll failed") from None
        if message is None:
            continue
        if message.error():
            raise CdcError("DEPENDENCY", "Kafka message error")
        events.append(
            decode_event(
                message.topic(),
                message.partition(),
                message.offset(),
                message.key(),
                message.value(),
                time.time_ns(),
                decoder,
            )
        )
    return events
