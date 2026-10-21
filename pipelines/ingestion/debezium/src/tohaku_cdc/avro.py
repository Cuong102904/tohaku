"""Avro decoding of Kafka messages whose schemas live in the registry (Confluent wire format)."""

import httpx
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.serialization import MessageField, SerializationContext

from .settings import CdcError

_EVENT = ("EVENT", "Invalid Kafka event envelope")


class AvroDecoder:
    """Decodes key/value bytes to plain dicts; the client caches schemas by id."""

    def __init__(self, registry_url: str, client=None) -> None:
        ccompat = registry_url.rstrip("/") + "/apis/ccompat/v7"
        self._deserializer = AvroDeserializer(client or SchemaRegistryClient({"url": ccompat}))

    def decode(self, topic: str, data: bytes | None, *, is_key: bool) -> dict | None:
        if data is None:
            return None
        if wire_schema_id(data) is None:
            # Magic byte 0 only: the deserializer also accepts other header formats (GUID lookups).
            raise CdcError(*_EVENT)
        field = MessageField.KEY if is_key else MessageField.VALUE
        try:
            decoded = self._deserializer(data, SerializationContext(topic, field))
        except SchemaRegistryError as error:
            # Only "no such schema" (404) is a bad message; auth, throttling and server errors are the registry's.
            if error.http_status_code == 404:
                raise CdcError(*_EVENT) from None
            raise CdcError("DEPENDENCY", "Schema registry unavailable") from None
        except (
            OSError,
            httpx.HTTPError,
        ):  # connection refused, timeouts: the registry did not answer
            raise CdcError("DEPENDENCY", "Schema registry unavailable") from None
        except (
            Exception
        ):  # corrupt or foreign bytes surface as many types (IndexError, struct.error, ...)
            raise CdcError(*_EVENT) from None
        if decoded is not None and not isinstance(decoded, dict):
            raise CdcError(*_EVENT)
        return decoded


def wire_schema_id(data: bytes | None) -> int | None:
    """Schema id from the 5-byte Confluent header (magic byte 0 + big-endian id), else None."""
    if not data or len(data) < 5 or data[0] != 0:
        return None
    return int.from_bytes(data[1:5], "big")


def read_raw_messages(bootstrap: str, topics: list[str], timeout_s: float = 600):
    """Yield (topic, key bytes, value bytes) of every committed message up to each high watermark."""
    import time
    import uuid

    from confluent_kafka import Consumer, KafkaException, TopicPartition

    from .events import consumer_config

    consumer = Consumer(consumer_config(bootstrap, "tohaku-raw-read-" + uuid.uuid4().hex))
    deadline = time.monotonic() + timeout_s
    try:
        known = consumer.list_topics(timeout=10).topics
        for topic in (t for t in topics if t in known):
            ends = {}
            for partition in known[topic].partitions:
                low, high = consumer.get_watermark_offsets(
                    TopicPartition(topic, partition), timeout=10
                )
                if high > low:
                    ends[partition] = high
            assigned = [TopicPartition(topic, p, 0) for p in ends]
            if not assigned:
                continue
            consumer.assign(assigned)
            while any(tp.offset < ends[tp.partition] for tp in consumer.position(assigned)):
                if time.monotonic() > deadline:
                    raise CdcError("TIMEOUT", "Kafka topic not read to its end in time")
                for message in consumer.consume(10000, 1.0):
                    if message.error():
                        raise CdcError("DEPENDENCY", "Kafka message error")
                    yield topic, message.key(), message.value()
    except KafkaException:
        raise CdcError("DEPENDENCY", "Kafka read failed") from None
    finally:
        consumer.close()


def scan_schema_ids(bootstrap: str, topics: list[str], timeout_s: float = 600) -> set[int]:
    """Every schema id used by any key or value of the given topics."""
    ids: set[int] = set()
    for _, key, value in read_raw_messages(bootstrap, topics, timeout_s):
        ids.update(i for i in (wire_schema_id(key), wire_schema_id(value)) if i is not None)
    return ids
