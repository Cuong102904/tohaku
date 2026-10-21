"""Avro decoding of Kafka messages whose schemas live in the registry (Confluent wire format)."""
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.serialization import MessageField, SerializationContext, SerializationError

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
        field = MessageField.KEY if is_key else MessageField.VALUE
        try:
            decoded = self._deserializer(data, SerializationContext(topic, field))
        except SchemaRegistryError as error:
            # Registry answered "no such schema" (4xx) versus failing to answer.
            if error.http_status_code is not None and 400 <= error.http_status_code < 500:
                raise CdcError(*_EVENT) from None
            raise CdcError("DEPENDENCY", "Schema registry unavailable") from None
        except (SerializationError, ValueError, TypeError, EOFError, KeyError, UnicodeError):
            raise CdcError(*_EVENT) from None
        except Exception:  # transport errors (connection refused, timeouts) from the registry client
            raise CdcError("DEPENDENCY", "Schema registry unavailable") from None
        if decoded is not None and not isinstance(decoded, dict):
            raise CdcError(*_EVENT)
        return decoded
