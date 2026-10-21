import io

import fastavro
import pytest

from tohaku_cdc.avro import AvroDecoder
from tohaku_cdc.settings import CdcError

SCHEMA = {"type": "record", "name": "Key", "fields": [{"name": "attempt_id", "type": "string"}]}
SECRET = b"SYNTHETIC_CANARY_bytes"


def wire(schema_id: int, record: dict, schema=SCHEMA) -> bytes:
    out = io.BytesIO()
    out.write(b"\0" + schema_id.to_bytes(4, "big"))
    fastavro.schemaless_writer(out, fastavro.parse_schema(schema), record)
    return out.getvalue()


class FakeClient:
    """Registry stand-in answering get_schema(id) like confluent's SchemaRegistryClient."""

    def __init__(self, schemas=None, error=None):
        self.schemas, self.error = schemas or {}, error

    def get_schema(self, schema_id, *args, **kwargs):
        if self.error:
            raise self.error
        import json

        from confluent_kafka.schema_registry import Schema

        if schema_id not in self.schemas:
            from confluent_kafka.schema_registry.error import SchemaRegistryError

            raise SchemaRegistryError(404, 40403, "Schema not found")
        return Schema(json.dumps(self.schemas[schema_id]), "AVRO")


def decoder(**kw):
    return AvroDecoder("http://registry:8080", client=FakeClient(**kw))


def test_decodes_wire_format():
    assert decoder(schemas={7: SCHEMA}).decode("t", wire(7, {"attempt_id": "a"}), is_key=True) == {
        "attempt_id": "a"
    }


def test_none_returns_none():
    assert decoder().decode("t", None, is_key=False) is None


@pytest.mark.parametrize("data", [b"", b"\x01\x00\x00\x00\x07abc", SECRET])
def test_missing_magic_byte_is_event_error(data):
    with pytest.raises(CdcError) as error:
        decoder(schemas={7: SCHEMA}).decode("t", data, is_key=True)
    assert error.value.code == "EVENT" and "SYNTHETIC" not in error.value.public_message


def test_unknown_schema_id_is_event_error():
    with pytest.raises(CdcError) as error:
        decoder().decode("t", wire(99, {"attempt_id": "a"}), is_key=True)
    assert error.value.code == "EVENT"


def test_corrupt_avro_is_event_error():
    with pytest.raises(CdcError) as error:
        decoder(schemas={7: SCHEMA}).decode("t", b"\0\0\0\0\x07" + SECRET, is_key=False)
    assert error.value.code == "EVENT" and "SYNTHETIC" not in error.value.public_message


@pytest.mark.parametrize("junk", [b"", b"\xff\xff\xff", SECRET, b"\x7f" + SECRET])
def test_any_undecodable_body_is_an_event_error_not_a_dependency_error(junk):
    # fastavro raises IndexError, struct errors and others for corrupt bodies; none of them is a registry problem.
    with pytest.raises(CdcError) as error:
        decoder(schemas={7: SCHEMA}).decode("t", b"\0\0\0\0\x07" + junk, is_key=False)
    assert error.value.code == "EVENT" and "SYNTHETIC" not in error.value.public_message


def test_registry_unreachable_is_dependency_error():
    with pytest.raises(CdcError) as error:
        decoder(error=ConnectionError("refused http://registry:8080")).decode(
            "t", wire(7, {"attempt_id": "a"}), is_key=True
        )
    assert error.value.code == "DEPENDENCY" and "registry:8080" not in error.value.public_message


def test_wire_schema_id_reads_the_five_byte_header():
    from tohaku_cdc.avro import wire_schema_id

    assert wire_schema_id(b"\0\0\0\x01\x2cpayload") == 300
    assert wire_schema_id(None) is None and wire_schema_id(b"") is None
    assert wire_schema_id(b"\x01\0\0\0\x07x") is None and wire_schema_id(b"\0\0\0") is None


@pytest.mark.parametrize(
    "status,code",
    [
        (404, "EVENT"),
        (401, "DEPENDENCY"),
        (403, "DEPENDENCY"),
        (429, "DEPENDENCY"),
        (500, "DEPENDENCY"),
    ],
)
def test_registry_http_status_decides_event_or_dependency(status, code):
    from confluent_kafka.schema_registry.error import SchemaRegistryError

    class Failing(FakeClient):
        def get_schema(self, *args, **kwargs):
            raise SchemaRegistryError(status, status * 100, "answer")

    with pytest.raises(CdcError) as error:
        AvroDecoder("http://registry:8080", client=Failing()).decode(
            "t", wire(7, {"attempt_id": "a"}), is_key=True
        )
    assert error.value.code == code
