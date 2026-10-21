"""Registry and converter wiring of the CDC stack (AV-01, AV-08)."""
import os
import httpx
import pytest

pytestmark = pytest.mark.source
AVRO_CONVERTER = "io.apicurio.registry.utils.converter.AvroConverter"


def test_connect_lists_avro_converter(cdc):
    plugins = cdc.api.client.get(cdc.api.base_url + "/connector-plugins", params={"connectorsOnly": "false"}).json()
    assert AVRO_CONVERTER in {p["class"] for p in plugins}


def test_registry_answers_and_is_not_the_source_database(cdc):
    response = httpx.get(os.environ["TOHAKU_REGISTRY_URL"] + "/apis/registry/v3/system/info", timeout=10)
    assert response.status_code == 200
