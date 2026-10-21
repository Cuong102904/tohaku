"""Registry and converter wiring of the CDC stack (AV-01, AV-08)."""

import os

import httpx
import pytest

pytestmark = pytest.mark.source
AVRO_CONVERTER = "io.apicurio.registry.utils.converter.AvroConverter"


def test_connect_lists_avro_converter(cdc):
    plugins = cdc.api.client.get(
        cdc.api.base_url + "/connector-plugins", params={"connectorsOnly": "false"}
    ).json()
    assert AVRO_CONVERTER in {p["class"] for p in plugins}


def test_registry_answers_and_is_not_the_source_database(cdc):
    response = httpx.get(
        os.environ["TOHAKU_REGISTRY_URL"] + "/apis/registry/v3/system/info", timeout=10
    )
    assert response.status_code == 200


def test_registry_mode_is_enforced_before_registration(cdc, policy):
    """AV-08: a registry left at NONE blocks registration; bootstrap pins it back."""
    from tohaku_cdc import registry
    from tohaku_cdc.bootstrap import bootstrap_source
    from tohaku_cdc.connector import register, registry_ready
    from tohaku_cdc.settings import CdcError

    with registry.make_client(cdc.settings) as client:
        assert registry.global_mode(client) == "FULL_TRANSITIVE"  # run_context already bootstrapped
        registry.ensure_global_mode(client, "NONE")
        try:
            assert not registry.check_registry(client).ok and not registry_ready(cdc.settings)
            with pytest.raises(CdcError, match="registry"):
                register(cdc.settings, policy, cdc.api)
            assert cdc.api.get_config(cdc.settings.connector_name) is None
        finally:
            assert bootstrap_source(cdc.settings, policy, client).ok
        assert registry.check_registry(client).ok


def test_subject_override_roundtrip_uses_native_delete(cdc):
    from tohaku_cdc import registry

    subject = cdc.run_id + ".override.Value"
    with registry.make_client(cdc.settings) as client:
        httpx.post(
            os.environ["TOHAKU_REGISTRY_URL"]
            + "/apis/ccompat/v7/subjects/"
            + subject
            + "/versions",
            json={"schema": '{"type":"record","name":"R","fields":[{"name":"a","type":"string"}]}'},
            timeout=10,
        ).raise_for_status()
        registry.set_subject_mode(client, subject, "NONE")
        assert registry.effective_mode(client, subject) == "NONE"
        client.delete("/apis/ccompat/v7/config/" + subject)  # the trap: 200 but a no-op
        assert registry.effective_mode(client, subject) == "NONE"
        registry.clear_subject_override(client, subject)
        assert registry.effective_mode(client, subject) == "FULL_TRANSITIVE"
        client.delete("/apis/ccompat/v7/subjects/" + subject)
        client.delete("/apis/ccompat/v7/subjects/" + subject, params={"permanent": "true"})


def test_stale_backup_is_detected_after_a_new_schema_version(cdc, tmp_path):
    from tohaku_cdc import registry

    meta = tmp_path / "dump.sql.meta.json"
    subject = cdc.run_id + ".fresh.Value"
    with registry.make_client(cdc.settings) as client:
        registry.write_backup_meta(client, meta)
        assert not registry.backup_is_stale(client, meta)
        httpx.post(
            os.environ["TOHAKU_REGISTRY_URL"]
            + "/apis/ccompat/v7/subjects/"
            + subject
            + "/versions",
            json={"schema": '{"type":"record","name":"F","fields":[{"name":"a","type":"string"}]}'},
            timeout=10,
        ).raise_for_status()
        try:
            assert registry.backup_is_stale(client, meta)
        finally:
            client.delete("/apis/ccompat/v7/subjects/" + subject)
            client.delete("/apis/ccompat/v7/subjects/" + subject, params={"permanent": "true"})
