"""Deployment files reference secrets by path or ${file:...}; no credential literal is tracked."""

from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[5]
SECRETS = REPO / ".secrets"
TEMPLATE = REPO / "pipelines" / "ingestion" / "iceberg-sink" / "connectors" / "cdc-oltp.json"
TRACKED = [
    REPO / "docker-compose.yml",
    REPO / "infra" / "services" / "kafka-connect" / "lake.compose.yml",
    REPO / "infra" / "services" / "kafka-connect" / "Dockerfile",
    REPO / "pipelines" / "orchestration" / "dagster" / "Dockerfile",
    REPO / "pipelines" / "orchestration" / "dagster" / "dbt_profiles" / "profiles.yml",
    TEMPLATE,
]
# Default credential of the RustFS image; must never appear in a tracked file.
KNOWN_DEFAULT = "rustfsadmin"


def _secret_values() -> list[str]:
    """Values (not keys) from the local secret files; empty when the directory is absent."""
    values = []
    if not SECRETS.is_dir():
        return values
    for path in SECRETS.iterdir():
        if not path.is_file():
            continue
        for line in path.read_text().splitlines():
            value = line.split("=", 1)[1] if "=" in line else line
            value = value.strip()
            if len(value) >= 8:
                values.append(value)
    return values


@pytest.mark.parametrize("path", TRACKED, ids=lambda p: p.name)
def test_known_default_credential_is_absent(path):
    assert path.is_file(), path
    assert KNOWN_DEFAULT not in path.read_text()


@pytest.mark.parametrize("path", TRACKED, ids=lambda p: p.name)
def test_no_local_secret_value_is_tracked(path):
    assert path.is_file(), path
    text = path.read_text()
    for value in _secret_values():
        # Never print the value: only the file name is reported.
        assert value not in text, f"a value from .secrets appears in {path.name}"


def test_sink_template_uses_file_placeholders_for_s3_keys():
    text = TEMPLATE.read_text()
    assert "${file:/run/secrets/iceberg-sink.properties:access-key}" in text
    assert "${file:/run/secrets/iceberg-sink.properties:secret-key}" in text
