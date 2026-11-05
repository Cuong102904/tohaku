"""Schema registry access over the Apicurio Confluent-compatible API (ccompat v7)."""

import json
from urllib.parse import quote

import httpx

from .settings import Settings

_CCOMPAT = "/apis/ccompat/v7"
_JSON = {"Content-Type": "application/vnd.schemaregistry.v1+json"}


def _base(registry_url: str | None) -> str:
    return (registry_url or Settings.from_env().registry_url).rstrip("/") + _CCOMPAT


def fetch_latest(subject: str, registry_url: str | None = None) -> dict:
    """The full ccompat answer (subject, version, id, schema string, references) of the latest version."""
    response = httpx.get(
        f"{_base(registry_url)}/subjects/{quote(subject, safe='')}/versions/latest", timeout=10
    )
    response.raise_for_status()
    return response.json()


def fetch_schema(subject: str, registry_url: str | None = None) -> dict:
    """The latest Avro schema of a subject, as a dict."""
    return json.loads(fetch_latest(subject, registry_url)["schema"])


def register_schema(
    subject: str,
    schema: dict,
    references: list[dict] | None = None,
    registry_url: str | None = None,
) -> int:
    """Register an Avro schema under a subject and return its id (Apicurio: the contentId)."""
    body: dict = {"schemaType": "AVRO", "schema": json.dumps(schema)}
    if references:
        body["references"] = references
    response = httpx.post(
        f"{_base(registry_url)}/subjects/{quote(subject, safe='')}/versions",
        json=body,
        headers=_JSON,
        timeout=10,
    )
    response.raise_for_status()
    return int(response.json()["id"])


def delete_subject(subject: str, registry_url: str | None = None) -> None:
    """Soft then permanent delete; a missing subject is not an error."""
    url = f"{_base(registry_url)}/subjects/{quote(subject, safe='')}"
    for params in ({}, {"permanent": "true"}):
        response = httpx.delete(url, params=params, timeout=10)
        if response.status_code not in (200, 404):
            response.raise_for_status()


def diff_schema(fixture: dict, registry: dict) -> list[str]:
    """Names of fields the registry schema has and the fixture does not (new columns)."""
    known = {field["name"] for field in fixture.get("fields", [])}
    return [field["name"] for field in registry.get("fields", []) if field["name"] not in known]
