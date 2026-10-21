"""Schema registry compatibility policy, over the Confluent-compatible and native Apicurio APIs.

All functions take an ``httpx.Client`` whose ``base_url`` is the registry root (``make_client``).
"""

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote
import httpx
from .settings import CdcError, CheckResult, Settings

REQUIRED_MODE = "FULL_TRANSITIVE"
_CCOMPAT = "/apis/ccompat/v7"
_NATIVE = "/apis/registry/v3"


def make_client(settings: Settings) -> httpx.Client:
    return httpx.Client(base_url=settings.registry_url, timeout=10)


def _request(client: httpx.Client, method: str, path: str, **kwargs) -> httpx.Response:
    try:
        return client.request(method, path, **kwargs)
    except httpx.HTTPError:
        raise CdcError("DEPENDENCY", "Schema registry unavailable") from None


def _level(response: httpx.Response) -> str:
    try:
        response.raise_for_status()
        return response.json()["compatibilityLevel"]
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        raise CdcError("DEPENDENCY", "Schema registry returned an unexpected answer") from None


def global_mode(client: httpx.Client) -> str:
    return _level(_request(client, "GET", _CCOMPAT + "/config"))


def ensure_global_mode(client: httpx.Client, mode: str = REQUIRED_MODE) -> None:
    if global_mode(client) == mode:
        return
    response = _request(client, "PUT", _CCOMPAT + "/config", json={"compatibility": mode})
    if response.status_code != 200 or global_mode(client) != mode:
        raise CdcError("DEPENDENCY", "Cannot set the registry compatibility mode")


def effective_mode(client: httpx.Client, subject: str) -> str:
    return _level(
        _request(
            client,
            "GET",
            f"{_CCOMPAT}/config/{quote(subject, safe='')}",
            params={"defaultToGlobal": "true"},
        )
    )


def set_subject_mode(client: httpx.Client, subject: str, mode: str) -> None:
    response = _request(
        client, "PUT", f"{_CCOMPAT}/config/{quote(subject, safe='')}", json={"compatibility": mode}
    )
    if response.status_code != 200:
        raise CdcError("DEPENDENCY", "Cannot set the subject compatibility mode")


def clear_subject_override(client: httpx.Client, subject: str) -> None:
    """Remove a per-subject mode. The Confluent-compatible DELETE answers 200 but removes nothing."""
    response = _request(
        client,
        "DELETE",
        f"{_NATIVE}/groups/default/artifacts/{quote(subject, safe='')}/rules/COMPATIBILITY",
    )
    if response.status_code not in (204, 404):  # 404: no override to remove
        raise CdcError("DEPENDENCY", "Cannot remove the subject compatibility override")


_SHARED_SUBJECTS = ("io.debezium.connector.postgresql.Source", "event.block")


def check_registry(client: httpx.Client, topic_prefix: str | None = None) -> CheckResult:
    """Registry answers and enforces FULL_TRANSITIVE: globally and, when a prefix is given, for every
    subject of that connector (a NONE override left behind by the runbook must keep preflight red)."""
    try:
        mode = global_mode(client)
        if mode != REQUIRED_MODE:
            return CheckResult(
                "REGISTRY", False, f"Compatibility mode is {mode}, expected {REQUIRED_MODE}"
            )
        if topic_prefix is not None:
            response = _request(client, "GET", _CCOMPAT + "/subjects")
            response.raise_for_status()
            subjects = [
                s
                for s in response.json()
                if s.startswith(topic_prefix + ".") or s in _SHARED_SUBJECTS
            ]
            weak = [s for s in subjects if effective_mode(client, s) != REQUIRED_MODE]
            if weak:
                return CheckResult(
                    "REGISTRY",
                    False,
                    f"Subject override weakens {REQUIRED_MODE}: {', '.join(weak[:5])}"
                    + (f" (+{len(weak) - 5} more)" if len(weak) > 5 else ""),
                )
    except (CdcError, httpx.HTTPError, ValueError, TypeError):
        return CheckResult("REGISTRY", False, "Schema registry does not answer")
    return CheckResult("REGISTRY", True, f"Compatibility mode {REQUIRED_MODE}")


def registry_stats(client: httpx.Client) -> tuple[int, int]:
    """(newest globalId, number of schema versions); globalId grows with every new version."""
    response = _request(
        client,
        "GET",
        _NATIVE + "/search/versions",
        params={"limit": 1, "orderby": "globalId", "order": "desc"},
    )
    try:
        response.raise_for_status()
        body = response.json()
        return (int(body["versions"][0]["globalId"]) if body["versions"] else 0, int(body["count"]))
    except (httpx.HTTPError, ValueError, KeyError, TypeError, IndexError):
        raise CdcError("DEPENDENCY", "Schema registry returned an unexpected answer") from None


def write_backup_meta(client: httpx.Client, path: Path) -> dict:
    max_id, versions = registry_stats(client)
    meta = {
        "max_id": max_id,
        "versions": versions,
        "taken_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    path.write_text(json.dumps(meta))
    return meta


def read_backup_meta(path: Path) -> dict:
    try:
        meta = json.loads(Path(path).read_text())
        int(meta["max_id"])
        return meta
    except (OSError, ValueError, KeyError, TypeError):
        raise CdcError("CONFIG", "Cannot read registry backup metadata") from None


def latest_backup_meta(directory: Path | str, project: str) -> dict | None:
    """Metadata of the newest backup of exactly this project (``<project>-<UTC time>.sql.meta.json``)."""
    pattern = re.compile(re.escape(project) + r"-\d{8}T\d{6}Z\.sql\.meta\.json")
    try:
        names = sorted(
            n for n in (p.name for p in Path(directory).iterdir()) if pattern.fullmatch(n)
        )
    except OSError:
        return None
    return read_backup_meta(Path(directory) / names[-1]) if names else None


def backup_is_stale(client: httpx.Client, meta_path: Path) -> bool:
    """True when the registry holds a version newer than the backup: restoring it would lose schemas."""
    return registry_stats(client)[0] > int(read_backup_meta(meta_path)["max_id"])


def missing_schema_ids(client: httpx.Client, ids) -> list[int]:
    """Wire-format ids (contentId) that the registry cannot serve."""
    missing = []
    for schema_id in sorted(ids):
        status = _request(client, "GET", f"{_CCOMPAT}/schemas/ids/{int(schema_id)}").status_code
        if status == 404:
            missing.append(schema_id)
        elif status != 200:
            raise CdcError("DEPENDENCY", "Schema registry returned an unexpected answer")
    return missing
