"""Schema registry compatibility policy, over the Confluent-compatible and native Apicurio APIs.

All functions take an ``httpx.Client`` whose ``base_url`` is the registry root (``make_client``).
"""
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
    return _level(_request(client, "GET", f"{_CCOMPAT}/config/{quote(subject, safe='')}",
                           params={"defaultToGlobal": "true"}))


def set_subject_mode(client: httpx.Client, subject: str, mode: str) -> None:
    response = _request(client, "PUT", f"{_CCOMPAT}/config/{quote(subject, safe='')}", json={"compatibility": mode})
    if response.status_code != 200:
        raise CdcError("DEPENDENCY", "Cannot set the subject compatibility mode")


def clear_subject_override(client: httpx.Client, subject: str) -> None:
    """Remove a per-subject mode. The Confluent-compatible DELETE answers 200 but removes nothing."""
    response = _request(client, "DELETE",
                        f"{_NATIVE}/groups/default/artifacts/{quote(subject, safe='')}/rules/COMPATIBILITY")
    if response.status_code not in (204, 404):   # 404: no override to remove
        raise CdcError("DEPENDENCY", "Cannot remove the subject compatibility override")


def check_registry(client: httpx.Client) -> CheckResult:
    try:
        mode = global_mode(client)
    except CdcError:
        return CheckResult("REGISTRY", False, "Schema registry does not answer")
    if mode != REQUIRED_MODE:
        return CheckResult("REGISTRY", False, f"Compatibility mode is {mode}, expected {REQUIRED_MODE}")
    return CheckResult("REGISTRY", True, f"Compatibility mode {REQUIRED_MODE}")
