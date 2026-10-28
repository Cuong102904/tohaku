"""Settings, shared error type and secret-file handling for the CDC tooling."""

from __future__ import annotations

import ipaddress
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

_IDENTIFIER = re.compile(r"^[a-z0-9_]{1,63}$")
_RUN_ID = re.compile(r"^[a-z0-9_]{1,24}$")


class CdcError(Exception):
    """An expected failure whose message is safe to show: it never carries secrets."""

    def __init__(self, code: str, public_message: str) -> None:
        super().__init__(f"{code}: {public_message}")
        self.code = code
        self.public_message = public_message


@dataclass(frozen=True)
class CheckResult:
    code: str
    ok: bool
    message: str


@dataclass(frozen=True)
class Settings:
    source_host: str
    source_port: int
    source_database: str
    source_user: str
    source_password_file: Path
    source_sslmode: str
    admin_user: str | None
    admin_password_file: Path | None
    connect_url: str
    kafka_bootstrap: str
    connector_name: str
    slot_name: str
    publication_name: str
    topic_prefix: str
    test_run_id: str | None


def _get(env: Mapping[str, str], name: str) -> str | None:
    """Return a variable's value; an empty string counts as unset."""
    return env.get(name) or None


def _required(env: Mapping[str, str], name: str) -> str:
    value = _get(env, name)
    if value is None:
        raise CdcError("CONFIG_MISSING", f"{name} is required")
    return value


def _is_loopback(host: str) -> bool:
    host = host.strip().strip("[]").lower()
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _port(raw: str) -> int:
    try:
        port = int(raw)
    except ValueError:
        port = 0
    if not 1 <= port <= 65535:
        raise CdcError("CONFIG_INVALID", "TOHAKU_SOURCE_PORT must be an integer from 1 to 65535")
    return port


def _identifier(env: Mapping[str, str], name: str, default: str) -> str:
    value = _get(env, name) or default
    if not _IDENTIFIER.match(value):
        raise CdcError("CONFIG_INVALID", f"{name} must match [a-z0-9_]{{1,63}}")
    return value


def load_settings(env: Mapping[str, str]) -> Settings:
    host = _required(env, "TOHAKU_SOURCE_HOST")
    if _is_loopback(host):
        raise CdcError(
            "CONFIG_INVALID",
            "TOHAKU_SOURCE_HOST must not be a loopback address: inside a container it points "
            "to the container itself. Use the source container's DNS name on the shared network.",
        )
    admin_file = _get(env, "TOHAKU_ADMIN_PASSWORD_FILE")
    return Settings(
        source_host=host,
        source_port=_port(_get(env, "TOHAKU_SOURCE_PORT") or "5432"),
        source_database=_required(env, "TOHAKU_SOURCE_DATABASE"),
        source_user=_required(env, "TOHAKU_SOURCE_USER"),
        source_password_file=Path(_required(env, "TOHAKU_SOURCE_PASSWORD_FILE")),
        source_sslmode=_get(env, "TOHAKU_SOURCE_SSLMODE") or "disable",
        admin_user=_get(env, "TOHAKU_ADMIN_USER"),
        admin_password_file=Path(admin_file) if admin_file else None,
        connect_url=_get(env, "TOHAKU_CONNECT_URL") or "http://connect:8083",
        kafka_bootstrap=_get(env, "TOHAKU_KAFKA_BOOTSTRAP") or "kafka:9092",
        connector_name=_get(env, "TOHAKU_CONNECTOR_NAME") or "tohaku-payments-cdc",
        slot_name=_identifier(env, "TOHAKU_SLOT_NAME", "tohaku_payments_cdc"),
        publication_name=_identifier(env, "TOHAKU_PUBLICATION_NAME", "tohaku_payments_pub"),
        topic_prefix=_get(env, "TOHAKU_TOPIC_PREFIX") or "tohaku.oltp",
        test_run_id=_get(env, "TOHAKU_TEST_RUN_ID"),
    )


def read_secret(path: Path) -> str:
    """Read a one-line secret file, dropping one trailing newline and nothing else."""
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        raise CdcError("CONFIG_INVALID", f"Cannot read secret file {path}") from None
    if text.endswith("\n"):
        text = text[:-1]
    if not text:
        raise CdcError("CONFIG_INVALID", f"Secret file {path} is empty")
    return text


def _in_namespace(value: str, run_id: str) -> bool:
    """True when run_id appears in value as a whole token, not inside another word."""
    return re.search(rf"(?<![a-z0-9]){re.escape(run_id)}(?![a-z0-9])", value) is not None


def assert_test_target(settings: Settings, run_id: str) -> None:
    """Refuse to continue unless every mutable target belongs to this test run."""
    if not _RUN_ID.match(run_id):
        raise CdcError("UNSAFE_TARGET", "Run id must match [a-z0-9_]{1,24}")
    if settings.test_run_id != run_id:
        raise CdcError("UNSAFE_TARGET", "TOHAKU_TEST_RUN_ID does not match the run id")
    if not settings.source_database.endswith("_test"):
        raise CdcError("UNSAFE_TARGET", "Source database name must end with _test")
    owned = {
        "slot_name": settings.slot_name,
        "publication_name": settings.publication_name,
        "connector_name": settings.connector_name,
        "topic_prefix": settings.topic_prefix,
    }
    for label, value in owned.items():
        if not _in_namespace(value, run_id):
            raise CdcError("UNSAFE_TARGET", f"{label} is outside the namespace of run {run_id}")
