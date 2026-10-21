"""Validated local CDC configuration and shared result types."""

import ipaddress
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path


class CdcError(Exception):
    def __init__(self, code: str, public_message: str):
        self.code = code
        self.public_message = public_message
        super().__init__(public_message)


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
    source_sslmode: str = "disable"
    admin_user: str | None = None
    admin_password_file: Path | None = None
    connect_url: str = "http://connect:8083"
    kafka_bootstrap: str = "kafka:9092"
    connector_name: str = "tohaku-payments-cdc"
    slot_name: str = "tohaku_payments_cdc"
    publication_name: str = "tohaku_payments_pub"
    topic_prefix: str = "tohaku.oltp"
    test_run_id: str | None = None
    registry_url: str = "http://registry:8080"

    @property
    def ccompat_url(self) -> str:
        return self.registry_url.rstrip("/") + "/apis/ccompat/v7"


@dataclass(frozen=True)
class SourceReport:
    checks: tuple[CheckResult, ...]
    server_version_num: int
    current_lsn: str | None
    ok: bool


@dataclass(frozen=True)
class ConnectorStatus:
    connector_state: str
    task_states: tuple[str, ...]
    snapshot_running: bool | None
    stream_connected: bool | None
    source_lag_ms: float | None
    caught_up: bool | None
    reason: str | None


@dataclass(frozen=True)
class StatusSettings:
    connect_url: str
    connector_name: str
    registry_url: str | None = None
    backup_dir: str | None = None
    backup_project: str = "tohaku-cdc"


@dataclass(frozen=True)
class Event:
    topic: str
    partition: int
    offset: int
    key: dict
    op: str | None
    before: dict | None
    after: dict | None
    source: dict
    transaction: dict | None
    observed_ns: int
    tombstone: bool
    raw_key: dict | None = field(default=None, repr=False)
    raw_value: dict | None = field(default=None, repr=False)


def read_password(path: Path) -> str:
    try:
        value = path.read_bytes().decode("utf-8")
    except (OSError, UnicodeError):
        raise CdcError("CONFIG", "Cannot read password file") from None
    if value.endswith("\r\n"):
        value = value[:-2]
    elif value.endswith("\n"):
        value = value[:-1]
    if not value or "\n" in value or "\r" in value:
        raise CdcError("CONFIG", "Password file must contain one nonempty line")
    return value


def load_settings(env: Mapping[str, str], *, validate_password: bool = True) -> Settings:
    def required(name):
        value = env.get("TOHAKU_" + name, "")
        if not value.strip():
            raise CdcError("CONFIG", "Missing TOHAKU_" + name)
        return value

    host = required("SOURCE_HOST")
    normalized = host.lower().rstrip(".").strip("[]")
    loopback = normalized == "localhost" or normalized.endswith(".localhost")
    try:
        address = ipaddress.ip_address(normalized)
        loopback |= address.is_loopback or address.is_unspecified
        if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped:
            loopback |= address.ipv4_mapped.is_loopback
    except ValueError:
        pass
    if loopback or host != host.strip() or "/" in host or "@" in host:
        raise CdcError("CONFIG", "Source host must be reachable from Connect")
    try:
        port = int(env.get("TOHAKU_SOURCE_PORT", "5432"))
    except ValueError:
        raise CdcError("CONFIG", "Invalid source port") from None
    if not 1 <= port <= 65535:
        raise CdcError("CONFIG", "Invalid source port")
    password = Path(required("SOURCE_PASSWORD_FILE"))
    if validate_password:
        read_password(password)
    optional = {}
    for name in (
        "source_sslmode",
        "connect_url",
        "kafka_bootstrap",
        "connector_name",
        "slot_name",
        "publication_name",
        "topic_prefix",
        "test_run_id",
        "admin_user",
        "registry_url",
    ):
        if env.get("TOHAKU_" + name.upper(), "").strip():
            optional[name] = required(name.upper())
    if env.get("TOHAKU_ADMIN_PASSWORD_FILE", "").strip():
        optional["admin_password_file"] = Path(env["TOHAKU_ADMIN_PASSWORD_FILE"])
        if validate_password:
            read_password(optional["admin_password_file"])
    settings = Settings(
        host, port, required("SOURCE_DATABASE"), required("SOURCE_USER"), password, **optional
    )
    for value in (settings.slot_name, settings.publication_name):
        if not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", value):
            raise CdcError("CONFIG", "Invalid slot or publication name")
    if settings.source_sslmode not in {
        "disable",
        "allow",
        "prefer",
        "require",
        "verify-ca",
        "verify-full",
    }:
        raise CdcError("CONFIG", "Invalid source sslmode")
    if bool(settings.admin_user) != bool(settings.admin_password_file):
        raise CdcError("CONFIG", "Admin user and password file must be provided together")
    return settings


def assert_test_target(settings: Settings, run_id: str) -> None:
    if not re.fullmatch(r"[a-z0-9_]+", run_id) or settings.test_run_id != run_id:
        raise CdcError("OWNERSHIP", "Invalid or mismatched test run ID")
    expected = (
        "tohaku-payments-cdc-" + run_id,
        "tohaku_payments_cdc_" + run_id,
        "tohaku_payments_pub_" + run_id,
        "tohaku.oltp." + run_id,
    )
    actual = (
        settings.connector_name,
        settings.slot_name,
        settings.publication_name,
        settings.topic_prefix,
    )
    if not settings.source_database.endswith("_test") or actual != expected:
        raise CdcError(
            "OWNERSHIP", "Test requires a _test database and resources belonging to this run"
        )
