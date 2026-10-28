"""Connector status: Connect REST state plus Debezium metrics plus how far the slot has read."""

from __future__ import annotations

import dataclasses
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from urllib.parse import urlparse

import httpx

from tohaku_cdc.settings import CdcError, Settings
from tohaku_cdc.source import connect_source

JMX_PORT = 9404
_SAMPLE = re.compile(r"^([A-Za-z_:][A-Za-z0-9_:]*)(?:\{([^}]*)\})?\s+(\S+)\s*$")
_LABEL = re.compile(r'([A-Za-z_][A-Za-z0-9_]*)="([^"]*)"')


@dataclass(frozen=True)
class ConnectorStatus:
    connector_state: str
    task_states: tuple[str, ...]
    snapshot_running: bool | None
    stream_connected: bool | None
    source_lag_ms: float | None
    caught_up: bool | None
    reason: str | None


def lsn_to_int(text: str) -> int:
    """Turn PostgreSQL's 'hi/lo' hexadecimal LSN into a comparable number."""
    high, low = text.split("/")
    return (int(high, 16) << 32) | int(low, 16)


def parse_metrics(text: str) -> list[tuple[str, dict[str, str], float]]:
    samples = []
    for line in text.splitlines():
        match = _SAMPLE.match(line)
        if match and not line.startswith("#"):
            name, labels, value = match.groups()
            try:
                samples.append((name, dict(_LABEL.findall(labels or "")), float(value)))
            except ValueError:
                continue
    return samples


class SourceLsn:
    """Reads WAL positions from the source with the runtime login."""

    def __init__(self, settings: Settings, connect: Callable[..., object] = connect_source):
        self._settings, self._connect = settings, connect

    def _one(self, query: str, params=None):
        conn = self._connect(self._settings)
        try:
            row = conn.execute(query, params).fetchone()
        finally:
            conn.close()
        return row[0] if row else None

    def current_lsn(self) -> str | None:
        return self._one("SELECT pg_current_wal_lsn()::text")

    def confirmed_lsn(self) -> str | None:
        return self._one("SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = %s",
                         (self._settings.slot_name,))


def _metrics_url(connect_url: str) -> str:
    return f"{urlparse(connect_url).scheme}://{urlparse(connect_url).hostname}:{JMX_PORT}/metrics"


def _http_get(url: str) -> str:
    response = httpx.get(url, timeout=5)
    response.raise_for_status()
    return response.text


def _pick(samples, name: str, server: str) -> float | None:
    return next((value for n, labels, value in samples if n == name and labels.get("server") == server), None)


def read_status(
    settings: Settings,
    api,
    *,
    jmx_get: Callable[[str], str] | None = None,
    probe=None,
    target_lsn: str | None = None,
) -> ConnectorStatus:
    """Read-only. Anything that cannot be read stays None (unknown) and is never treated as healthy."""
    base = api.get_status(settings.connector_name)
    reasons: list[str] = []
    snapshot = stream = lag = None
    try:
        samples = parse_metrics((jmx_get or _http_get)(_metrics_url(settings.connect_url)))
        server = settings.topic_prefix
        snapshot_raw = _pick(samples, "tohaku_cdc_snapshot_running", server)
        stream_raw = _pick(samples, "tohaku_cdc_stream_connected", server)
        lag_raw = _pick(samples, "tohaku_cdc_source_lag_seconds", server)
        snapshot = None if snapshot_raw is None else bool(snapshot_raw)
        stream = None if stream_raw is None else bool(stream_raw)
        lag = None if lag_raw is None else lag_raw * 1000
        if snapshot is None or stream is None:
            reasons.append("metrics missing for the snapshot/streaming state")
    except (OSError, httpx.HTTPError):
        reasons.append("metrics endpoint unreadable")

    caught_up = None
    if target_lsn is not None and probe is not None:
        confirmed = probe.confirmed_lsn()
        caught_up = None if confirmed is None else lsn_to_int(confirmed) >= lsn_to_int(target_lsn)

    return dataclasses.replace(
        base, snapshot_running=snapshot, stream_connected=stream, source_lag_ms=lag,
        caught_up=caught_up, reason="; ".join(reasons) or None,
    )


def _not_ready(status: ConnectorStatus) -> list[str]:
    problems = []
    if status.connector_state != "RUNNING":
        problems.append(f"connector is {status.connector_state}")
    if not status.task_states or any(s != "RUNNING" for s in status.task_states):
        problems.append(f"tasks are {list(status.task_states) or 'absent'}")
    if status.snapshot_running is not False:
        problems.append("snapshot is running" if status.snapshot_running else "snapshot state unknown")
    if status.stream_connected is not True:
        problems.append("streaming is not connected" if status.stream_connected is False else "streaming state unknown")
    if status.caught_up is not True:
        problems.append(f"caught_up is {status.caught_up}")
    return problems


def wait_ready(
    settings: Settings,
    api,
    timeout_s: float = 300,
    *,
    jmx_get: Callable[[str], str] | None = None,
    probe=None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    interval_s: float = 2.0,
) -> ConnectorStatus:
    """Wait until the connector has read everything the source had when the wait began."""
    probe = probe or SourceLsn(settings)
    target = probe.current_lsn()
    if target is None:
        raise CdcError("SOURCE_UNREACHABLE", "Cannot read the source's current WAL position")
    deadline = clock() + timeout_s
    while True:
        try:
            status = read_status(settings, api, jmx_get=jmx_get, probe=probe, target_lsn=target)
        except CdcError as error:
            if error.code != "CONNECTOR_NOT_FOUND":
                raise
            # Connect can answer 404 for a moment after a connector is created.
            status, problems = None, [error.public_message]
        else:
            if "FAILED" in (status.connector_state, *status.task_states):
                raise CdcError("CONNECTOR_FAILED", "The connector or one of its tasks is FAILED; see the Connect logs")
            problems = _not_ready(status)
            if not problems:
                return status
        if clock() >= deadline:
            raise CdcError("READY_TIMEOUT", f"Not ready after {timeout_s:g}s: {'; '.join(problems)}")
        sleep(interval_s)
