"""Read live REST, core JMX and source LSN; RUNNING alone is never ready."""

import asyncio
import math
import time
from dataclasses import replace
from urllib.parse import urlsplit

import httpx
import psycopg
from prometheus_client.parser import text_string_to_metric_families
from psycopg.rows import dict_row

from .connect_api import remaining_time
from .settings import CdcError, read_password
from .source import connect_source


def lsn_value(value):
    try:
        high, low = value.split("/")
        return (int(high, 16) << 32) + int(low, 16)
    except (ValueError, AttributeError):
        raise CdcError("DEPENDENCY", "Source LSN unavailable") from None


async def _async_source_progress(settings, deadline):
    conn = None

    async def query():
        nonlocal conn
        conn = await psycopg.AsyncConnection.connect(
            host=settings.source_host,
            port=settings.source_port,
            dbname=settings.source_database,
            user=settings.source_user,
            password=read_password(settings.source_password_file),
            sslmode=settings.source_sslmode,
            row_factory=dict_row,
            autocommit=True,
        )
        cursor = await conn.execute(
            "SELECT pg_current_wal_lsn()::text AS target, confirmed_flush_lsn::text AS confirmed, active, wal_status FROM pg_replication_slots WHERE slot_name=%s AND database=current_database() AND plugin='pgoutput'",
            (settings.slot_name,),
        )
        return await cursor.fetchone()

    task = asyncio.create_task(query())
    try:
        done, _ = await asyncio.wait({task}, timeout=remaining_time(deadline, float("inf")))
        if not done:
            # Close before cancellation: psycopg otherwise spends another five
            # seconds cancelling an in-flight query, outside our readiness budget.
            if conn is not None:
                await conn.close()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            raise CdcError("TIMEOUT", "Connector readiness deadline exceeded")
        return task.result()
    finally:
        if not task.done():
            task.cancel()
        if conn is not None:
            await conn.close()


def _source_progress(settings, *, deadline=None):
    try:
        if deadline is not None:
            row = asyncio.run(_async_source_progress(settings, deadline))
        else:
            with connect_source(settings) as conn:
                row = conn.execute(
                    "SELECT pg_current_wal_lsn()::text AS target, confirmed_flush_lsn::text AS confirmed, active, wal_status FROM pg_replication_slots WHERE slot_name=%s AND database=current_database() AND plugin='pgoutput'",
                    (settings.slot_name,),
                ).fetchone()
        if not row:
            raise CdcError("DEPENDENCY", "Source replication slot unavailable")
        if row["wal_status"] == "lost":
            raise CdcError("WAL_LOST", "Source replication slot lost WAL")
        return row
    except psycopg.Error:
        raise CdcError("DEPENDENCY", "Source progress unavailable") from None


def _read_status(settings, api, target=None, *, deadline=None, missing_ok=False):
    remaining_time(deadline)
    status = api.get_status(settings.connector_name, deadline=deadline, missing_ok=missing_ok)
    remaining_time(deadline)
    if status.reason:
        return status
    try:
        # Core JMX HTTP endpoint exists without the monitoring profile.
        hostname = urlsplit(settings.connect_url).hostname
        host = f"[{hostname}]" if ":" in hostname else hostname
        url = f"http://{host}:9404/metrics"
        response = (
            api.client.get(url, timeout=10)
            if deadline is None
            else api.get_live_response(url, deadline=deadline)
        )
        remaining_time(deadline)
        response.raise_for_status()
        values = {}
        for family in text_string_to_metric_families(response.text):
            for sample in family.samples:
                if sample.labels.get("server") == settings.topic_prefix:
                    if sample.name in values:
                        raise ValueError("ambiguous metric")
                    values[sample.name] = sample.value
        snapshot = values["tohaku_cdc_snapshot_running"]
        connected = values["tohaku_cdc_stream_connected"]
        lag = values["tohaku_cdc_source_lag_seconds"] * 1000
        if snapshot not in (0, 1) or connected not in (0, 1) or not math.isfinite(lag) or lag < 0:
            raise ValueError()
        progress = (
            _source_progress(settings, deadline=deadline)
            if deadline is not None
            else _source_progress(settings)
        )
        remaining_time(deadline)
        caught = bool(
            progress["active"]
            and progress["confirmed"]
            and lsn_value(progress["confirmed"]) >= lsn_value(target or progress["target"])
        )
        ready = snapshot == 0 and connected == 1 and caught
        return replace(
            status,
            snapshot_running=bool(snapshot),
            stream_connected=bool(connected),
            source_lag_ms=lag,
            caught_up=caught,
            reason=None if ready else "Snapshot, stream or source progress is not ready",
        )
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        return replace(status, reason="Metrics or source progress unavailable")


def read_status(settings, api):
    return _read_status(settings, api)


def wait_ready(settings, api, timeout_s=300):
    if not math.isfinite(timeout_s) or timeout_s <= 0:
        raise CdcError("CONFIG", "Timeout must be positive")
    deadline = time.monotonic() + timeout_s
    target = _source_progress(settings, deadline=deadline)["target"]
    remaining_time(deadline)
    while True:
        status = _read_status(settings, api, target, deadline=deadline, missing_ok=True)
        remaining_time(deadline)
        if status.connector_state == "FAILED" or "FAILED" in status.task_states:
            raise CdcError("FAILED", "Connector task failed")
        if (
            status.reason is None
            and status.caught_up is True
            and status.snapshot_running is False
            and status.stream_connected is True
        ):
            return status
        if time.monotonic() >= deadline:
            raise CdcError("TIMEOUT", "Connector readiness deadline exceeded")
        time.sleep(min(1, max(0, deadline - time.monotonic())))
