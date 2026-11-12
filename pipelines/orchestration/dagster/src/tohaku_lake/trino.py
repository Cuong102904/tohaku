"""Trino client (catalog iceberg, no authentication on the host endpoint)."""

from urllib.parse import urlparse

import trino.dbapi

from .settings import Settings

_USER = "tohaku-lake"


DEFAULT_MAX_RUN_TIME = "30m"
_UNIT_SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86400}


def _seconds(duration: str) -> int:
    """Seconds of a Trino duration with a whole number and one unit (``30m``, ``2h``)."""
    if len(duration) < 2 or duration[-1] not in _UNIT_SECONDS or not duration[:-1].isdigit():
        raise ValueError(f"duration must look like 30m or 2h, got {duration!r}")
    return int(duration[:-1]) * _UNIT_SECONDS[duration[-1]]


def _connect(trino_url: str | None = None, max_run_time: str = DEFAULT_MAX_RUN_TIME):
    """Every statement is bounded twice: Trino kills it after ``max_run_time``, and the client
    gives up a minute later in case the coordinator itself stops answering."""
    url = urlparse(trino_url or Settings.from_env().trino_url)
    return trino.dbapi.connect(
        host=url.hostname,
        port=url.port or (443 if url.scheme == "https" else 80),
        user=_USER,
        catalog="iceberg",
        http_scheme=url.scheme or "http",
        session_properties={"query_max_run_time": max_run_time},
        request_timeout=_seconds(max_run_time) + 60,
    )


def query(
    sql: str, trino_url: str | None = None, max_run_time: str = DEFAULT_MAX_RUN_TIME
) -> list[tuple]:
    """Run a statement and return all rows."""
    connection = _connect(trino_url, max_run_time)
    try:
        cursor = connection.cursor()
        cursor.execute(sql)
        return [tuple(row) for row in cursor.fetchall()]
    finally:
        connection.close()


def execute(sql: str, trino_url: str | None = None) -> None:
    """Run a statement for its effect (DDL, INSERT, ALTER TABLE EXECUTE)."""
    query(sql, trino_url)


def execute_all(
    statements: list[str], trino_url: str | None = None, max_run_time: str = DEFAULT_MAX_RUN_TIME
) -> list[list[tuple]]:
    """Run statements in order on one connection, so ``SET SESSION`` applies to the later ones."""
    connection = _connect(trino_url, max_run_time)
    try:
        results = []
        for sql in statements:
            cursor = connection.cursor()
            cursor.execute(sql)
            results.append([tuple(row) for row in cursor.fetchall()])
        return results
    finally:
        connection.close()
