"""Trino client (catalog iceberg, no authentication on the host endpoint)."""

from urllib.parse import urlparse

import trino.dbapi

from .settings import Settings

_USER = "tohaku-lake"


def _connect(trino_url: str | None = None):
    url = urlparse(trino_url or Settings.from_env().trino_url)
    return trino.dbapi.connect(
        host=url.hostname,
        port=url.port or (443 if url.scheme == "https" else 80),
        user=_USER,
        catalog="iceberg",
        http_scheme=url.scheme or "http",
    )


def query(sql: str, trino_url: str | None = None) -> list[tuple]:
    """Run a statement and return all rows."""
    connection = _connect(trino_url)
    try:
        cursor = connection.cursor()
        cursor.execute(sql)
        return [tuple(row) for row in cursor.fetchall()]
    finally:
        connection.close()


def execute(sql: str, trino_url: str | None = None) -> None:
    """Run a statement for its effect (DDL, INSERT, ALTER TABLE EXECUTE)."""
    query(sql, trino_url)


def execute_all(statements: list[str], trino_url: str | None = None) -> list[list[tuple]]:
    """Run statements in order on one connection, so ``SET SESSION`` applies to the later ones."""
    connection = _connect(trino_url)
    try:
        results = []
        for sql in statements:
            cursor = connection.cursor()
            cursor.execute(sql)
            results.append([tuple(row) for row in cursor.fetchall()])
        return results
    finally:
        connection.close()
