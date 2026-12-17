"""Per-run Iceberg namespace on Lakekeeper (REST catalog), created and dropped by run id."""

import os
from urllib.parse import quote

import httpx

from tohaku_lake.landing.store import ensure_tables, rest_catalog
from tohaku_lake.settings import Settings

from .runid import require_run_id

WAREHOUSE = "tohaku"


class LakeFixture:
    def __init__(self, run_id: str, lakekeeper_url: str | None = None) -> None:
        self.run_id = require_run_id(run_id)
        self._url = (lakekeeper_url or Settings.from_env().lakekeeper_url).rstrip("/")
        self._prefix: str | None = None

    @property
    def prefix(self) -> str:
        """Prefix of every namespace of this run (dbt var ``schema_prefix``)."""
        return f"test_{self.run_id}_"

    @property
    def namespaces(self) -> tuple[str, str, str, str]:
        """The run's ``raw``, ``events``, ``core`` and ``marts`` namespaces (index 0-2 are the
        pipeline layers; tests index them by position)."""
        return tuple(f"{self.prefix}{layer}" for layer in ("raw", "events", "core", "marts"))  # type: ignore[return-value]

    @property
    def raw_namespace(self) -> str:
        return self.namespaces[0]

    @property
    def s3_prefix(self) -> str:
        return f"test/{self.run_id}/"

    def _catalog(self) -> str:
        """``/catalog/v1/<warehouse-uuid>``; the uuid is the warehouse's catalog prefix."""
        if self._prefix is None:
            response = httpx.get(
                f"{self._url}/catalog/v1/config", params={"warehouse": WAREHOUSE}, timeout=10
            )
            response.raise_for_status()
            self._prefix = response.json()["defaults"]["prefix"]
        return f"{self._url}/catalog/v1/{self._prefix}"

    def create_namespaces(self) -> None:
        for namespace in self.namespaces:
            response = httpx.post(
                f"{self._catalog()}/namespaces", json={"namespace": [namespace]}, timeout=10
            )
            if response.status_code != 409:  # 409: already exists
                response.raise_for_status()
        # core reads the landing tables (fx_rate, mcc, merchant_*), which landing_ingest creates
        # in a real lake: create them empty so every test can build core.
        ensure_tables(rest_catalog(lakekeeper_url=self._url), self.raw_namespace)

    def drop_namespaces(self) -> None:
        """Purge every table and view of this run's namespaces, then the namespaces."""
        if os.environ.get("TOHAKU_TEST_KEEP_NAMESPACES") == "1":  # keep data to inspect (evidence)
            return
        for namespace in self.namespaces:
            self._drop_namespace(namespace)

    def _drop_namespace(self, namespace: str) -> None:
        quoted = quote(namespace, safe="")
        base = f"{self._catalog()}/namespaces/{quoted}"
        tables = httpx.get(f"{base}/tables", timeout=10)
        if tables.status_code == 404:
            return
        tables.raise_for_status()
        for identifier in tables.json().get("identifiers", []):
            response = httpx.delete(
                f"{base}/tables/{quote(identifier['name'], safe='')}",
                params={"purgeRequested": "true"},
                timeout=60,
            )
            if response.status_code != 404:
                response.raise_for_status()
        views = httpx.get(f"{base}/views", timeout=10)
        if views.status_code == 200:
            for identifier in views.json().get("identifiers", []):
                response = httpx.delete(
                    f"{base}/views/{quote(identifier['name'], safe='')}", timeout=30
                )
                if response.status_code != 404:
                    response.raise_for_status()
        response = httpx.delete(base, timeout=10)
        if response.status_code != 404:
            response.raise_for_status()
