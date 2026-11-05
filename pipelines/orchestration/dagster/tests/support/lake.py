"""Per-run Iceberg namespace on Lakekeeper (REST catalog), created and dropped by run id."""

from urllib.parse import quote

import httpx

from tohaku_lake.settings import Settings

from .runid import require_run_id

WAREHOUSE = "tohaku"


class LakeFixture:
    def __init__(self, run_id: str, lakekeeper_url: str | None = None) -> None:
        self.run_id = require_run_id(run_id)
        self._url = (lakekeeper_url or Settings.from_env().lakekeeper_url).rstrip("/")
        self._prefix: str | None = None

    @property
    def namespace(self) -> str:
        return f"test_{self.run_id}"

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

    def create_namespace(self) -> None:
        response = httpx.post(
            f"{self._catalog()}/namespaces", json={"namespace": [self.namespace]}, timeout=10
        )
        if response.status_code != 409:  # 409: already exists
            response.raise_for_status()

    def drop_namespace(self) -> None:
        """Drop every table of this run's namespace (with purge), then the namespace itself."""
        namespace = quote(self.namespace, safe="")
        tables = httpx.get(f"{self._catalog()}/namespaces/{namespace}/tables", timeout=10)
        if tables.status_code == 404:
            return
        tables.raise_for_status()
        for identifier in tables.json().get("identifiers", []):
            response = httpx.delete(
                f"{self._catalog()}/namespaces/{namespace}/tables/{quote(identifier['name'], safe='')}",
                params={"purgeRequested": "true"},
                timeout=60,
            )
            if response.status_code != 404:
                response.raise_for_status()
        response = httpx.delete(f"{self._catalog()}/namespaces/{namespace}", timeout=10)
        if response.status_code != 404:
            response.raise_for_status()
