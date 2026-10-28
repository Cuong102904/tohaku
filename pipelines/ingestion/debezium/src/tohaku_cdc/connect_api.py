"""A small client for the Kafka Connect REST API. Error text never includes response bodies."""

from __future__ import annotations

import time
from collections.abc import Callable
from urllib.parse import quote

import httpx

from tohaku_cdc.settings import CdcError
from tohaku_cdc.status import ConnectorStatus

REBALANCE_BUDGET_S = 30
_REBALANCE_PAUSE_S = 1.0


class ConnectClient:
    def __init__(
        self,
        base_url: str,
        client: httpx.Client,
        *,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._base = base_url.rstrip("/")
        self._client, self._sleep, self._clock = client, sleep, clock

    def _send(self, method: str, path: str, **kwargs) -> httpx.Response:
        try:
            return self._client.request(method, f"{self._base}{path}", timeout=10, **kwargs)
        except httpx.TimeoutException:
            raise CdcError("CONNECT_TIMEOUT", "Kafka Connect did not answer in time") from None
        except httpx.HTTPError:
            raise CdcError("CONNECT_UNREACHABLE", "Cannot reach Kafka Connect from this container") from None

    @staticmethod
    def _unexpected(response: httpx.Response) -> CdcError:
        return CdcError("CONNECT_ERROR", f"Kafka Connect answered HTTP {response.status_code}")

    def validate(self, config: dict[str, str]) -> list[str]:
        """Return 'field: message' for every validation error; an empty list means valid."""
        plugin = quote(config["connector.class"], safe="")
        response = self._send("PUT", f"/connector-plugins/{plugin}/config/validate", json=config)
        if response.status_code != 200:
            raise self._unexpected(response)
        return [
            f"{item['value']['name']}: {error}"
            for item in response.json().get("configs", [])
            for error in item["value"].get("errors", [])
        ]

    def get_config(self, name: str) -> dict[str, str] | None:
        response = self._send("GET", f"/connectors/{quote(name, safe='')}/config")
        if response.status_code == 404:
            return None
        if response.status_code != 200:
            raise self._unexpected(response)
        return response.json()

    def put_config(self, name: str, config: dict[str, str]) -> None:
        """Create or update. Only a rebalance conflict (409) is retried, and only within a budget."""
        started = self._clock()
        while True:
            response = self._send("PUT", f"/connectors/{quote(name, safe='')}/config", json=config)
            if response.status_code in (200, 201):
                return
            if response.status_code != 409:
                raise self._unexpected(response)
            if self._clock() - started >= REBALANCE_BUDGET_S:
                raise CdcError("CONNECT_REBALANCE", "Kafka Connect kept rebalancing; try again shortly")
            self._sleep(_REBALANCE_PAUSE_S)

    def get_status(self, name: str) -> ConnectorStatus:
        response = self._send("GET", f"/connectors/{quote(name, safe='')}/status")
        if response.status_code == 404:
            raise CdcError("CONNECTOR_NOT_FOUND", f"Connector {name} is not registered")
        if response.status_code != 200:
            raise self._unexpected(response)
        body = response.json()
        return ConnectorStatus(
            connector_state=body["connector"]["state"],
            task_states=tuple(task["state"] for task in body.get("tasks", [])),
            snapshot_running=None, stream_connected=None, source_lag_ms=None, caught_up=None, reason=None,
        )
