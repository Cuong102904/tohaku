"""Bounded Connect REST protocol; never expose server bodies or stack traces."""

import asyncio
import time
from urllib.parse import quote

import httpx

from .settings import CdcError, ConnectorStatus

REBALANCE_RETRY_SECONDS = 30.0


def remaining_time(deadline, maximum=10):
    remaining = maximum if deadline is None else min(maximum, deadline - time.monotonic())
    if remaining <= 0:
        raise CdcError("TIMEOUT", "Connector readiness deadline exceeded")
    return remaining


class ConnectClient:
    def __init__(self, base_url: str, client: httpx.Client, *, async_transport=None):
        self.base_url = base_url.rstrip("/")
        self.client = client
        self.async_transport = async_transport

    def _request(self, method, path, *, deadline=None, **kwargs):
        deadline = (
            min(deadline, time.monotonic() + REBALANCE_RETRY_SECONDS)
            if deadline is not None
            else time.monotonic() + REBALANCE_RETRY_SECONDS
        )
        while True:
            try:
                response = self.client.request(
                    method, self.base_url + path, timeout=remaining_time(deadline), **kwargs
                )
            except httpx.HTTPError:
                remaining_time(deadline)
                raise CdcError(
                    "DEPENDENCY", "Connect API unavailable; mutation outcome may be unknown"
                ) from None
            if response.status_code != 409:
                return response
            if time.monotonic() >= deadline:
                raise CdcError("TIMEOUT", "Connect rebalance retry deadline exceeded")
            time.sleep(min(0.5, max(0, deadline - time.monotonic())))

    def _json(self, response):
        try:
            response.raise_for_status()
            return response.json()
        except (httpx.HTTPError, ValueError):
            raise CdcError("DEPENDENCY", "Invalid Connect API response") from None

    def validate(self, config):
        data = self._json(
            self._request(
                "PUT",
                "/connector-plugins/"
                + quote(config["connector.class"], safe="")
                + "/config/validate",
                json=config,
            )
        )
        try:
            errors = (
                any(item["value"].get("errors") for item in data["configs"])
                or data.get("error_count", 0) > 0
            )
        except (KeyError, TypeError, AttributeError):
            raise CdcError("DEPENDENCY", "Invalid Connect validation response") from None
        return ["Connector configuration validation failed"] if errors else []

    def get_config(self, name):
        response = self._request("GET", "/connectors/" + quote(name, safe="") + "/config")
        if response.status_code == 404:
            return None
        data = self._json(response)
        if not isinstance(data, dict) or not all(
            isinstance(k, str) and isinstance(v, str) for k, v in data.items()
        ):
            raise CdcError("DEPENDENCY", "Invalid Connect configuration response")
        return data

    def put_config(self, name, config):
        response = self._request(
            "PUT", "/connectors/" + quote(name, safe="") + "/config", json=config
        )
        if not response.is_success:
            raise CdcError("DEPENDENCY", "Connect configuration update failed")

    def _mutate(self, method, path, what):
        response = self._request(method, "/connectors/" + path)
        if response.status_code != 404 and not response.is_success:
            raise CdcError("DEPENDENCY", f"Connect {what} failed")
        return response

    def stop_connector(self, name):
        self._mutate("PUT", quote(name, safe="") + "/stop", "stop")

    def reset_offsets(self, name, timeout=30.0):
        # Offsets can only be reset once the stop has taken effect; retry until then.
        deadline = time.monotonic() + timeout
        while True:
            response = self._request("DELETE", "/connectors/" + quote(name, safe="") + "/offsets")
            if response.status_code == 404 or response.is_success:
                return
            if time.monotonic() >= deadline:
                raise CdcError("DEPENDENCY", "Connect offset reset failed")
            time.sleep(1)

    def delete_connector(self, name):
        self._mutate("DELETE", quote(name, safe=""), "delete")

    async def _get_live(self, url, deadline):
        # HTTPX timeouts measure phase inactivity. Bound the complete first
        # response too: get() consumes its body before exposing a 409 status.
        retry_deadline = min(deadline, time.monotonic() + REBALANCE_RETRY_SECONDS)
        try:
            async with asyncio.timeout(remaining_time(deadline, float("inf"))):
                async with httpx.AsyncClient(transport=self.async_transport) as client:
                    async with asyncio.timeout(remaining_time(retry_deadline, float("inf"))):
                        while True:
                            response = await client.get(url, timeout=remaining_time(retry_deadline))
                            if response.status_code != 409:
                                return response
                            await asyncio.sleep(min(0.5, remaining_time(retry_deadline)))
        except TimeoutError:
            message = (
                "Connect rebalance retry deadline exceeded"
                if retry_deadline < deadline
                else "Connector readiness deadline exceeded"
            )
            raise CdcError("TIMEOUT", message) from None
        except httpx.HTTPError:
            remaining_time(deadline)
            raise CdcError("DEPENDENCY", "Connect live endpoint unavailable") from None

    def get_live_response(self, url, *, deadline):
        return asyncio.run(self._get_live(url, deadline))

    def get_status(self, name, *, deadline=None, missing_ok=False):
        path = "/connectors/" + quote(name, safe="") + "/status"
        response = (
            self._request("GET", path)
            if deadline is None
            else self.get_live_response(self.base_url + path, deadline=deadline)
        )
        if response.status_code == 404 and missing_ok:
            # While waiting: a just-registered connector is unknown to /status until the herder starts it.
            # Other readers (status command, metrics) still treat 404 as a failed read.
            return ConnectorStatus(
                "NOT_FOUND", (), None, None, None, None, "Connector is not known to Connect yet"
            )
        data = self._json(response)
        try:
            state = data["connector"]["state"]
            tasks = tuple(t["state"] for t in data["tasks"])
            if not isinstance(state, str) or not all(isinstance(t, str) for t in tasks):
                raise TypeError()
        except (KeyError, TypeError):
            raise CdcError("DEPENDENCY", "Invalid Connect status response") from None
        running = state == "RUNNING" and bool(tasks) and all(t == "RUNNING" for t in tasks)
        return ConnectorStatus(
            state,
            tasks,
            None,
            None,
            None,
            None,
            None if running else "Connector or task is not RUNNING",
        )
