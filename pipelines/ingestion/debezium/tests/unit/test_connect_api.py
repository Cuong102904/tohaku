import httpx
import pytest

from tohaku_cdc.connect_api import ConnectClient
from tohaku_cdc.settings import CdcError


def test_404_config():
    api = ConnectClient(
        "http://connect", httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(404)))
    )
    assert api.get_config("x") is None


def test_validation_errors_are_sanitized():
    api = ConnectClient(
        "http://connect",
        httpx.Client(
            transport=httpx.MockTransport(
                lambda r: httpx.Response(
                    200, json={"configs": [{"value": {"errors": ["secret canary"]}}]}
                )
            )
        ),
    )
    assert api.validate({"connector.class": "plugin"}) == [
        "Connector configuration validation failed"
    ]


def test_timeout_mutation_not_retried():
    calls = []

    def handler(r):
        calls.append(r)
        raise httpx.ReadTimeout("secret canary")

    api = ConnectClient("http://connect", httpx.Client(transport=httpx.MockTransport(handler)))
    with pytest.raises(CdcError, match="unavailable"):
        api.put_config("x", {})
    assert len(calls) == 1


def test_rebalance_retry_is_bounded(monkeypatch):
    from tohaku_cdc import connect_api

    clock = [0]
    monkeypatch.setattr(connect_api.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        connect_api.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(409)

    api = ConnectClient("http://connect", httpx.Client(transport=httpx.MockTransport(handler)))
    with pytest.raises(CdcError, match="deadline"):
        api.put_config("x", {})
    assert clock[0] == 30
    assert len(calls) <= 61


def test_failed_status_does_not_leak_trace():
    api = ConnectClient(
        "http://connect",
        httpx.Client(
            transport=httpx.MockTransport(
                lambda r: httpx.Response(
                    200,
                    json={
                        "connector": {"state": "RUNNING"},
                        "tasks": [{"state": "FAILED", "trace": "secret canary"}],
                    },
                )
            )
        ),
    )
    status = api.get_status("x")
    assert status.caught_up is None
    assert status.reason
    assert "canary" not in repr(status)


def test_null_validation_value_is_sanitized():
    api = ConnectClient(
        "http://connect",
        httpx.Client(
            transport=httpx.MockTransport(
                lambda r: httpx.Response(200, json={"configs": [{"value": None}]})
            )
        ),
    )
    with pytest.raises(CdcError, match="Invalid Connect validation response"):
        api.validate({"connector.class": "plugin"})


def test_async_status_rebalance_has_separate_retry_cap(monkeypatch):
    import time

    from tohaku_cdc import connect_api

    monkeypatch.setattr(connect_api, "REBALANCE_RETRY_SECONDS", 0.04)
    calls = []

    async def handler(request):
        calls.append(request)
        return httpx.Response(409)

    api = ConnectClient(
        "http://connect", httpx.Client(), async_transport=httpx.MockTransport(handler)
    )
    start = time.monotonic()
    with pytest.raises(CdcError, match="rebalance retry deadline") as error:
        api.get_status("x", deadline=start + 300)
    assert error.value.code == "TIMEOUT"
    assert time.monotonic() - start < 0.5
    assert calls


def test_async_status_initial_trickling_409_obeys_retry_cap(monkeypatch):
    import asyncio
    import time

    from tohaku_cdc import connect_api

    monkeypatch.setattr(connect_api, "REBALANCE_RETRY_SECONDS", 0.04)

    class TricklingBody(httpx.AsyncByteStream):
        closed = False

        async def __aiter__(self):
            while True:
                yield b" "
                await asyncio.sleep(0.005)

        async def aclose(self):
            self.closed = True

    body = TricklingBody()

    async def handler(request):
        return httpx.Response(409, stream=body)

    with httpx.Client() as client:
        api = ConnectClient("http://connect", client, async_transport=httpx.MockTransport(handler))
        start = time.monotonic()
        with pytest.raises(CdcError) as error:
            api.get_status("x", deadline=start + 0.3)
        elapsed = time.monotonic() - start

    assert body.closed
    assert elapsed < 0.2
    assert error.value.code == "TIMEOUT"
    assert "rebalance retry deadline" in str(error.value)


def test_status_404_right_after_register_is_not_ready_yet():
    # Connect answers 404 on /status until the herder has picked up a just-written config.
    import time

    api = ConnectClient("http://connect", httpx.Client())
    api.get_live_response = lambda url, deadline: httpx.Response(
        404, request=httpx.Request("GET", url)
    )
    status = api.get_status("x", deadline=time.monotonic() + 5, missing_ok=True)
    assert status.connector_state == "NOT_FOUND" and status.task_states == () and status.reason
    with pytest.raises(CdcError):
        api.get_status("x", deadline=time.monotonic() + 5)
