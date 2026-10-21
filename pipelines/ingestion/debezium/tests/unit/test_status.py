from tohaku_cdc.status import lsn_value
from tohaku_cdc.settings import CdcError
import pytest


def test_lsn_comparison():
    assert lsn_value("1/0") > lsn_value("0/FFFFFFFF")


def test_invalid_lsn():
    with pytest.raises(CdcError):
        lsn_value("unknown")


from tohaku_cdc.settings import Settings, ConnectorStatus
from tohaku_cdc.connect_api import ConnectClient
from tohaku_cdc.status import read_status, wait_ready
import httpx


def test_missing_metrics_never_ready(tmp_path):
    api = ConnectClient(
        "http://connect:8083",
        httpx.Client(
            transport=httpx.MockTransport(
                lambda r: httpx.Response(
                    200, json={"connector": {"state": "RUNNING"}, "tasks": [{"state": "RUNNING"}]}
                )
            )
        ),
    )
    s = read_status(Settings("source", 5432, "p_test", "cdc", tmp_path / "secret"), api)
    assert s.caught_up is None and s.reason


def test_wait_ready_uses_fixed_target_and_all_signals(tmp_path, monkeypatch):
    from tohaku_cdc import status

    settings = Settings("source", 5432, "p_test", "cdc", tmp_path / "secret")
    monkeypatch.setattr(status, "_source_progress", lambda s, **kw: {"target": "0/10"})
    calls = []

    def read(s, api, target, **kw):
        calls.append(target)
        return ConnectorStatus("RUNNING", ("RUNNING",), False, True, 0, True, None)

    monkeypatch.setattr(status, "_read_status", read)
    assert wait_ready(settings, None, 1).caught_up
    assert calls == ["0/10"]


def test_live_metrics_and_slot_progress(tmp_path, monkeypatch):
    from tohaku_cdc import status

    settings = Settings("source", 5432, "p_test", "cdc", tmp_path / "secret")
    metrics = 'tohaku_cdc_snapshot_running{server="tohaku.oltp"} 0\ntohaku_cdc_stream_connected{server="tohaku.oltp"} 1\ntohaku_cdc_source_lag_seconds{server="tohaku.oltp"} 0.2\n'

    def handler(r):
        if r.url.port == 9404:
            return httpx.Response(200, text=metrics)
        return httpx.Response(
            200, json={"connector": {"state": "RUNNING"}, "tasks": [{"state": "RUNNING"}]}
        )

    api = ConnectClient("http://connect:8083", httpx.Client(transport=httpx.MockTransport(handler)))
    monkeypatch.setattr(
        status, "_source_progress", lambda s: {"target": "0/10", "confirmed": "0/F", "active": True}
    )
    assert read_status(settings, api).caught_up is False
    monkeypatch.setattr(
        status,
        "_source_progress",
        lambda s: {"target": "0/10", "confirmed": "0/10", "active": True},
    )
    result = read_status(settings, api)
    assert result.reason is None and result.caught_up is True and result.source_lag_ms == 200


def test_wait_deadline_includes_initial_source_query(tmp_path, monkeypatch):
    from tohaku_cdc import status

    clock = [0.0]
    monkeypatch.setattr(status.time, "monotonic", lambda: clock[0])

    def source(settings, *, deadline=None):
        assert deadline == 1
        clock[0] = 1.01
        return {"target": "0/10"}

    monkeypatch.setattr(status, "_source_progress", source)
    with pytest.raises(CdcError) as error:
        wait_ready(Settings("source", 5432, "p_test", "cdc", tmp_path / "secret"), None, 1)
    assert error.value.code == "TIMEOUT"


def test_wait_passes_remaining_budget_to_dependencies(tmp_path, monkeypatch):
    from tohaku_cdc import status

    clock = [0.0]
    monkeypatch.setattr(status.time, "monotonic", lambda: clock[0])
    budgets = []

    def source(settings, *, deadline=None):
        budgets.append(deadline - clock[0])
        clock[0] += 0.2
        return {"target": "0/10"}

    monkeypatch.setattr(status, "_source_progress", source)

    def handler(request):
        budget = request.extensions["timeout"]["read"]
        budgets.append(budget)
        assert budget <= 1 - clock[0]
        clock[0] += 0.4
        if request.url.port == 9404:
            raise httpx.ReadTimeout("test")
        return httpx.Response(
            200, json={"connector": {"state": "RUNNING"}, "tasks": [{"state": "RUNNING"}]}
        )

    api = ConnectClient(
        "http://connect:8083",
        httpx.Client(transport=httpx.MockTransport(handler)),
        async_transport=httpx.MockTransport(handler),
    )
    with pytest.raises(CdcError) as error:
        wait_ready(Settings("source", 5432, "p_test", "cdc", tmp_path / "secret"), api, 1)
    assert error.value.code == "TIMEOUT"
    assert budgets == pytest.approx([1, 0.8, 0.4])


def test_source_stalled_query_closes_before_cancelling(tmp_path, monkeypatch):
    from tohaku_cdc import status
    import asyncio
    import time

    closed = []

    class Connection:
        async def execute(self, *args):
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                assert closed
                raise

        async def close(self):
            closed.append(True)

    async def connect(**kwargs):
        return Connection()

    secret = tmp_path / "secret"
    secret.write_text("test")
    monkeypatch.setattr(status.psycopg.AsyncConnection, "connect", connect)
    settings = Settings("source", 5432, "p_test", "cdc", secret)
    start = time.monotonic()
    with pytest.raises(CdcError) as error:
        status._source_progress(settings, deadline=start + 0.05)
    assert error.value.code == "TIMEOUT"
    assert time.monotonic() - start < 0.5
    assert closed


@pytest.mark.parametrize("endpoint", ["rest", "metrics"])
def test_wait_hard_deadline_cancels_trickling_http(endpoint, tmp_path, monkeypatch):
    from tohaku_cdc import status
    import asyncio
    import time

    closed = []

    class Trickle(httpx.AsyncByteStream):
        async def __aiter__(self):
            while True:
                await asyncio.sleep(0.02)
                yield b" "

        async def aclose(self):
            closed.append(True)

    async def handler(request):
        if endpoint == "rest" or request.url.port == 9404:
            return httpx.Response(200, stream=Trickle())
        return httpx.Response(
            200, json={"connector": {"state": "RUNNING"}, "tasks": [{"state": "RUNNING"}]}
        )

    monkeypatch.setattr(status, "_source_progress", lambda *a, **kw: {"target": "0/10"})
    api = ConnectClient(
        "http://connect:8083", httpx.Client(), async_transport=httpx.MockTransport(handler)
    )
    start = time.monotonic()
    with pytest.raises(CdcError) as error:
        wait_ready(Settings("source", 5432, "p_test", "cdc", tmp_path / "secret"), api, 0.15)
    elapsed = time.monotonic() - start
    assert error.value.code == "TIMEOUT"
    assert 0.1 <= elapsed < 0.6
    assert closed


def test_source_uses_whole_global_budget_not_default_operation_cap(tmp_path, monkeypatch):
    from tohaku_cdc import status
    import asyncio
    import time

    original = status.remaining_time
    observed = []

    # Scale the old ten-second operation cap to .01 seconds. The operation
    # lasts .03 seconds while the global deadline still has .2 seconds.
    def scaled(deadline, maximum=10):
        observed.append(maximum)
        return original(deadline, 0.01 if maximum == 10 else maximum)

    monkeypatch.setattr(status, "remaining_time", scaled)

    class Cursor:
        async def fetchone(self):
            return {"target": "0/10", "confirmed": "0/10", "active": True, "wal_status": "reserved"}

    class Connection:
        async def execute(self, *args):
            await asyncio.sleep(0.03)
            return Cursor()

        async def close(self):
            pass

    async def connect(**kwargs):
        return Connection()

    monkeypatch.setattr(status.psycopg.AsyncConnection, "connect", connect)
    secret = tmp_path / "secret"
    secret.write_text("test")
    result = status._source_progress(
        Settings("source", 5432, "p_test", "cdc", secret), deadline=time.monotonic() + 0.2
    )
    assert result["target"] == "0/10"
    assert observed and observed[0] != 10


@pytest.mark.parametrize(
    "snapshot,connected,active,confirmed",
    [
        (1, 1, True, "0/10"),  # initial snapshot still running
        (0, 0, True, "0/10"),  # streaming not connected
        (0, 1, False, "0/10"),  # slot has no active consumer
        (0, 1, True, None),  # confirmed LSN unknown
    ],
)
def test_rest_running_alone_is_not_ready(
    tmp_path, monkeypatch, snapshot, connected, active, confirmed
):
    from tohaku_cdc import status

    settings = Settings("source", 5432, "p_test", "cdc", tmp_path / "secret")
    metrics = (
        f'tohaku_cdc_snapshot_running{{server="tohaku.oltp"}} {snapshot}\n'
        f'tohaku_cdc_stream_connected{{server="tohaku.oltp"}} {connected}\n'
        'tohaku_cdc_source_lag_seconds{server="tohaku.oltp"} 0\n'
    )

    def handler(r):
        if r.url.port == 9404:
            return httpx.Response(200, text=metrics)
        return httpx.Response(
            200, json={"connector": {"state": "RUNNING"}, "tasks": [{"state": "RUNNING"}]}
        )

    api = ConnectClient("http://connect:8083", httpx.Client(transport=httpx.MockTransport(handler)))
    monkeypatch.setattr(
        status,
        "_source_progress",
        lambda s: {"target": "0/10", "confirmed": confirmed, "active": active},
    )
    result = read_status(settings, api)
    assert result.connector_state == "RUNNING" and result.reason is not None
    assert not (
        result.caught_up and result.snapshot_running is False and result.stream_connected is True
    )
