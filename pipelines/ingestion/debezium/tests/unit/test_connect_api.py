import httpx
import pytest

from tohaku_cdc.connect_api import REBALANCE_BUDGET_S, ConnectClient
from tohaku_cdc.settings import CdcError


def client_for(handler, **kwargs):
    http = httpx.Client(transport=httpx.MockTransport(handler))
    return ConnectClient("http://connect:8083", http, **kwargs)


class Clock:
    """A fake clock where sleeping advances time instantly."""

    def __init__(self):
        self.now = 0.0

    def sleep(self, seconds):
        self.now += seconds

    def monotonic(self):
        return self.now


def test_validate_returns_no_errors_for_a_clean_config():
    api = client_for(lambda r: httpx.Response(200, json={"error_count": 0, "configs": []}))
    assert api.validate({"name": "n", "connector.class": "a.B"}) == []


def test_validate_returns_field_and_message_only():
    body = {"error_count": 1, "configs": [
        {"value": {"name": "database.hostname", "errors": ["Connection to the database failed"]}},
        {"value": {"name": "slot.name", "errors": []}},
    ]}
    seen = {}

    def handler(request):
        seen["path"], seen["body"] = request.url.path, request.read()
        return httpx.Response(200, json=body)

    api = client_for(handler)
    assert api.validate({"name": "n", "connector.class": "a.B"}) == ["database.hostname: Connection to the database failed"]
    assert seen["path"] == "/connector-plugins/a.B/config/validate"
    assert b'"name"' in seen["body"]


def test_get_config_distinguishes_missing_from_present():
    api = client_for(lambda r: httpx.Response(404, json={"error_code": 404}) if r.url.path.endswith("/absent/config")
                     else httpx.Response(200, json={"name": "x", "tasks.max": "1"}))
    assert api.get_config("absent") is None
    assert api.get_config("present") == {"name": "x", "tasks.max": "1"}


def test_unexpected_status_is_an_error_without_the_response_body():
    api = client_for(lambda r: httpx.Response(500, text="boom password=s3cret"))
    with pytest.raises(CdcError) as exc:
        api.get_config("x")
    assert exc.value.code == "CONNECT_ERROR" and "s3cret" not in exc.value.public_message and "500" in exc.value.public_message


def test_put_config_succeeds_on_201():
    api = client_for(lambda r: httpx.Response(201, json={}))
    api.put_config("x", {"a": "b"})


def test_put_config_retries_a_rebalance_conflict_then_succeeds():
    clock, calls = Clock(), []

    def handler(request):
        calls.append(request.method)
        return httpx.Response(409 if len(calls) < 3 else 201, json={})

    client_for(handler, sleep=clock.sleep, clock=clock.monotonic).put_config("x", {"a": "b"})
    assert len(calls) == 3


def test_put_config_gives_up_on_a_persistent_conflict_within_the_budget():
    clock, calls = Clock(), []

    def handler(request):
        calls.append(1)
        return httpx.Response(409, json={})

    api = client_for(handler, sleep=clock.sleep, clock=clock.monotonic)
    with pytest.raises(CdcError) as exc:
        api.put_config("x", {})
    assert exc.value.code == "CONNECT_REBALANCE" and REBALANCE_BUDGET_S == 30
    assert clock.now <= REBALANCE_BUDGET_S + 1 and len(calls) > 1


def test_a_timeout_is_never_retried_for_a_mutation():
    calls = []

    def handler(request):
        calls.append(1)
        raise httpx.ReadTimeout("slow", request=request)

    with pytest.raises(CdcError) as exc:
        client_for(handler).put_config("x", {})
    assert exc.value.code == "CONNECT_TIMEOUT" and len(calls) == 1


def test_an_unreachable_worker_is_reported_as_such():
    def handler(request):
        raise httpx.ConnectError("refused", request=request)

    with pytest.raises(CdcError) as exc:
        client_for(handler).get_config("x")
    assert exc.value.code == "CONNECT_UNREACHABLE"


def test_status_keeps_states_and_drops_the_stack_trace():
    body = {"name": "x", "connector": {"state": "RUNNING", "worker_id": "connect:8083"},
            "tasks": [{"id": 0, "state": "FAILED", "worker_id": "connect:8083", "trace": "secret stack"}]}
    status = client_for(lambda r: httpx.Response(200, json=body)).get_status("x")
    assert status.connector_state == "RUNNING" and status.task_states == ("FAILED",)
    assert "secret" not in repr(status)


def test_status_of_a_missing_connector_is_not_found():
    with pytest.raises(CdcError) as exc:
        client_for(lambda r: httpx.Response(404, json={})).get_status("x")
    assert exc.value.code == "CONNECTOR_NOT_FOUND"
