import dataclasses

import pytest

from tohaku_cdc.settings import CdcError
from tohaku_cdc.status import ConnectorStatus, lsn_to_int, parse_metrics, read_status, wait_ready

METRICS = """\
# HELP tohaku_cdc_snapshot_running x
tohaku_cdc_snapshot_running{server="tohaku.oltp",task="0"} 0.0
tohaku_cdc_stream_connected{server="tohaku.oltp",task="0"} 1.0
tohaku_cdc_source_lag_seconds{server="tohaku.oltp",task="0"} 0.25
tohaku_cdc_stream_connected{server="other.prefix",task="0"} 0.0
jvm_memory_used_bytes{area="heap"} 2.4E8
"""


def rest(connector="RUNNING", tasks=("RUNNING",)):
    return ConnectorStatus(connector, tuple(tasks), None, None, None, None, None)


class Api:
    def __init__(self, *statuses):
        self.statuses = list(statuses)

    def get_status(self, name):
        return self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]


class Probe:
    def __init__(self, current="0/100", confirmed=("0/90", "0/100")):
        self._current, self._confirmed = current, list(confirmed)

    def current_lsn(self):
        return self._current

    def confirmed_lsn(self):
        return self._confirmed.pop(0) if len(self._confirmed) > 1 else self._confirmed[0]


class Clock:
    def __init__(self):
        self.now = 0.0

    def sleep(self, seconds):
        self.now += seconds

    def monotonic(self):
        return self.now


def run_wait(settings, api, *, jmx=METRICS, probe=None, timeout_s=60):
    clock = Clock()
    return wait_ready(settings, api, timeout_s=timeout_s, jmx_get=lambda url: jmx,
                      probe=probe or Probe(), sleep=clock.sleep, clock=clock.monotonic)


def test_lsn_text_compares_as_a_number():
    assert lsn_to_int("0/16B3748") < lsn_to_int("0/16B374F") < lsn_to_int("1/0")
    assert lsn_to_int("0/100") == 256


def test_metrics_are_parsed_per_server_label():
    samples = parse_metrics(METRICS)
    assert ("tohaku_cdc_stream_connected", {"server": "tohaku.oltp", "task": "0"}, 1.0) in samples
    assert all(not name.startswith("#") for name, _, _ in samples)


def test_read_status_combines_rest_state_and_metrics(settings):
    status = read_status(settings, Api(rest()), jmx_get=lambda url: METRICS)
    assert status.connector_state == "RUNNING" and status.task_states == ("RUNNING",)
    assert status.snapshot_running is False and status.stream_connected is True
    assert status.source_lag_ms == 250.0 and status.caught_up is None and status.reason is None


def test_metrics_of_another_prefix_are_ignored(settings):
    other = METRICS.replace("tohaku.oltp", "somebody.else")
    status = read_status(settings, Api(rest()), jmx_get=lambda url: other)
    assert status.stream_connected is None and status.snapshot_running is None


def test_unreadable_metrics_leave_unknowns_and_a_reason(settings):
    def broken(url):
        raise OSError("connection refused")

    status = read_status(settings, Api(rest()), jmx_get=broken)
    assert status.stream_connected is None and status.snapshot_running is None
    assert status.reason and "metrics" in status.reason


def test_the_metrics_url_is_the_connect_host_on_9404(settings):
    seen = []
    read_status(settings, Api(rest()), jmx_get=lambda url: seen.append(url) or METRICS)
    assert seen == ["http://connect:9404/metrics"]


def test_caught_up_compares_the_confirmed_lsn_with_the_target(settings):
    behind = read_status(settings, Api(rest()), jmx_get=lambda u: METRICS, target_lsn="0/100", probe=Probe(confirmed=("0/90",)))
    done = read_status(settings, Api(rest()), jmx_get=lambda u: METRICS, target_lsn="0/100", probe=Probe(confirmed=("0/100",)))
    assert behind.caught_up is False and done.caught_up is True


def test_running_is_not_ready_until_the_confirmed_lsn_reaches_the_target(settings):
    status = run_wait(settings, Api(rest()), probe=Probe(current="0/100", confirmed=("0/10", "0/50", "0/100")))
    assert status.caught_up is True and status.connector_state == "RUNNING"


def test_a_running_connector_that_never_catches_up_times_out_with_exit_4_reason(settings):
    with pytest.raises(CdcError) as exc:
        run_wait(settings, Api(rest()), probe=Probe(confirmed=("0/10",)), timeout_s=10)
    assert exc.value.code == "READY_TIMEOUT" and "caught_up" in exc.value.public_message


def test_unknown_metrics_are_never_ready(settings):
    with pytest.raises(CdcError) as exc:
        run_wait(settings, Api(rest()), jmx="", timeout_s=6)
    assert exc.value.code == "READY_TIMEOUT"


def test_a_snapshot_in_progress_is_not_ready(settings):
    running = METRICS.replace('snapshot_running{server="tohaku.oltp",task="0"} 0.0', 'snapshot_running{server="tohaku.oltp",task="0"} 1.0')
    with pytest.raises(CdcError) as exc:
        run_wait(settings, Api(rest()), jmx=running, timeout_s=6)
    assert exc.value.code == "READY_TIMEOUT" and "snapshot" in exc.value.public_message


def test_a_failed_task_fails_fast(settings):
    with pytest.raises(CdcError) as exc:
        run_wait(settings, Api(rest(tasks=("FAILED",))))
    assert exc.value.code == "CONNECTOR_FAILED"


def test_a_connector_with_no_tasks_is_not_ready(settings):
    with pytest.raises(CdcError) as exc:
        run_wait(settings, Api(rest(tasks=())), timeout_s=6)
    assert exc.value.code == "READY_TIMEOUT"


def test_status_dataclass_is_frozen():
    with pytest.raises(dataclasses.FrozenInstanceError):
        rest().connector_state = "X"


class FlakyApi:
    """get_status is 404 for the first calls, as Connect does just after a connector is created."""

    def __init__(self, misses, final):
        self.misses, self.final = misses, final

    def get_status(self, name):
        if self.misses > 0:
            self.misses -= 1
            raise CdcError("CONNECTOR_NOT_FOUND", f"Connector {name} is not registered")
        return self.final


def test_a_connector_that_is_not_visible_yet_is_waited_for(settings):
    status = run_wait(settings, FlakyApi(2, rest()), probe=Probe(confirmed=("0/100",)))
    assert status.connector_state == "RUNNING"


def test_a_connector_that_never_appears_times_out_naming_the_cause(settings):
    with pytest.raises(CdcError) as exc:
        run_wait(settings, FlakyApi(10_000, rest()), timeout_s=6)
    assert exc.value.code == "READY_TIMEOUT" and "not registered" in exc.value.public_message
