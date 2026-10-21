"""CDC-12: monitoring profile on/off against a running test stack.

Runtime cases need only Kafka/Connect plus the monitoring profile of a Compose project
named tohaku-cdc-test-*; the failed-task case needs the source handoff.
"""

import os
import re
import subprocess
import time

import httpx
import pytest

from tohaku_cdc.metrics import collect_status, render_status_metrics
from tohaku_cdc.settings import CdcError, StatusSettings
from tohaku_cdc.status import read_status, wait_ready

PROMETHEUS = os.environ.get("TOHAKU_PROMETHEUS_URL", "http://127.0.0.1:19090")
GRAFANA = os.environ.get("TOHAKU_GRAFANA_URL", "http://127.0.0.1:13000")
CONNECT = os.environ.get("TOHAKU_CONNECT_HOST_URL", "http://127.0.0.1:18083")
MONITORING = ["prometheus", "grafana", "connect-status-exporter"]


def fault_project():
    project = os.environ.get("COMPOSE_PROJECT_NAME", "")
    if not re.fullmatch(r"tohaku-cdc-test-[a-z0-9_-]+", project):
        pytest.fail("Monitoring fault cases require COMPOSE_PROJECT_NAME=tohaku-cdc-test-*")
    return project


def compose(*args):
    root = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../../../.."))
    subprocess.run(
        [
            "docker",
            "compose",
            "--project-directory",
            root,
            "-p",
            fault_project(),
            "-f",
            os.path.join(root, "docker-compose.yml"),
            "--profile",
            "monitoring",
            *args,
        ],
        check=True,
        capture_output=True,
    )


def grafana_auth():
    return ("admin", open(os.environ["TOHAKU_GRAFANA_PASSWORD_FILE"]).read().strip())


def firing(alertname, **labels):
    alerts = httpx.get(PROMETHEUS + "/api/v1/alerts", timeout=5).json()["data"]["alerts"]
    return any(
        a["labels"]["alertname"] == alertname
        and a["state"] == "firing"
        and all(a["labels"].get(k) == v for k, v in labels.items())
        for a in alerts
    )


@pytest.mark.runtime
def test_monitoring_profile_scrapes_rules_and_dashboard():
    targets = httpx.get(PROMETHEUS + "/api/v1/targets", timeout=5).json()["data"]["activeTargets"]
    health = {t["labels"]["job"]: t["health"] for t in targets}
    assert {health.get(job) for job in ("connect", "kafka", "connect-status")} == {"up"}
    groups = httpx.get(PROMETHEUS + "/api/v1/rules", timeout=5).json()["data"]["groups"]
    rules = {r["name"] for g in groups if g["name"] == "tohaku-cdc" for r in g["rules"]}
    assert (
        len(rules) == 13
        and {"CdcRegistryUnavailable", "CdcConnectorStalledWhileRunning", "CdcRegistryBackupStale"}
        <= rules
    )
    assert httpx.get(GRAFANA + "/api/health", timeout=5).json()["database"] == "ok"
    dashboard = httpx.get(
        GRAFANA + "/api/dashboards/uid/tohaku-cdc", auth=grafana_auth(), timeout=5
    ).json()
    assert dashboard["meta"]["provisioned"] is True and dashboard["dashboard"]["panels"]


@pytest.mark.runtime
def test_status_exporter_outage_turns_dashboard_and_alert_red():
    compose("stop", "connect-status-exporter")
    try:
        deadline = time.monotonic() + 150
        while not firing("CdcTargetDown", job="connect-status"):
            assert time.monotonic() < deadline, "CdcTargetDown did not fire within 150s"
            time.sleep(5)
        up = httpx.get(
            PROMETHEUS + "/api/v1/query", params={"query": 'up{job="connect-status"}'}, timeout=5
        ).json()
        assert up["data"]["result"][0]["value"][1] == "0"
    finally:
        compose("start", "connect-status-exporter")


@pytest.mark.runtime
def test_core_keeps_running_with_monitoring_stopped():
    compose("stop", *MONITORING)
    try:
        assert httpx.get(CONNECT + "/connectors", timeout=5).status_code == 200
        with pytest.raises(httpx.HTTPError):
            httpx.get(PROMETHEUS + "/-/ready", timeout=2)
    finally:
        compose("start", *MONITORING)


@pytest.mark.source
def test_failed_task_is_failed_in_status_and_metrics(cdc, policy):
    from tohaku_cdc.connector import render_connector

    # Connect validates connectivity on PUT, so fail at task start instead: with
    # publication.autocreate.mode=disabled a missing publication is a fatal task error.
    config = render_connector(cdc.settings, policy) | {
        "publication.name": cdc.settings.publication_name + "_absent"
    }
    cdc.api.put_config(cdc.settings.connector_name, config)
    deadline = time.monotonic() + 120

    def current():
        # /status answers 404 for a moment after PUT /config; that is "no task yet", not FAILED.
        try:
            return read_status(cdc.settings, cdc.api)
        except CdcError:
            return None

    status = current()
    while status is None or "FAILED" not in status.task_states:
        assert time.monotonic() < deadline, "Task did not fail on an unreachable source"
        time.sleep(1)
        status = current()
    assert status.reason is not None and status.caught_up is not True
    with pytest.raises(CdcError):
        wait_ready(cdc.settings, cdc.api, 10)
    metrics = collect_status(
        StatusSettings(cdc.settings.connect_url, cdc.settings.connector_name), cdc.api
    )
    assert 'state="FAILED"} 1' in metrics and "tohaku_connect_status_scrape_success 1" in metrics
    assert metrics != render_status_metrics(None, False, connector_name=cdc.settings.connector_name)


@pytest.mark.runtime
def test_registry_pause_turns_metric_and_alert_red():
    """A hanging registry (not just a stopped one) must show as down and fire CdcRegistryUnavailable."""

    def registry_up():
        result = httpx.get(
            PROMETHEUS + "/api/v1/query", params={"query": "tohaku_registry_up"}, timeout=5
        ).json()["data"]["result"]
        return result[0]["value"][1] if result else None

    deadline = time.monotonic() + 60
    while registry_up() != "1":
        assert time.monotonic() < deadline, "tohaku_registry_up never reached 1"
        time.sleep(5)
    compose("pause", "registry")
    try:
        deadline = time.monotonic() + 180
        while not firing("CdcRegistryUnavailable"):
            assert time.monotonic() < deadline, "CdcRegistryUnavailable did not fire within 180s"
            time.sleep(5)
        assert registry_up() == "0"
    finally:
        compose("unpause", "registry")
    deadline = time.monotonic() + 90
    while registry_up() != "1":
        assert time.monotonic() < deadline, "tohaku_registry_up did not recover"
        time.sleep(5)
