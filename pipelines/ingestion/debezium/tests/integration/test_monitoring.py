"""CDC-12: the optional monitoring profile. Prometheus must see every target and rule, the dashboard
must only use metrics that exist, and Connect's own JMX must report connector and task status.

Run through `scripts/test-stack.sh monitoring`, which also proves the core keeps working with the
profile switched off."""

import os
import re
import time
from pathlib import Path

import httpx
import pytest
from conftest import load_test_source_settings  # tests/integration/conftest.py

from support import CdcEnv

pytestmark = pytest.mark.source
PROMETHEUS = os.environ.get("TOHAKU_PROMETHEUS_URL", "http://prometheus:9090")
GRAFANA = os.environ.get("TOHAKU_GRAFANA_URL", "http://grafana:3000")
GRAFANA_PASSWORD = Path(os.environ.get("TOHAKU_GRAFANA_PASSWORD_FILE", "/run/secrets/grafana-password"))
CONNECT_JMX = os.environ.get("TOHAKU_CONNECT_JMX_URL", "http://connect:9404/metrics")
EXPECTED_ALERTS = {"CdcTargetDown", "CdcTaskFailed", "CdcStatusUnavailable", "CdcSlotMissing", "CdcSlotWalLost",
                   "CdcSlotSafeWalLow", "CdcQueueHigh", "CdcSourceLagHigh"}


@pytest.fixture(autouse=True)
def _needs_a_test_source():
    load_test_source_settings()  # skips with "BLOCKED: ..." when no test source was handed over


@pytest.fixture(scope="module")
def live():
    env = CdcEnv(load_test_source_settings(), suffix="mon")
    env.start()
    env.wait_ready()
    yield env
    env.stop()


def _series(text: str, name: str) -> list[str]:
    return [line for line in text.splitlines() if line.startswith(name + "{")]


def _prometheus(path: str) -> dict:
    return httpx.get(f"{PROMETHEUS}{path}", timeout=10).json()["data"]


def test_connect_jmx_reports_connector_and_task_status(live):
    name = live.settings.connector_name
    text = httpx.get(CONNECT_JMX, timeout=10).text
    assert any(f'connector="{name}"' in s and 'status="running"' in s for s in _series(text, "tohaku_connect_connector_status"))
    assert any(f'connector="{name}"' in s and 'status="running"' in s and 'task="0"' in s
               for s in _series(text, "tohaku_connect_task_status"))

    base = f"{live.api._base}/connectors/{name}"
    httpx.put(f"{base}/pause", timeout=10)
    try:
        time.sleep(6)
        text = httpx.get(CONNECT_JMX, timeout=10).text
        mine = [s for s in _series(text, "tohaku_connect_connector_status") if f'connector="{name}"' in s]
        assert mine and all('status="paused"' in s for s in mine), "a paused connector must not keep its old green state"
    finally:
        httpx.put(f"{base}/resume", timeout=10)
    live.wait_ready(120)


def test_prometheus_scrapes_every_target():
    targets = _prometheus("/api/v1/targets")["activeTargets"]
    assert {t["labels"]["job"] for t in targets} == {"kafka", "connect", "postgres-exporter"}
    assert [t["labels"]["job"] for t in targets if t["health"] != "up"] == []


def test_every_alert_rule_is_loaded():
    groups = _prometheus("/api/v1/rules")["groups"]
    assert {r["name"] for g in groups for r in g["rules"]} == EXPECTED_ALERTS


def test_the_slot_metrics_the_rules_rely_on_exist(live):
    deadline = time.monotonic() + 90
    wanted = {"pg_replication_slot_slot_is_active", "pg_replication_slot_wal_status",
              "pg_replication_slot_safe_wal_size_bytes", "pg_replication_slot_slot_confirmed_flush_lsn"}
    while time.monotonic() < deadline:
        names = set(_prometheus("/api/v1/label/__name__/values"))
        if wanted <= names:
            return
        time.sleep(5)
    pytest.fail(f"missing slot metrics: {sorted(wanted - names)}")


def test_the_dashboard_is_provisioned_and_uses_only_existing_metrics(live):
    password = GRAFANA_PASSWORD.read_text().strip()
    response = httpx.get(f"{GRAFANA}/api/dashboards/uid/tohaku-cdc", auth=("admin", password), timeout=10)
    assert response.status_code == 200 and response.json()["meta"]["provisioned"] is True
    exprs = [t["expr"] for p in response.json()["dashboard"]["panels"] for t in p["targets"]]
    used = {m for e in exprs for m in re.findall(r"[a-zA-Z_:][a-zA-Z0-9_:]*", re.sub(r"\{[^}]*\}|\[[^\]]*\]", "", e))
            if m.startswith(("tohaku_", "pg_", "jvm_", "debezium_"))}

    deadline, missing = time.monotonic() + 90, used
    while time.monotonic() < deadline and missing:
        missing = used - set(_prometheus("/api/v1/label/__name__/values"))
        if missing:
            time.sleep(5)
    assert not missing, f"the dashboard refers to metrics that do not exist: {sorted(missing)}"
    assert used, "the dashboard must query something"
