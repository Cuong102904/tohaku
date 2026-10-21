"""AV-09: the registry hangs or refuses connections while the connector streams.

Phases are driven by test-stack.sh registry. The registry is on the connector's data path, so these
tests record what the pipeline does (it can stall with the task still RUNNING) and require only that
nothing is lost or duplicated once the registry is back. With TOHAKU_PROMETHEUS_URL set (alert check
mode of the wrapper) the stall must also raise CdcRegistryUnavailable and CdcConnectorStalledWhileRunning.
"""

import os
import time

import httpx
import pytest
from recovery import write_evidence
from test_recovery import AMOUNTS, attempt_key, run_outage

from tohaku_cdc.avro import read_raw_messages

pytestmark = pytest.mark.fault
MIN_DOWN_S = 20


def table_messages(cdc):
    topic = cdc.settings.topic_prefix + ".public.payment_attempt"
    return len(list(read_raw_messages(cdc.settings.kafka_bootstrap, [topic], 60)))


def task_state(cdc):
    tasks = (
        cdc.api.client.get(f"{cdc.api.base_url}/connectors/{cdc.settings.connector_name}/status")
        .json()
        .get("tasks", [])
    )
    return tasks[0]["state"] if tasks else "NONE"


def firing(alertname):
    alerts = httpx.get(os.environ["TOHAKU_PROMETHEUS_URL"] + "/api/v1/alerts", timeout=5).json()[
        "data"
    ]["alerts"]
    return any(a["labels"]["alertname"] == alertname and a["state"] == "firing" for a in alerts)


def wait_task(cdc, wanted, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if task_state(cdc) == wanted:
            return True
        time.sleep(2)
    return False


def restart_task(cdc):
    cdc.api.client.post(
        f"{cdc.api.base_url}/connectors/{cdc.settings.connector_name}/restart",
        params={"includeTasks": "true", "onlyFailed": "false"},
    )


def observe_outage(cdc, name):
    """Write phase, registry down: warm-cache changes, then a task restart (cold cache) and more changes."""
    key = attempt_key(cdc)
    before = table_messages(cdc)
    for amount in AMOUNTS:
        cdc.update_attempt(key["attempt_id"], key["merchant_id"], amount=amount)
    time.sleep(25)
    warm = table_messages(cdc) - before
    state_before_restart = task_state(cdc)
    # Restarting drops the converter's schema cache; the next change then needs the registry.
    restart_task(cdc)
    time.sleep(10)
    mark = table_messages(cdc)
    for amount in range(2001, 2011):
        cdc.update_attempt(key["attempt_id"], key["merchant_id"], amount=amount)
    time.sleep(30)
    observed = {
        "scenario": name,
        "messages_warm_cache": warm,
        "messages_cold_cache": table_messages(cdc) - mark,
        "task_before_restart": state_before_restart,
        "task_after_restart": task_state(cdc),
    }
    write_evidence(cdc.evidence_root, cdc.run_id, "outage", observed)
    if os.environ.get("TOHAKU_PROMETHEUS_URL") and name == "hang":
        deadline = time.monotonic() + 390
        wanted = {"CdcRegistryUnavailable", "CdcConnectorStalledWhileRunning"}
        seen = set()
        while seen != wanted and time.monotonic() < deadline:
            seen |= {a for a in wanted if firing(a)}
            time.sleep(5)
        write_evidence(cdc.evidence_root, cdc.run_id, "alerts", {"firing": sorted(seen)})
        assert seen == wanted, f"Alerts missing during the registry hang: {sorted(wanted - seen)}"


def assert_alive_after_recovery(cdc):
    """Registry back: the task must run again (by itself, or after the documented restart) and carry a new change."""
    key = attempt_key(cdc)
    by_itself = wait_task(cdc, "RUNNING", 60)
    if not by_itself:
        restart_task(cdc)
        assert wait_task(cdc, "RUNNING", 90), "Task did not return to RUNNING after a restart"
    cdc.update_attempt(key["attempt_id"], key["merchant_id"], amount=5000)
    events = cdc.events_until(
        lambda es: any(e.key == key and e.op == "u" and e.after["amount"] == 5000 for e in es), 180
    )
    write_evidence(
        cdc.evidence_root,
        cdc.run_id,
        "recovery",
        {"recovered_by_itself": by_itself, "events": len(events)},
    )


def run(cdc, policy, name):
    if cdc.phase == "write":
        observe_outage(cdc, name)
        return
    run_outage(cdc, policy, "registry", MIN_DOWN_S)
    assert_alive_after_recovery(cdc)


def test_registry_hang_stalls_then_recovers(phased, policy):
    """Registry paused (requests hang): recorded behaviour, then every committed change arrives once, in order."""
    run(phased, policy, "hang")


def test_registry_stop_refuses_then_recovers(phased, policy):
    """Registry stopped (connection refused): recorded behaviour, then no loss and no duplicates."""
    run(phased, policy, "stop")
