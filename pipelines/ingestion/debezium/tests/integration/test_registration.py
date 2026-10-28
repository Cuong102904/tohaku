"""Register the connector against the handed-over TEST source and a running Connect.

The connector is created ONCE for the whole module and removed once at the end. Deleting and
re-creating the same connector name in quick succession can leave Kafka Connect's exactly-once
fencing state for that name broken (see docs/research/2026-10-28-cdc-slice-2-findings.md), so tests here
never do that.
"""

import time
from pathlib import Path

import httpx
import pytest
from conftest import load_test_source_settings  # tests/integration/conftest.py

from tohaku_cdc.bootstrap import bootstrap_source
from tohaku_cdc.connect_api import ConnectClient
from tohaku_cdc.connector import connector_owns_slot, register
from tohaku_cdc.policy import load_policy
from tohaku_cdc.settings import CdcError
from tohaku_cdc.source import connect_source
from tohaku_cdc.status import wait_ready

pytestmark = pytest.mark.source
POLICY = Path(__file__).resolve().parents[2] / "connectors" / "column-policy.yaml"


def _offsets(api, settings) -> dict:
    return httpx.get(f"{api._base}/connectors/{settings.connector_name}/offsets", timeout=10).json()


def _lsn(offsets: dict) -> int:
    return int(offsets["offsets"][0]["offset"]["lsn"])


def _drop_own_slot(settings) -> None:
    admin = connect_source(settings, as_admin=True)
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:  # the slot is released a moment after the connector stops
            row = admin.execute("SELECT active FROM pg_replication_slots WHERE slot_name = %s",
                                (settings.slot_name,)).fetchone()
            if not row or not row[0]:
                break
            time.sleep(1)
        admin.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = %s",
                      (settings.slot_name,))
    finally:
        admin.close()


@pytest.fixture(scope="module")
def run():
    settings, policy = load_test_source_settings(), load_policy(POLICY)
    with httpx.Client() as http:
        api = ConnectClient(settings.connect_url, http)
        assert bootstrap_source(
            settings, policy, slot_owner_verified=lambda: connector_owns_slot(settings, api)).ok
        assert register(settings, policy, api) == "created"
        yield settings, policy, api
        httpx.delete(f"{api._base}/connectors/{settings.connector_name}", timeout=30)
        _drop_own_slot(settings)


def test_second_register_is_unchanged_and_progress_is_kept(run):
    settings, policy, api = run
    wait_ready(settings, api, timeout_s=180)
    before = _offsets(api, settings)
    assert register(settings, policy, api) == "unchanged"
    wait_ready(settings, api, timeout_s=60)
    assert _lsn(_offsets(api, settings)) >= _lsn(before), "registering again must not move the offset backwards"

    conn = connect_source(settings)
    try:
        slot = conn.execute("SELECT slot_name, plugin FROM pg_replication_slots WHERE slot_name = %s",
                            (settings.slot_name,)).fetchone()
    finally:
        conn.close()
    assert slot == (settings.slot_name, "pgoutput")


def test_a_paused_connector_is_never_ready(run):
    settings, _, api = run
    wait_ready(settings, api, timeout_s=180)
    base = f"{api._base}/connectors/{settings.connector_name}"
    httpx.put(f"{base}/pause", timeout=10)
    try:
        with pytest.raises(CdcError) as exc:
            wait_ready(settings, api, timeout_s=8)
        assert exc.value.code == "READY_TIMEOUT" and "PAUSED" in exc.value.public_message
    finally:
        httpx.put(f"{base}/resume", timeout=10)
    wait_ready(settings, api, timeout_s=120)
