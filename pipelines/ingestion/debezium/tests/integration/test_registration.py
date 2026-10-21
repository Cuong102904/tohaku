"""Source acceptance; BLOCKED until isolated Task 5 source handoff."""

import pytest
from tohaku_cdc.connector import register
from tohaku_cdc.status import wait_ready
from tohaku_cdc.settings import CdcError

pytestmark = pytest.mark.source


def test_registration_preserves_slot_and_offsets(source_db, cdc, api, policy):
    cdc.assert_safe()
    settings = cdc.settings
    assert register(settings, policy, api) == "created"
    assert wait_ready(settings, api).caught_up

    def slot():
        return source_db.execute(
            "SELECT slot_name,active_pid,restart_lsn::text,confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=%s",
            (settings.slot_name,),
        ).fetchone()

    before = slot()
    offsets = api.client.get(
        api.base_url + "/connectors/" + settings.connector_name + "/offsets"
    ).json()
    assert register(settings, policy, api) == "unchanged"
    after = slot()
    assert before["slot_name"] == after["slot_name"]
    from tohaku_cdc.status import lsn_value

    assert lsn_value(after["confirmed_flush_lsn"]) >= lsn_value(before["confirmed_flush_lsn"])
    assert before["active_pid"] == after["active_pid"]
    later = api.client.get(
        api.base_url + "/connectors/" + settings.connector_name + "/offsets"
    ).json()
    assert offsets["offsets"] and later["offsets"]
    first = {str(item["partition"]): item["offset"] for item in offsets["offsets"]}
    second = {str(item["partition"]): item["offset"] for item in later["offsets"]}
    assert first.keys() == second.keys()
    for partition, offset in first.items():
        assert second[partition]["lsn"] >= offset["lsn"]
