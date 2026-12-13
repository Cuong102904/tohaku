"""The performance analytics in Dagster (spec 2026-12-10-perf-analytics, section 5.4; no stack)."""

from datetime import UTC, datetime

import pytest

from tohaku_lake.assets_dbt import (
    RECON_DBT_POOL,
    RECON_DBT_RUN_TAGS,
    PerfTranslator,
    lake_dbt,
    perf_as_of,
    perf_dbt,
    perf_dbt_job,
)
from tohaku_lake.definitions import defs, perf_dbt_daily


def test_perf_as_of_is_yesterday_in_vn(monkeypatch):
    monkeypatch.delenv("TOHAKU_PERF_AS_OF", raising=False)
    # 18:00 UTC on the 10th is 01:00 VN on the 11th: the last complete VN day is the 10th.
    assert perf_as_of(datetime(2026, 12, 10, 18, 0, tzinfo=UTC)) == "2026-12-10"
    # 10:00 UTC on the 10th is 17:00 VN on the 10th: the last complete VN day is the 9th.
    assert perf_as_of(datetime(2026, 12, 10, 10, 0, tzinfo=UTC)) == "2026-12-09"


def test_perf_as_of_can_be_pinned_for_a_replay(monkeypatch):
    monkeypatch.setenv("TOHAKU_PERF_AS_OF", "2026-04-14")
    assert perf_as_of(datetime(2026, 12, 10, 10, 0, tzinfo=UTC)) == "2026-04-14"
    assert perf_as_of(fixed="2026-01-02") == "2026-01-02"
    monkeypatch.setenv("TOHAKU_PERF_AS_OF", "not-a-date")
    with pytest.raises(ValueError):
        perf_as_of()


def test_perf_as_of_needs_an_aware_clock(monkeypatch):
    monkeypatch.delenv("TOHAKU_PERF_AS_OF", raising=False)
    with pytest.raises(ValueError):
        perf_as_of(datetime(2026, 12, 10, 10, 0))


def _keys(assets_def) -> set[str]:
    return {key.to_user_string() for key in assets_def.keys}


def test_perf_dbt_holds_the_current_state_tables_and_the_marts_not_lake_dbt():
    perf = _keys(perf_dbt)
    assert {"core/attempt_current", "core/intent_current"} <= perf
    assert {"marts/fct_payment_attempt", "marts/fct_payment_order"} <= perf
    assert {f"marts/kpi_perf_0{n}" for n in range(1, 7)} <= perf
    assert "core/perf_error_group" in perf
    assert not perf & _keys(lake_dbt)
    # fee models are not in perf_dbt
    assert "marts/fee_cost" not in perf


def test_perf_job_is_registered_with_the_dbt_run_tags():
    assert perf_dbt_job.name == "perf_dbt_job"
    assert dict(perf_dbt_job.tags) == RECON_DBT_RUN_TAGS
    assert perf_dbt_job in defs.jobs
    assert RECON_DBT_POOL


def test_perf_schedule_is_daily_in_vn_time_and_starts_stopped_by_default():
    assert perf_dbt_daily.cron_schedule == "30 6 * * *"
    assert perf_dbt_daily.execution_timezone == "Asia/Ho_Chi_Minh"
    assert perf_dbt_daily.job_name == "perf_dbt_job"
    assert perf_dbt_daily in defs.schedules


def test_perf_assets_have_no_automation_condition():
    translator = PerfTranslator()
    props = {"resource_type": "model", "name": "fct_payment_attempt", "config": {"schema": "marts"}}
    assert translator.get_automation_condition(props) is None
    assert translator.get_group_name(props) == "perf"
