"""Partition -> dbt window, the 10-minute schedule and the dbt concurrency guard (no stack)."""

import shutil
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import pytest
from dagster import DagsterInstance, RunRequest, SkipReason

from tohaku_lake.assets_dbt import (
    DAILY,
    DBT_CONCURRENCY_TAG,
    RANGE_END_TAG,
    RANGE_START_TAG,
    bronze_dbt_job,
    dbt_vars,
    evaluate_bronze_schedule,
    schedule_partition_keys,
)

DAGSTER_YAML = Path(__file__).resolve().parents[2] / "dagster.yaml"


def test_window_is_the_received_at_day_in_utc():
    start = datetime(2026, 11, 5, tzinfo=UTC)
    end = datetime(2026, 11, 6, tzinfo=UTC)
    assert dbt_vars("bronze", start, end) == {
        "schema": "bronze",
        "received_window_start": "2026-11-05 00:00:00 UTC",
        "received_window_end": "2026-11-06 00:00:00 UTC",
    }


def test_partitions_start_in_2026_and_include_today():
    assert DAILY.start.date().isoformat() == "2026-01-01"
    now = datetime.now(UTC)
    assert now.strftime("%Y-%m-%d") in DAILY.get_partition_keys(current_time=now)


@pytest.mark.parametrize("hour", [0, 9, 23])
def test_every_tick_covers_yesterday_and_today(hour):
    # A row the sink commits after midnight may still carry yesterday's received_at.
    assert schedule_partition_keys(datetime(2026, 11, 6, hour, 40, tzinfo=UTC)) == (
        "2026-11-05",
        "2026-11-06",
    )


def test_keys_follow_utc_not_the_local_zone():
    from zoneinfo import ZoneInfo

    local = datetime(2026, 11, 6, 2, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))  # 2026-11-05 19:00Z
    assert schedule_partition_keys(local) == ("2026-11-04", "2026-11-05")


@dataclass
class FakeRun:
    run_id: str


class FakeInstance:
    def __init__(self, runs):
        self.runs = runs
        self.filters = None

    def get_runs(self, filters=None, limit=None):
        self.filters = filters
        return self.runs


def test_schedule_requests_one_ranged_run_when_idle():
    instance = FakeInstance([])
    request = evaluate_bronze_schedule(instance, datetime(2026, 11, 6, 9, 10, tzinfo=UTC))
    assert isinstance(request, RunRequest)
    assert request.tags[RANGE_START_TAG] == "2026-11-05"
    assert request.tags[RANGE_END_TAG] == "2026-11-06"
    assert instance.filters.job_name == "bronze_dbt_job"
    # CANCELING: the run may still be writing until its process stops.
    assert {s.value for s in instance.filters.statuses} == {
        "QUEUED",
        "STARTING",
        "STARTED",
        "CANCELING",
    }


def test_schedule_skips_while_a_run_is_in_flight():
    instance = FakeInstance([FakeRun("abcdef0123456789")])
    result = evaluate_bronze_schedule(instance, datetime(2026, 11, 6, 9, 10, tzinfo=UTC))
    assert isinstance(result, SkipReason)
    assert "abcdef01" in result.skip_message


def test_job_runs_carry_the_concurrency_tag():
    assert bronze_dbt_job.tags[DBT_CONCURRENCY_TAG] == "1"


def test_instance_config_queues_runs_and_limits_the_tag_to_one(tmp_path, monkeypatch):
    shutil.copy(DAGSTER_YAML, tmp_path / "dagster.yaml")
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))
    instance = DagsterInstance.get()
    try:
        assert type(instance.run_coordinator).__name__ == "QueuedRunCoordinator"
        # The queue daemon reads the instance-level concurrency config.
        config = instance.get_concurrency_config()
        limits = config.run_queue_config.tag_concurrency_limits
        assert {"key": DBT_CONCURRENCY_TAG, "limit": 1} in [dict(limit) for limit in limits]
        assert config.pool_config.default_pool_limit == 1  # pool dbt_bronze
    finally:
        instance.dispose()
