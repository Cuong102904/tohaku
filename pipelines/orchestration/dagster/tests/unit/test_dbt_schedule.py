"""The 10-minute schedule and the dbt concurrency guard (no stack)."""

from dataclasses import dataclass
from pathlib import Path

import yaml
from dagster import DagsterInstance, RunRequest, SkipReason

from tohaku_lake.assets_dbt import (
    DBT_CONCURRENCY_TAG,
    DBT_POOL,
    dbt_vars,
    evaluate_lake_schedule,
    lake_dbt_job,
    lake_dbt_schedule,
)

DAGSTER_YAML = Path(__file__).resolve().parents[2] / "dagster.yaml"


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


def test_schedule_requests_a_run_when_idle():
    instance = FakeInstance([])
    request = evaluate_lake_schedule(instance)
    assert isinstance(request, RunRequest)
    assert instance.filters.job_name == "lake_dbt_job"
    # CANCELING: the run may still be writing until its process stops.
    assert {s.value for s in instance.filters.statuses} == {
        "QUEUED",
        "STARTING",
        "STARTED",
        "CANCELING",
    }


def test_schedule_skips_while_a_run_is_in_flight():
    instance = FakeInstance([FakeRun("abcdef0123456789")])
    result = evaluate_lake_schedule(instance)
    assert isinstance(result, SkipReason)
    assert "abcdef01" in result.skip_message


def test_schedule_runs_every_ten_minutes_in_utc():
    assert lake_dbt_schedule.cron_schedule == "*/10 * * * *"
    assert lake_dbt_schedule.execution_timezone == "UTC"


def test_dbt_vars_carry_only_the_schema_prefix():
    assert dbt_vars("test_abc123_") == {"schema_prefix": "test_abc123_"}
    assert dbt_vars("") == {"schema_prefix": ""}


def test_job_runs_carry_the_concurrency_tag():
    assert lake_dbt_job.tags[DBT_CONCURRENCY_TAG] == "1"
    assert DBT_CONCURRENCY_TAG == "tohaku/dbt-lake"


def test_instance_config_queues_runs_and_limits_the_tag_and_pool_to_one(tmp_path, monkeypatch):
    # Storage is Postgres (checked in test_instance_config.py); the queue and concurrency rules
    # are read here from a local copy that keeps the default local storage.
    config = yaml.safe_load(DAGSTER_YAML.read_text())
    config.pop("storage")
    (tmp_path / "dagster.yaml").write_text(yaml.safe_dump(config))
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))
    instance = DagsterInstance.get()
    try:
        assert type(instance.run_coordinator).__name__ == "QueuedRunCoordinator"
        config = instance.get_concurrency_config()
        limits = config.run_queue_config.tag_concurrency_limits
        assert {"key": DBT_CONCURRENCY_TAG, "limit": 1} in [dict(limit) for limit in limits]
        assert config.pool_config.default_pool_limit == 1  # pool dbt_lake
        assert DBT_POOL == "dbt_lake"
    finally:
        instance.dispose()
