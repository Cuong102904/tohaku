"""How dbt is triggered (data-driven, spec 2026-11-12 section 4.4b) and the dbt concurrency
guard (no stack)."""

from pathlib import Path

import yaml
from dagster import DagsterInstance

from tohaku_lake.assets_dbt import (
    DBT_CONCURRENCY_TAG,
    DBT_POOL,
    DBT_RUN_TAGS,
    dbt_vars,
    lake_dbt,
    lake_dbt_job,
)

DAGSTER_YAML = Path(__file__).resolve().parents[2] / "dagster.yaml"


def test_dbt_vars_carry_only_the_schema_prefix():
    assert dbt_vars("test_abc123_") == {"schema_prefix": "test_abc123_"}
    assert dbt_vars("") == {"schema_prefix": ""}


def test_job_runs_carry_the_concurrency_tag():
    assert lake_dbt_job.tags[DBT_CONCURRENCY_TAG] == "1"
    assert DBT_CONCURRENCY_TAG == "tohaku/dbt-lake"


def test_sensor_runs_carry_the_same_tags_as_the_job():
    # The automation sensor launches the loads: without these tags a failed load is never retried
    # and a hung one is never stopped.
    from tohaku_lake.definitions import lake_automation_sensor

    assert lake_automation_sensor.run_tags == DBT_RUN_TAGS
    assert dict(lake_dbt_job.tags) == DBT_RUN_TAGS
    assert DBT_RUN_TAGS["dagster/max_runtime"] == "1800"
    assert int(DBT_RUN_TAGS["dagster/max_retries"]) > 0


def test_instance_config_enables_run_retries():
    config = yaml.safe_load(DAGSTER_YAML.read_text())
    assert config["run_retries"]["enabled"] is True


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


# -- lake_checks_job: checks run even when dbt fails (spec 2026-11-12 section 4.4) ----------------


def test_checks_job_selects_only_checks():
    from tohaku_lake.checks import ALL_CHECKS
    from tohaku_lake.definitions import defs

    job = defs.resolve_job_def("lake_checks_job")
    check_keys = {key for check in ALL_CHECKS for key in check.check_keys}
    assert job.asset_layer.asset_graph.asset_check_keys >= check_keys
    executed = job.asset_layer.executable_asset_keys
    assert not any(key.path[0] in ("events", "core") for key in executed)


def test_checks_schedule_offset():
    from tohaku_lake.definitions import defs

    schedule = defs.resolve_schedule_def("lake_checks_schedule")
    assert schedule.cron_schedule == "5-59/10 * * * *"
    assert schedule.execution_timezone == "UTC"


def test_dbt_models_are_eager():
    for key in lake_dbt.keys:
        condition = lake_dbt.specs_by_key[key].automation_condition
        assert condition is not None, key
        assert "eager" in (condition.get_label() or condition.name or "").lower(), key


def test_no_time_schedule_for_dbt():
    from tohaku_lake.definitions import defs

    names = {schedule.name for schedule in defs.schedules}
    assert "lake_dbt_schedule" not in names
    assert "raw_observe_schedule" in names
