"""How dbt is triggered (data-driven, spec 2026-11-12 section 4.4b) and the dbt concurrency
guard (no stack)."""

from pathlib import Path

import yaml
from dagster import AssetKey, DagsterInstance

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
    verify_job = defs.resolve_job_def("recon_verify_job")
    check_keys = {key for check in ALL_CHECKS for key in check.check_keys}
    covered = (
        job.asset_layer.asset_graph.asset_check_keys
        | verify_job.asset_layer.asset_graph.asset_check_keys
    )
    assert covered >= check_keys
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


# -- manifest freshness (the asset graph comes from the manifest) ---------------------------------


def _project(tmp_path: Path) -> tuple[Path, Path]:
    import os

    (tmp_path / "models").mkdir()
    model = tmp_path / "models" / "events.sql"
    model.write_text("select 1")
    (tmp_path / "target").mkdir()
    manifest = tmp_path / "target" / "manifest.json"
    manifest.write_text("{}")
    os.utime(model, (1_000, 1_000))
    os.utime(manifest, (2_000, 2_000))
    return model, manifest


def test_manifest_missing_is_stale(tmp_path):
    from tohaku_lake.assets_dbt import manifest_is_stale

    assert manifest_is_stale(tmp_path, tmp_path / "target" / "manifest.json")


def test_manifest_newer_than_sources_is_fresh(tmp_path):
    import os

    from tohaku_lake.assets_dbt import manifest_is_stale

    _model, manifest = _project(tmp_path)
    run_artefact = tmp_path / "target" / "run-abc" / "run_results.json"
    run_artefact.parent.mkdir()
    run_artefact.write_text("{}")
    os.utime(run_artefact, (3_000, 3_000))  # dbt output never counts as a source change
    assert not manifest_is_stale(tmp_path, manifest)


def test_manifest_older_than_a_model_is_stale(tmp_path):
    import os

    from tohaku_lake.assets_dbt import manifest_is_stale

    model, manifest = _project(tmp_path)
    os.utime(model, (3_000, 3_000))
    assert manifest_is_stale(tmp_path, manifest)


# -- fraud_dbt (spec 2026-12-10 Lát A §5.5) -------------------------------------------------------


def test_no_dbt_node_belongs_to_two_assets():
    from tohaku_lake.assets_dbt import fraud_dbt, recon_dbt

    keys = [set(asset.keys) for asset in (lake_dbt, recon_dbt, fraud_dbt)]
    assert not (keys[0] & keys[1]) and not (keys[0] & keys[2]) and not (keys[1] & keys[2])
    assert AssetKey(["core", "fraud_report"]) in keys[2]


def test_fraud_dbt_runs_on_landing_not_on_cdc():
    import dagster as dg

    from tohaku_lake.assets_dbt import fraud_dbt

    fraud = AssetKey(["core", "fraud_report"])
    upstream = [
        dg.AssetSpec(["core", "stg_payment_attempt"]),
        dg.AssetSpec(["raw", "fraud_report_line"]),
        dg.AssetSpec(["raw", "landing_file"]),
    ]
    with dg.instance_for_test() as instance:
        cursor = None

        def requested_after(update: AssetKey) -> bool:
            nonlocal cursor
            instance.report_runless_asset_event(dg.AssetMaterialization(update))
            result = dg.evaluate_automation_conditions(
                defs=[fraud_dbt.specs_by_key[fraud], *upstream], instance=instance, cursor=cursor
            )
            cursor = result.cursor
            return result.get_num_requested(fraud) > 0

        # First tick: everything is new; settle it, then probe one upstream at a time.
        requested_after(AssetKey(["raw", "landing_file"]))
        instance.report_runless_asset_event(dg.AssetMaterialization(fraud))
        assert not requested_after(AssetKey(["core", "stg_payment_attempt"]))
        assert requested_after(AssetKey(["raw", "fraud_report_line"]))


def test_fee_marts_are_their_own_asset_and_not_part_of_recon_dbt():
    from tohaku_lake.assets_dbt import fee_dbt, recon_dbt

    fee_keys = {key.to_user_string() for key in fee_dbt.keys}
    assert fee_keys == {
        "marts/fee_cost",
        "marts/fee_variance",
        "marts/fee_revenue",
        "marts/fee_margin_daily",
    }
    # recon_dbt selects tag:recon; a mart failure must never block record_recon_run
    assert not any(key.path[0] == "marts" for key in recon_dbt.keys)
    assert not (set(recon_dbt.keys) & set(fee_dbt.keys))


def test_fee_marts_have_no_automation_condition():
    from tohaku_lake.assets_dbt import fee_dbt

    assert all(spec.automation_condition is None for spec in fee_dbt.specs)


def test_recon_fee_job_runs_recon_first_and_carries_the_recon_tags():
    from tohaku_lake.assets_dbt import RECON_DBT_RUN_TAGS, recon_fee_dbt_job
    from tohaku_lake.definitions import recon_dbt_daily

    assert dict(recon_fee_dbt_job.tags) == RECON_DBT_RUN_TAGS
    assert recon_dbt_daily.job_name == "recon_fee_dbt_job"
    from tohaku_lake.definitions import defs

    resolved = defs.resolve_job_def("recon_fee_dbt_job")
    graph_assets = {key.to_user_string() for key in resolved.asset_layer.executable_asset_keys}
    assert {
        "core/recon_internal",
        "marts/fee_cost",
        "marts/fee_variance",
        "marts/fee_revenue",
        "marts/fee_margin_daily",
    } <= graph_assets
    fee_deps = next(deps for node, deps in resolved.dependencies.items() if node.name == "fee_dbt")
    assert any(dep.node == "recon_dbt" for dep in fee_deps.values())


def test_fee_dbt_reads_the_as_of_of_the_latest_recon_run(monkeypatch):
    from datetime import date

    from tohaku_lake import assets_dbt
    from tohaku_lake.resources import LakeResource

    lake = LakeResource(
        trino_url="http://unused",
        kafka_bootstrap="x",
        topic_prefix="p",
        sink_connector="s",
        schema_prefix="test_x_",
    )
    seen = []
    monkeypatch.setattr(
        assets_dbt.trino, "query", lambda sql, url: seen.append(sql) or [(date(2026, 4, 6),)]
    )
    assert assets_dbt.recon_as_of(lake) == "2026-04-06"
    assert "test_x_core.recon_run_input" in seen[0]


def test_fee_dbt_refuses_a_recon_run_that_was_not_committed(monkeypatch):
    import pytest

    from tohaku_lake import assets_dbt
    from tohaku_lake.resources import LakeResource

    lake = LakeResource(
        trino_url="http://unused",
        kafka_bootstrap="x",
        topic_prefix="p",
        sink_connector="s",
        schema_prefix="test_x_",
    )
    seen = []
    monkeypatch.setattr(assets_dbt.trino, "query", lambda sql, url: seen.append(sql) or [(None,)])
    with pytest.raises(RuntimeError, match="recon_run"):
        assets_dbt.recon_as_of(lake)
    assert "test_x_core.recon_run r ON r.run_id = i.run_id" in seen[0]


def test_recon_marts_are_their_own_asset_and_not_part_of_recon_dbt():
    from tohaku_lake.assets_dbt import recon_dbt, recon_mart_dbt

    keys = {key.to_user_string() for key in recon_mart_dbt.keys}
    assert keys == {
        "marts/fct_recon_event",
        "marts/fct_recon_file_line",
        "marts/recon_open_item",
        "marts/kpi_recon_01",
        "marts/kpi_recon_02",
        "marts/kpi_recon_03",
        "marts/kpi_recon_04",
        "marts/kpi_recon_05",
        "marts/recon_break_list",
    }
    # recon_dbt selects tag:recon; a mart failure must never block record_recon_run
    assert not any(key.path[0] == "marts" for key in recon_dbt.keys)


def test_recon_marts_have_no_automation_condition_and_their_own_group():
    from tohaku_lake.assets_dbt import recon_mart_dbt

    assert all(spec.automation_condition is None for spec in recon_mart_dbt.specs)
    assert {spec.group_name for spec in recon_mart_dbt.specs} == {"recon_mart"}


def test_recon_fee_job_runs_the_recon_marts_after_recon():
    from tohaku_lake.definitions import defs

    resolved = defs.resolve_job_def("recon_fee_dbt_job")
    graph_assets = {key.to_user_string() for key in resolved.asset_layer.executable_asset_keys}
    assert {"core/recon_internal", "marts/fct_recon_event", "marts/kpi_recon_03"} <= graph_assets


def test_recon_marts_and_fee_marts_do_not_overlap():
    from tohaku_lake.assets_dbt import fee_dbt, perf_dbt, recon_mart_dbt

    mart_keys = set(recon_mart_dbt.keys)
    assert not mart_keys & set(fee_dbt.keys)
    assert not mart_keys & set(perf_dbt.keys)


def test_recon_mart_dbt_builds_with_the_as_of_of_the_last_committed_recon_run(monkeypatch):
    from datetime import date

    from tohaku_lake import assets_dbt
    from tohaku_lake.resources import LakeResource

    lake = LakeResource(
        trino_url="http://unused",
        kafka_bootstrap="x",
        topic_prefix="p",
        sink_connector="s",
        schema_prefix="test_x_",
    )
    monkeypatch.setattr(assets_dbt.trino, "query", lambda sql, url: [(date(2026, 4, 6),)])
    calls = []

    class FakeInvocation:
        def stream(self):
            return iter(())

    class FakeDbt:
        def cli(self, args, context):
            calls.append(args)
            return FakeInvocation()

    import dagster as dg

    ctx = dg.build_asset_context()
    list(assets_dbt.recon_mart_dbt.op.compute_fn.decorated_fn(ctx, FakeDbt(), lake))
    assert calls[0][0] == "build"
    import json

    assert json.loads(calls[0][2])["as_of"] == "2026-04-06"


# -- disp_dbt (spec S12 refund/dispute analytics) --------------------------------------------------


def test_disp_assets_disjoint():
    from tohaku_lake.assets_dbt import disp_dbt, fee_dbt, perf_dbt, recon_mart_dbt

    disp_keys = set(disp_dbt.keys)
    assert disp_keys
    for other in (perf_dbt, fee_dbt, recon_mart_dbt, lake_dbt):
        assert not disp_keys & set(other.keys)
    assert {spec.group_name for spec in disp_dbt.specs} == {"disp"}
    assert all(spec.automation_condition is None for spec in disp_dbt.specs)


def test_disp_schedule_registered():
    from tohaku_lake.assets_dbt import RECON_DBT_RUN_TAGS
    from tohaku_lake.definitions import defs, disp_dbt_daily, perf_dbt_daily

    assert disp_dbt_daily in defs.schedules
    assert disp_dbt_daily.job_name == "disp_dbt_job"
    assert disp_dbt_daily.cron_schedule != perf_dbt_daily.cron_schedule
    assert disp_dbt_daily.execution_timezone == "Asia/Ho_Chi_Minh"
    assert dict(defs.resolve_job_def("disp_dbt_job").tags) == RECON_DBT_RUN_TAGS
