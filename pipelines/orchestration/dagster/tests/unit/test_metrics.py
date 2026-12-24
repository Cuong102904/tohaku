"""The Dagster status exporter on an ephemeral instance (spec 2026-11-12 sections 4.4b, 4.5)."""

import json
from datetime import UTC, datetime, timedelta

import pytest
from dagster import (
    AssetCheckEvaluation,
    AssetCheckKey,
    AssetCheckSeverity,
    AssetKey,
    AssetMaterialization,
    AssetObservation,
    DagsterInstance,
    DagsterRunStatus,
    DataVersion,
    Failure,
    job,
    op,
)

from tohaku_lake.metrics import Sample, backup_samples, collect, render
from tohaku_lake.sources import SOURCE_TABLES

NOW = datetime(2026, 11, 12, 12, 0, tzinfo=UTC)


@pytest.fixture
def instance():
    with DagsterInstance.ephemeral() as instance:
        yield instance


def _values(samples, name):
    return {tuple(sorted(s.labels.items())): s.value for s in samples if s.name == name}


def _run_job(instance, name, fail=False, events=()):
    @op(name=f"{name}_op")
    def body(context):
        for event in events:
            context.log_event(event)
        if fail:
            raise Failure("boom")

    @job(name=name)
    def the_job():
        body()

    return the_job.execute_in_process(instance=instance, raise_on_error=False)


def test_collect_without_runs(instance):
    samples = collect(instance, NOW)
    assert {s.name for s in samples} == {"tohaku_lake_exporter_up"}
    assert samples[-1].value == 1


def test_last_success_and_failed(instance):
    ok = _run_job(instance, "maintenance")
    _run_job(instance, "maintenance", fail=True)
    samples = collect(instance, NOW)
    record = instance.get_run_record_by_id(ok.run_id)
    assert _values(samples, "tohaku_lake_job_last_success_timestamp_seconds")[
        (("job", "maintenance"),)
    ] == pytest.approx(record.end_time, abs=1e-3)
    assert _values(samples, "tohaku_lake_job_last_run_failed")[(("job", "maintenance"),)] == 1


def test_canceled_is_not_failed(instance):
    _run_job(instance, "maintenance", fail=True)
    run = instance.create_run_for_job(job_def=_job_def("maintenance"))
    instance.report_run_canceled(run)
    samples = collect(instance, NOW)
    assert instance.get_run_by_id(run.run_id).status == DagsterRunStatus.CANCELED
    assert _values(samples, "tohaku_lake_job_last_run_failed")[(("job", "maintenance"),)] == 0


def _job_def(name):
    @op(name=f"{name}_noop")
    def noop():
        return None

    @job(name=name)
    def the_job():
        noop()

    return the_job


def test_dbt_last_success_from_materialization(instance):
    _run_job(
        instance,
        "__ASSET_JOB",
        events=[AssetMaterialization(AssetKey(["events", t])) for t in SOURCE_TABLES],
    )
    newest = [
        instance.fetch_materializations(AssetKey(["events", t]), limit=1).records[0].timestamp
        for t in SOURCE_TABLES
    ]
    samples = collect(instance, NOW)
    assert _values(samples, "tohaku_lake_job_last_success_timestamp_seconds")[
        (("job", "lake_dbt"),)
    ] == pytest.approx(min(newest), abs=1e-3)


def _observe(instance, version):
    _run_job(
        instance,
        "raw_observe_job",
        events=[
            AssetObservation(
                AssetKey(["raw", "payment_intent"]),
                tags={"dagster/data_version": DataVersion(version).value},
            )
        ],
    )
    return instance.fetch_observations(AssetKey(["raw", "payment_intent"]), limit=1).records[0]


def _dbt_success(instance):
    _run_job(
        instance,
        "__ASSET_JOB",
        events=[AssetMaterialization(AssetKey(["events", t])) for t in SOURCE_TABLES],
    )


def _pending(instance):
    return _values(collect(instance, NOW), "tohaku_lake_raw_pending_since_timestamp_seconds")


def test_pending_ignores_missing_table(instance):
    _observe(instance, "none")
    _observe(instance, "none")
    assert _pending(instance) == {}


def test_pending_never_loaded(instance):
    _observe(instance, "none")
    first = _observe(instance, "10")
    _observe(instance, "10")
    assert _pending(instance)[(("table", "payment_intent"),)] == pytest.approx(
        first.timestamp, abs=1e-3
    )


def test_pending_after_last_load(instance):
    _observe(instance, "10")
    _dbt_success(instance)
    _observe(instance, "10")  # same data the load already read: nothing pending
    assert _pending(instance) == {}
    changed = _observe(instance, "11")
    _observe(instance, "11")
    assert _pending(instance)[(("table", "payment_intent"),)] == pytest.approx(
        changed.timestamp, abs=1e-3
    )
    _dbt_success(instance)
    assert _pending(instance) == {}


def test_check_failed(instance):
    key = AssetCheckKey(AssetKey(["events", "payment_intent"]), "sink_lag")
    _run_job(
        instance,
        "lake_checks_job",
        events=[
            AssetCheckEvaluation(
                asset_key=key.asset_key,
                check_name=key.name,
                passed=False,
                severity=AssetCheckSeverity.ERROR,
            )
        ],
    )
    samples = collect(instance, NOW)
    assert (
        _values(samples, "tohaku_lake_check_failed")[
            (("check", "sink_lag"), ("severity", "ERROR"), ("table", "payment_intent"))
        ]
        == 1
    )


def test_retention_from_observation(instance):
    _run_job(
        instance,
        "maintenance",
        events=[
            AssetObservation(
                AssetKey(["raw", "payment_intent"]), metadata={"expire_retention_hours": 202}
            )
        ],
    )
    samples = collect(instance, NOW)
    assert (
        _values(samples, "tohaku_lake_raw_expire_retention_hours")[(("table", "payment_intent"),)]
        == 202
    )


def test_render_format():
    text = render([Sample("m", {"b": 'x"y', "a": "1"}, 2.0), Sample("up", {}, 1.0)])
    assert text == 'm{a="1",b="x\\"y"} 2\nup 1\n'


def test_instance_error_sets_up_zero():
    class Broken:
        def get_run_records(self, *args, **kwargs):
            raise RuntimeError("db down")

    samples = collect(Broken(), NOW)
    assert [(s.name, s.value) for s in samples] == [("tohaku_lake_exporter_up", 0.0)]


def test_catalog_backup_age(tmp_path):
    for hours in (30, 2):
        created = (NOW - timedelta(hours=hours)).isoformat()
        (tmp_path / f"b{hours}.meta.json").write_text(json.dumps({"created_at": created}))
    samples = backup_samples(tmp_path, NOW)
    assert samples == [Sample("tohaku_lake_catalog_backup_age_seconds", {}, 2 * 3600)]


def test_catalog_backup_missing(tmp_path):
    assert backup_samples(tmp_path, NOW) == []
    assert backup_samples(None, NOW) == []


def test_no_table_matches_raw_observe():
    from tohaku_lake import metrics, raw_observe

    assert metrics.NO_TABLE == raw_observe.NO_TABLE


def test_metrics_does_not_import_assets_dbt():
    import sys

    sys.modules.pop("tohaku_lake.assets_dbt", None)
    import importlib

    import tohaku_lake.metrics as metrics

    importlib.reload(metrics)
    assert "tohaku_lake.assets_dbt" not in sys.modules


def test_metrics_render_landing_samples(instance):
    from tohaku_lake import metrics

    assert "landing_no_rejected_24h" in metrics.CHECK_NAMES
    assert "landing_fresh_ibis" in metrics.CHECK_NAMES
    assert "landing_fresh_bank_statement" in metrics.CHECK_NAMES

    newest_ts = datetime(2026, 4, 30, 23, 0, tzinfo=UTC).timestamp()
    _run_job(
        instance,
        "landing_ingest_job",
        events=[
            AssetMaterialization(
                AssetKey(["raw", "landing_file"]),
                metadata={
                    "rejected_files_by_connector": {"ibis": 2, "reference": 0},
                    "newest_loaded_timestamp_by_connector": {"ibis": newest_ts},
                    "newest_loaded_timestamp_by_source": {"ibis": newest_ts},
                    "rejected_files_by_source_reason": {"kestrel": {"schema_mismatch": 3}},
                },
            ),
            AssetCheckEvaluation(
                asset_key=AssetKey(["raw", "landing_file"]),
                check_name="landing_no_rejected_24h",
                passed=False,
                severity=AssetCheckSeverity.WARN,
            ),
            AssetCheckEvaluation(
                asset_key=AssetKey(["raw", "landing_file"]),
                check_name="landing_fresh_ibis",
                passed=False,
                severity=AssetCheckSeverity.ERROR,
            ),
        ],
    )
    samples = collect(instance, NOW)
    assert _values(samples, "tohaku_lake_landing_rejected_files_total") == {
        (("connector", "ibis"),): 2.0,
        (("connector", "reference"),): 0.0,
    }
    assert _values(samples, "tohaku_lake_landing_newest_file_timestamp_seconds") == {
        (("connector", "ibis"),): pytest.approx(newest_ts),
    }
    assert _values(samples, "tohaku_landing_last_file_age_seconds") == {
        (("source", "ibis"),): pytest.approx(
            (NOW - datetime.fromtimestamp(newest_ts, UTC)).total_seconds()
        ),
    }
    assert _values(samples, "tohaku_landing_rejected_total") == {
        (("reason", "schema_mismatch"), ("source", "kestrel")): 3.0,
    }
    check_values = _values(samples, "tohaku_lake_check_failed")
    assert (
        check_values[
            (("check", "landing_no_rejected_24h"), ("severity", "WARN"), ("table", "landing_file"))
        ]
        == 1.0
    )
    assert (
        check_values[
            (("check", "landing_fresh_ibis"), ("severity", "ERROR"), ("table", "landing_file"))
        ]
        == 1.0
    )
    rendered = render(samples)
    assert 'tohaku_lake_landing_rejected_files_total{connector="ibis"} 2' in rendered
    assert 'tohaku_lake_landing_newest_file_timestamp_seconds{connector="ibis"}' in rendered


def test_fx_streak_samples_respects_business_calendar() -> None:
    from datetime import date

    from tohaku_lake.metrics import fx_streak_samples

    cal = {
        date(2026, 2, 16): False,  # Tet holiday
        date(2026, 2, 17): False,  # Tet holiday
        date(2026, 2, 18): True,
        date(2026, 2, 19): True,
        date(2026, 2, 13): True,
    }
    fx_rows = [
        (date(2026, 2, 13), "vcb_transfer"),
        (date(2026, 2, 16), "carry_forward"),
        (date(2026, 2, 17), "carry_forward"),
        (date(2026, 2, 18), "carry_forward"),
        (date(2026, 2, 19), "carry_forward"),
    ]
    stale_flags = [
        (date(2026, 2, 18), True),
        (date(2026, 2, 19), True),
    ]
    samples = fx_streak_samples(fx_rows, calendar_map=cal, stale_flags=stale_flags)
    assert _values(samples, "tohaku_lake_fx_carry_forward_business_days") == {(): 2.0}
    assert _values(samples, "tohaku_lake_fx_fallback_business_days") == {(): 0.0}
    assert _values(samples, "tohaku_lake_fx_vcb_stale_business_days") == {(): 2.0}
    assert _values(samples, "tohaku_lake_fx_last_run_source") == {
        (("source", "carry_forward"),): 1.0
    }


def test_metrics_emits_bank_batch_missing(instance):
    _run_job(
        instance,
        "lake_checks_job",
        events=[
            AssetCheckEvaluation(
                asset_key=AssetKey(["core", "recon_bank_batch"]),
                check_name="bank_batch_missing",
                passed=False,
                severity=AssetCheckSeverity.WARN,
                metadata={"missing_in_bank": 2},
            )
        ],
    )
    samples = collect(instance, NOW)
    assert _values(samples, "tohaku_bank_batch_missing") == {(): 2.0}


def test_metrics_jobs_include_perf_and_disp_dbt_jobs(instance):
    from tohaku_lake import metrics
    from tohaku_lake.definitions import defs

    registered = {job_def.name for job_def in defs.jobs} - {"lake_dbt_job"}
    assert {"perf_dbt_job", "disp_dbt_job"} <= set(metrics.JOBS)
    assert registered <= set(metrics.JOBS)

    for job_name in ("perf_dbt_job", "disp_dbt_job"):
        ok = _run_job(instance, job_name)
        _run_job(instance, job_name, fail=True)
        record = instance.get_run_record_by_id(ok.run_id)
        samples = collect(instance, NOW)
        assert _values(samples, "tohaku_lake_job_last_success_timestamp_seconds")[
            (("job", job_name),)
        ] == pytest.approx(record.end_time, abs=1e-3)
        assert _values(samples, "tohaku_lake_job_last_run_failed")[(("job", job_name),)] == 1.0
