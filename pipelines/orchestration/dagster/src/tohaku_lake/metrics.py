"""Prometheus exporter of the lake's Dagster state (spec 2026-11-12 sections 4.4b, 4.5, 5.1).

    python -m tohaku_lake.metrics --port 9406 [--backup-dir DIR]

Reads the Dagster instance in-process (``DagsterInstance.get()``: the same Postgres and
dagster.yaml as the webserver and daemon) on every scrape. No state is kept here: "for how long"
is the job of ``for:`` in the alert rules. A metric with nothing behind it yet (no run, no
backup) is left out rather than reported as 0, so a fresh stack does not look 50 years stale.
"""

import argparse
import json
import sys
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from dagster import AssetKey, DagsterEventType, DagsterInstance, DagsterRunStatus, RunsFilter
from dagster._core.storage.asset_check_execution_record import AssetCheckExecutionRecordStatus

from .landing.contracts import CONTRACTS
from .sources import SOURCE_TABLES

DBT_JOB_LABEL = "lake_dbt"  # dbt runs are started by automation: tracked by materialization
JOBS = (
    "maintenance",
    "lake_checks_job",
    "raw_observe_job",
    "landing_ingest_job",
    "fx_rate_daily_job",
    "recon_dbt_job",
    "recon_fee_dbt_job",
    "perf_dbt_job",
    "disp_dbt_job",
    "recon_verify_job",
)
CDC_CHECK_NAMES = (
    "delete_has_payload",
    "raw_to_events_lag",
    "events_watermark_valid",
    "raw_has_no_delete_files",
    "duplicate_rate",
    "sink_lag",
    "raw_schema_matches_type_map",
)
LANDING_CHECK_SPECS: tuple[tuple[str, str], ...] = (
    ("landing_no_rejected_24h", "landing_file"),
    *((f"landing_fresh_{c.source}", "landing_file") for c in CONTRACTS),
)
RECON_CHECK_SPECS: tuple[tuple[str, str, str], ...] = (
    ("recon_incremental_matches_full_refresh", "core", "recon_internal"),
    ("bank_batch_missing", "core", "recon_bank_batch"),
)
CHECK_NAMES = (
    CDC_CHECK_NAMES
    + tuple(name for name, _ in LANDING_CHECK_SPECS)
    + tuple(name for name, _, _ in RECON_CHECK_SPECS)
)
CHECK_LAYERS = ("raw", "events", "core")
OBSERVATION_SCAN = 1000  # newest raw observations read to find the last data-version change
DATA_VERSION_TAG = "dagster/data_version"
# Data version of a raw table that does not exist yet (raw_observe.NO_TABLE; not imported, because
# raw_observe imports assets_dbt, which parses the dbt project the exporter container lacks).
NO_TABLE = "none"
FINISHED = [DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE, DagsterRunStatus.CANCELED]


@dataclass(frozen=True)
class Sample:
    name: str
    labels: dict[str, str] = field(default_factory=dict)
    value: float = 0.0


def _last_run(instance, job: str, statuses: list[DagsterRunStatus]):
    records = instance.get_run_records(filters=RunsFilter(job_name=job, statuses=statuses), limit=1)
    return records[0] if records else None


def _job_samples(instance) -> list[Sample]:
    samples = []
    for job in JOBS:
        success = _last_run(instance, job, [DagsterRunStatus.SUCCESS])
        if success is not None and success.end_time is not None:
            samples.append(
                Sample(
                    "tohaku_lake_job_last_success_timestamp_seconds", {"job": job}, success.end_time
                )
            )
        last = _last_run(instance, job, FINISHED)
        if last is not None:
            # A run a person canceled is not a failure; run_monitoring and max_runtime mark FAILURE.
            failed = last.dagster_run.status == DagsterRunStatus.FAILURE
            samples.append(Sample("tohaku_lake_job_last_run_failed", {"job": job}, float(failed)))
    return samples


def _dbt_last_success(instance) -> float | None:
    """Last success of dbt = the oldest of the newest materializations of events/<table>: both are
    built by one run, so the older one bounds when the whole load last succeeded."""
    newest = []
    for table in SOURCE_TABLES:
        records = instance.fetch_materializations(AssetKey(["events", table]), limit=1).records
        if not records:
            return None
        newest.append(records[0].timestamp)
    return min(newest)


def _dbt_samples(last_success: float | None) -> list[Sample]:
    if last_success is None:
        return []
    return [
        Sample(
            "tohaku_lake_job_last_success_timestamp_seconds", {"job": DBT_JOB_LABEL}, last_success
        )
    ]


def _versions(instance, table: str) -> list[tuple[float, str]]:
    """(timestamp, data version) of the newest raw observations, oldest first."""
    records = instance.fetch_observations(AssetKey(["raw", table]), limit=OBSERVATION_SCAN).records
    versioned = []
    for record in records:
        observation = record.event_log_entry.asset_observation
        version = observation.tags.get(DATA_VERSION_TAG) if observation else None
        if version is not None:
            versioned.append((record.timestamp, version))
    return list(reversed(versioned))


def _pending_samples(instance, last_success: float | None) -> list[Sample]:
    """When raw first had data the last successful load did not read: the first observation after
    that load whose version differs from the one the load saw ("none", a missing table, never
    counts). Left out when nothing waits, so LakeDbtStale stays quiet on an idle raw and on a fresh
    stack. The scan covers OBSERVATION_SCAN minutes; a load older than that is compared with the
    oldest version in the window (the raw_to_events_lag check catches anything older)."""
    samples = []
    for table in SOURCE_TABLES:
        versions = _versions(instance, table)
        if not versions:
            continue
        baseline = None
        if last_success is not None:
            before = [version for timestamp, version in versions if timestamp <= last_success]
            baseline = before[-1] if before else versions[0][1]
        for timestamp, version in versions:
            if last_success is not None and timestamp <= last_success:
                continue
            if version not in (NO_TABLE, baseline):
                samples.append(
                    Sample(
                        "tohaku_lake_raw_pending_since_timestamp_seconds",
                        {"table": table},
                        timestamp,
                    )
                )
                break
    return samples


def _check_samples(instance) -> list[Sample]:
    from dagster import AssetCheckKey

    samples = []
    storage = instance.event_log_storage
    keys: list[tuple[str, str, AssetCheckKey]] = [
        (
            name,
            table,
            AssetCheckKey(AssetKey([layer, f"stg_{table}" if layer == "core" else table]), name),
        )
        for name in CDC_CHECK_NAMES
        for layer in CHECK_LAYERS
        for table in SOURCE_TABLES
    ]
    keys.extend(
        (name, table, AssetCheckKey(AssetKey(["raw", table]), name))
        for name, table in LANDING_CHECK_SPECS
    )
    keys.extend(
        (name, table, AssetCheckKey(AssetKey([layer, table]), name))
        for name, layer, table in RECON_CHECK_SPECS
    )
    for name, table, key in keys:
        records = storage.get_asset_check_execution_history(
            key,
            limit=1,
            status={
                AssetCheckExecutionRecordStatus.SUCCEEDED,
                AssetCheckExecutionRecordStatus.FAILED,
            },
        )
        if not records:
            continue
        record = records[0]
        evaluation = record.event.dagster_event.event_specific_data if record.event else None
        severity = getattr(getattr(evaluation, "severity", None), "value", "ERROR")
        failed = record.status == AssetCheckExecutionRecordStatus.FAILED
        samples.append(
            Sample(
                "tohaku_lake_check_failed",
                {"check": name, "table": table, "severity": severity},
                float(failed),
            )
        )
    return samples


def _landing_samples(instance, now: datetime) -> list[Sample]:
    """Rejected counts and newest loaded delivery timestamps per connector from landing_ingest."""
    records = instance.fetch_materializations(AssetKey(["raw", "landing_file"]), limit=1).records
    if not records:
        return []
    materialization = records[0].event_log_entry.asset_materialization
    if materialization is None:
        return []
    samples: list[Sample] = []
    rejected = materialization.metadata.get("rejected_files_by_connector")
    if rejected is not None and isinstance(rejected.value, dict):
        for connector, count in sorted(rejected.value.items()):
            samples.append(
                Sample(
                    "tohaku_lake_landing_rejected_files_total",
                    {"connector": str(connector)},
                    float(count),
                )
            )
    newest = materialization.metadata.get("newest_loaded_timestamp_by_connector")
    if newest is not None and isinstance(newest.value, dict):
        for connector, ts in sorted(newest.value.items()):
            samples.append(
                Sample(
                    "tohaku_lake_landing_newest_file_timestamp_seconds",
                    {"connector": str(connector)},
                    float(ts),
                )
            )
    samples += _landing_source_samples(materialization.metadata, now)
    return samples


def _landing_source_samples(metadata, now: datetime) -> list[Sample]:
    """Per contract source (spec 2026-12-10 Lát B section 8): age of the newest loaded file and
    rejected files by reason. A source with no loaded file has no age sample (not 0)."""
    samples: list[Sample] = []
    entry = metadata.get("newest_loaded_timestamp_by_source")
    newest = entry.value if entry is not None and isinstance(entry.value, dict) else {}
    for source, ts in sorted(newest.items()):
        samples.append(
            Sample(
                "tohaku_landing_last_file_age_seconds",
                {"source": str(source)},
                max(0.0, now.timestamp() - float(ts)),
            )
        )
    entry = metadata.get("rejected_files_by_source_reason")
    if entry is not None and isinstance(entry.value, dict):
        for source, reasons in sorted(entry.value.items()):
            for reason, count in sorted(reasons.items()):
                samples.append(
                    Sample(
                        "tohaku_landing_rejected_total",
                        {"source": str(source), "reason": str(reason)},
                        float(count),
                    )
                )
    return samples


def _retention_samples(instance) -> list[Sample]:
    """Expiry threshold the last maintenance run used per raw table (its AssetObservations)."""
    run = _last_run(instance, "maintenance", [DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE])
    if run is None:
        return []
    samples = []
    for entry in instance.all_logs(
        run.dagster_run.run_id, of_type=DagsterEventType.ASSET_OBSERVATION
    ):
        observation = entry.asset_observation
        hours = observation.metadata.get("expire_retention_hours") if observation else None
        if hours is not None:
            samples.append(
                Sample(
                    "tohaku_lake_raw_expire_retention_hours",
                    {"table": observation.asset_key.path[-1]},
                    float(hours.value),
                )
            )
    return samples


def backup_samples(backup_dir: Path | None, now: datetime) -> list[Sample]:
    """Age of the newest catalog backup (its .meta.json ``created_at``); none when there is none."""
    if backup_dir is None or not backup_dir.is_dir():
        return []
    created = []
    for meta in backup_dir.glob("*.meta.json"):
        try:
            created.append(datetime.fromisoformat(json.loads(meta.read_text())["created_at"]))
        except (ValueError, KeyError, OSError):
            continue
    if not created:
        return []
    age = (now - max(created)).total_seconds()
    return [Sample("tohaku_lake_catalog_backup_age_seconds", {}, age)]


def _recon_verify_samples(instance) -> list[Sample]:
    """Per-table drift row counts from the latest recon_incremental_matches_full_refresh check."""
    from dagster import AssetCheckKey

    storage = instance.event_log_storage
    key = AssetCheckKey(
        AssetKey(["core", "recon_internal"]), "recon_incremental_matches_full_refresh"
    )
    records = storage.get_asset_check_execution_history(
        key,
        limit=1,
        status={
            AssetCheckExecutionRecordStatus.SUCCEEDED,
            AssetCheckExecutionRecordStatus.FAILED,
        },
    )
    if not records:
        return []
    evaluation = records[0].event.dagster_event.event_specific_data if records[0].event else None
    metadata = getattr(evaluation, "metadata", None) or {}
    diff_entry = metadata.get("diff_rows_by_table")
    if diff_entry is None or not isinstance(diff_entry.value, dict):
        return []
    return [
        Sample(
            "tohaku_lake_recon_verify_diff_rows_total",
            {"table": str(table)},
            float(count),
        )
        for table, count in sorted(diff_entry.value.items())
    ]


def _bank_batch_samples(instance) -> list[Sample]:
    """tohaku_bank_batch_missing: batches in missing_in_bank, from the latest bank_batch_missing check
    (left out when the check never ran or the table does not exist yet)."""
    from dagster import AssetCheckKey

    records = instance.event_log_storage.get_asset_check_execution_history(
        AssetCheckKey(AssetKey(["core", "recon_bank_batch"]), "bank_batch_missing"),
        limit=1,
        status={
            AssetCheckExecutionRecordStatus.SUCCEEDED,
            AssetCheckExecutionRecordStatus.FAILED,
        },
    )
    if not records or not records[0].event:
        return []
    evaluation = records[0].event.dagster_event.event_specific_data
    entry = (getattr(evaluation, "metadata", None) or {}).get("missing_in_bank")
    if entry is None:
        return []
    return [Sample("tohaku_bank_batch_missing", {}, float(entry.value))]


def collect(instance, now: datetime, backup_dir: Path | None = None) -> list[Sample]:
    try:
        last_success = _dbt_last_success(instance)
        samples = (
            _job_samples(instance)
            + _dbt_samples(last_success)
            + _pending_samples(instance, last_success)
            + _check_samples(instance)
            + _retention_samples(instance)
            + _landing_samples(instance, now)
            + _recon_verify_samples(instance)
            + _bank_batch_samples(instance)
            + _fx_samples(instance)
        )
    except Exception:  # noqa: BLE001 - an unreadable instance is itself the metric
        return [Sample("tohaku_lake_exporter_up", {}, 0.0)] + backup_samples(backup_dir, now)
    return samples + backup_samples(backup_dir, now) + [Sample("tohaku_lake_exporter_up", {}, 1.0)]


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def fx_streak_samples(
    fx_rows: Iterable[tuple[object, str]],
    calendar_map: dict[object, bool] | None = None,
    stale_flags: Iterable[tuple[object, bool]] = (),
) -> list[Sample]:
    """Compute consecutive business-day streaks for carry_forward, open_er_api_fallback, and VCB stale.

    Reads business-day flags from ``core.business_calendar`` when available and falls back
    to Monday-Friday for dates beyond the calendar table.
    """
    from datetime import date as _date

    cal = calendar_map or {}
    sorted_rows = sorted(fx_rows, key=lambda item: item[0], reverse=True)

    def _is_bday(d: object) -> bool:
        if d in cal:
            return cal[d]
        if isinstance(d, _date):
            return d.weekday() < 5
        return True

    cf_streak = 0
    for d, src in sorted_rows:
        if not _is_bday(d):
            continue
        if src == "carry_forward":
            cf_streak += 1
        else:
            break

    fb_streak = 0
    for d, src in sorted_rows:
        if not _is_bday(d):
            continue
        if src == "open_er_api_fallback":
            fb_streak += 1
        else:
            break

    stale_streak = 0
    for d, is_stale in sorted(stale_flags, key=lambda item: item[0], reverse=True):
        if not _is_bday(d):
            continue
        if is_stale:
            stale_streak += 1
        else:
            break

    samples = [
        Sample("tohaku_lake_fx_carry_forward_business_days", {}, float(cf_streak)),
        Sample("tohaku_lake_fx_fallback_business_days", {}, float(fb_streak)),
        Sample("tohaku_lake_fx_vcb_stale_business_days", {}, float(stale_streak)),
    ]
    if sorted_rows:
        samples.append(Sample("tohaku_lake_fx_last_run_source", {"source": sorted_rows[0][1]}, 1.0))
    return samples


def _fx_samples(instance) -> list[Sample]:
    """Read recent ``fx_rate_daily_job`` observations from Dagster event logs."""
    from datetime import date as _date

    runs = instance.get_runs(
        filters=RunsFilter(job_name="fx_rate_daily_job", statuses=[DagsterRunStatus.SUCCESS]),
        limit=30,
    )
    if not runs:
        return []
    by_date: dict[_date, tuple[str, bool]] = {}
    for run in runs:
        for entry in instance.all_logs(run.run_id, of_type=DagsterEventType.ASSET_OBSERVATION):
            obs = entry.asset_observation
            if obs is None or obs.asset_key != AssetKey(["raw", "ref_fx_rate"]):
                continue
            meta = obs.metadata or {}
            raw_d = meta.get("fx_date")
            raw_src = meta.get("fx_source")
            raw_stale = meta.get("fx_vcb_stale")
            if raw_d is None or raw_src is None:
                continue
            try:
                d = _date.fromisoformat(str(raw_d.value))
            except ValueError:
                continue
            by_date.setdefault(
                d, (str(raw_src.value), bool(raw_stale.value) if raw_stale is not None else False)
            )
    if not by_date:
        return []
    fx_rows = [(d, src) for d, (src, _) in by_date.items()]
    stale_flags = [(d, stale) for d, (_, stale) in by_date.items()]
    return fx_streak_samples(fx_rows, stale_flags=stale_flags)


def render(samples: Iterable[Sample]) -> str:
    lines = []
    for sample in samples:
        labels = ",".join(f'{k}="{_escape(v)}"' for k, v in sorted(sample.labels.items()))
        name = f"{sample.name}{{{labels}}}" if labels else sample.name
        lines.append(f"{name} {sample.value:.17g}")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tohaku_lake.metrics")
    parser.add_argument("--port", type=int, default=9406)
    parser.add_argument("--backup-dir", type=Path, default=None)
    args = parser.parse_args(argv)
    instance = DagsterInstance.get()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 - http.server API
            if self.path != "/metrics":
                self.send_error(404)
                return
            body = render(collect(instance, datetime.now(UTC), args.backup_dir)).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):  # quiet: one line per scrape is noise
            return

    ThreadingHTTPServer(("0.0.0.0", args.port), Handler).serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
