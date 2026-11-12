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

from .maintenance import SOURCE_TABLES

DBT_JOB_LABEL = "lake_dbt"  # dbt runs are started by automation: tracked by materialization
JOBS = ("maintenance", "lake_checks_job", "raw_observe_job")
CHECK_NAMES = (
    "no_duplicate_key",
    "delete_has_payload",
    "raw_to_events_lag",
    "events_watermark_valid",
    "raw_has_no_delete_files",
    "duplicate_rate",
    "sink_lag",
    "raw_schema_matches_type_map",
)
CHECK_LAYERS = ("raw", "events", "core")
OBSERVATION_SCAN = 1000  # newest raw observations read to find the last data-version change
DATA_VERSION_TAG = "dagster/data_version"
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


def _dbt_samples(instance) -> list[Sample]:
    """Last success of dbt = the oldest of the newest materializations of events/<table>: both are
    built by one run, so the older one bounds when the whole load last succeeded."""
    newest = []
    for table in SOURCE_TABLES:
        records = instance.fetch_materializations(AssetKey(["events", table]), limit=1).records
        if not records:
            return []
        newest.append(records[0].timestamp)
    return [
        Sample(
            "tohaku_lake_job_last_success_timestamp_seconds", {"job": DBT_JOB_LABEL}, min(newest)
        )
    ]


def _raw_change_samples(instance) -> list[Sample]:
    samples = []
    for table in SOURCE_TABLES:
        records = instance.fetch_observations(
            AssetKey(["raw", table]), limit=OBSERVATION_SCAN
        ).records
        versioned = [
            (r.timestamp, r.event_log_entry.asset_observation.tags.get(DATA_VERSION_TAG))
            for r in records
            if r.event_log_entry.asset_observation is not None
            and r.event_log_entry.asset_observation.tags.get(DATA_VERSION_TAG) is not None
        ]
        if not versioned:
            continue
        current = versioned[0][1]
        changed_at = versioned[0][0]
        for timestamp, version in versioned:  # newest first
            if version != current:
                break
            changed_at = timestamp
        samples.append(
            Sample("tohaku_lake_raw_last_change_timestamp_seconds", {"table": table}, changed_at)
        )
    return samples


def _check_samples(instance) -> list[Sample]:
    from dagster import AssetCheckKey

    samples = []
    storage = instance.event_log_storage
    for name in CHECK_NAMES:
        for layer in CHECK_LAYERS:
            for table in SOURCE_TABLES:
                asset = f"stg_{table}" if layer == "core" else table
                key = AssetCheckKey(AssetKey([layer, asset]), name)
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
                evaluation = (
                    record.event.dagster_event.event_specific_data if record.event else None
                )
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


def collect(instance, now: datetime, backup_dir: Path | None = None) -> list[Sample]:
    try:
        samples = (
            _job_samples(instance)
            + _dbt_samples(instance)
            + _raw_change_samples(instance)
            + _check_samples(instance)
            + _retention_samples(instance)
        )
    except Exception:  # noqa: BLE001 - an unreadable instance is itself the metric
        return [Sample("tohaku_lake_exporter_up", {}, 0.0)] + backup_samples(backup_dir, now)
    return samples + backup_samples(backup_dir, now) + [Sample("tohaku_lake_exporter_up", {}, 1.0)]


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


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
