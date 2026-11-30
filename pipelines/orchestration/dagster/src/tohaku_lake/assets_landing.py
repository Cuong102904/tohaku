"""Dagster multi-asset and cursor-optimized sensor for landing file ingestion into ``raw.*``."""

import hashlib
import json
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    DefaultSensorStatus,
    MaterializeResult,
    MetadataValue,
    RunRequest,
    SensorEvaluationContext,
    SkipReason,
    define_asset_job,
    multi_asset,
    sensor,
)

from .assets_dbt import SCHEDULE_STATUS
from .landing import ingest, store
from .landing.ingest import load_seen_files, pending_files
from .landing.store import RAW_TABLES, ensure_tables
from .resources import LakeResource

LANDING_POOL = "landing_ingest"
LANDING_CONCURRENCY_TAG = "tohaku/landing"
LANDING_RUN_TAGS = {
    LANDING_CONCURRENCY_TAG: "1",
    "dagster/max_runtime": "1800",
    "dagster/max_retries": "3",
    "dagster/retry_strategy": "FROM_FAILURE",
}

LANDING_SPECS = [AssetSpec(["raw", table], group_name="landing") for table in RAW_TABLES]


def _catalog_from_lake(lake: LakeResource):
    return store.rest_catalog(lakekeeper_url=lake.lakekeeper_url, warehouse=lake.warehouse)


def _scan_disk(root: Path) -> dict[str, tuple[int, int, str, datetime]]:
    """Stat candidate files on disk once: ``relative_path -> (mtime_ns, size, name, delivered_at)``."""
    found: dict[str, tuple[int, int, str, datetime]] = {}
    for path in ingest._iter_landing_candidates(root):
        st = path.stat()
        rel_path = path.relative_to(root).as_posix()
        found[rel_path] = (
            st.st_mtime_ns,
            st.st_size,
            path.name,
            ingest._delivered_at_from_stat(st),
        )
    return found


def _load_cursor(raw_cursor: str | None) -> dict[str, tuple[int, int, str]]:
    if not raw_cursor:
        return {}
    try:
        payload = json.loads(raw_cursor)
    except json.JSONDecodeError:
        return {}
    files = payload.get("files") if isinstance(payload, dict) else None
    if not isinstance(files, dict):
        return {}
    parsed: dict[str, tuple[int, int, str]] = {}
    for rel_path, entry in files.items():
        if (
            isinstance(rel_path, str)
            and isinstance(entry, list)
            and len(entry) == 3
            and isinstance(entry[0], int)
            and isinstance(entry[1], int)
            and isinstance(entry[2], str)
        ):
            parsed[rel_path] = (entry[0], entry[1], entry[2])
    return parsed


def _dump_cursor(files: dict[str, tuple[int, int, str]]) -> str:
    serialized = {
        rel_path: [mtime_ns, size_bytes, file_hash]
        for rel_path, (mtime_ns, size_bytes, file_hash) in sorted(files.items())
    }
    return json.dumps({"files": serialized}, sort_keys=True)


def _summarize_landing_rows(
    rows: list[dict[str, Any]],
) -> tuple[dict[str, int], dict[str, float]]:
    rejected_by_connector: dict[str, int] = {}
    newest_ts_by_connector: dict[str, float] = {}
    for row in rows:
        connector = str(row.get("connector") or "")
        if not connector:
            continue
        rejected_by_connector.setdefault(connector, 0)
        if row.get("status") == "rejected":
            rejected_by_connector[connector] += 1
        elif row.get("status") == "loaded" and row.get("delivered_at") is not None:
            ts = store.require_aware_utc(row["delivered_at"], "delivered_at").timestamp()
            prev = newest_ts_by_connector.get(connector)
            if prev is None or ts > prev:
                newest_ts_by_connector[connector] = ts
    return rejected_by_connector, newest_ts_by_connector


@multi_asset(specs=LANDING_SPECS, name="landing_ingest", pool=LANDING_POOL)
def landing_ingest(
    context: AssetExecutionContext, lake: LakeResource
) -> Iterator[MaterializeResult]:
    """Ingest all pending landing files into ``raw.*`` Iceberg tables in delivery order."""
    catalog = _catalog_from_lake(lake)
    raw_ns = lake.namespace("raw")
    ensure_tables(catalog, raw_ns)

    root = Path(lake.landing_dir)
    seen, _ = load_seen_files(catalog, raw_ns)
    pending = pending_files(root, seen)

    now = datetime.now(UTC)
    results = [ingest.ingest_file(catalog, raw_ns, root, path, now) for path, _ in pending]
    loaded = sum(1 for r in results if r.status == "loaded")
    duplicate = sum(1 for r in results if r.status == "duplicate")
    rejected = sum(1 for r in results if r.status == "rejected")
    context.log.info(
        f"landing_ingest processed {len(results)} files "
        f"(loaded={loaded}, duplicate={duplicate}, rejected={rejected})"
    )

    all_rows = store.read_landing_files(catalog, raw_ns)
    rejected_by_connector, newest_ts_by_connector = _summarize_landing_rows(all_rows)

    for table in RAW_TABLES:
        metadata: dict[str, Any] = {
            "run_files_processed": len(results),
            "run_files_loaded": loaded,
            "run_files_duplicate": duplicate,
            "run_files_rejected": rejected,
        }
        if table == "landing_file":
            metadata["rejected_files_by_connector"] = MetadataValue.json(rejected_by_connector)
            metadata["newest_loaded_timestamp_by_connector"] = MetadataValue.json(
                newest_ts_by_connector
            )
        yield MaterializeResult(asset_key=AssetKey(["raw", table]), metadata=metadata)


landing_ingest_job = define_asset_job(
    "landing_ingest_job", selection=[landing_ingest], tags=LANDING_RUN_TAGS
)


@sensor(
    job=landing_ingest_job,
    minimum_interval_seconds=60,
    default_status=DefaultSensorStatus(SCHEDULE_STATUS.value),
)
def landing_sensor(context: SensorEvaluationContext, lake: LakeResource):
    """Watch landing directory; skip immediately on cursor match without hashing or catalog I/O."""
    root = Path(lake.landing_dir)
    disk_files = _scan_disk(root)
    if not disk_files:
        return SkipReason("no landing files on disk")

    cursor_map = _load_cursor(context.cursor)
    if cursor_map and all(
        cursor_map.get(rel_path, (None, None, ""))[:2] == (mtime_ns, size_bytes)
        for rel_path, (mtime_ns, size_bytes, _, _) in disk_files.items()
    ):
        return SkipReason("all landing files match cursor")

    catalog = _catalog_from_lake(lake)
    raw_ns = lake.namespace("raw")
    ensure_tables(catalog, raw_ns)
    seen, _ = load_seen_files(catalog, raw_ns)
    normalized_seen = {
        (file_hash, file_name, store.require_aware_utc(delivered, "delivered_at"))
        for file_hash, file_name, delivered in seen
    }
    known_hashes = {
        (rel_path, mtime_ns, size_bytes): file_hash
        for rel_path, (mtime_ns, size_bytes, file_hash) in cursor_map.items()
    }
    pending = pending_files(root, normalized_seen, known_hashes=known_hashes)
    pending_rels = {path.relative_to(root).as_posix() for path, _ in pending}

    # Update cursor ONLY for files on disk already confirmed present in raw.landing_file.
    new_cursor: dict[str, tuple[int, int, str]] = {}
    for rel_path, (mtime_ns, size_bytes, file_name, delivered_at) in disk_files.items():
        if rel_path in pending_rels:
            continue
        key = (rel_path, mtime_ns, size_bytes)
        if key in known_hashes:
            file_hash = known_hashes[key]
        else:
            try:
                file_hash = ingest._hash_file(root / rel_path)
            except OSError:
                continue
        if (file_hash, file_name, delivered_at) in normalized_seen:
            new_cursor[rel_path] = (mtime_ns, size_bytes, file_hash)

    if new_cursor != cursor_map:
        context.update_cursor(_dump_cursor(new_cursor))

    if not pending:
        return SkipReason("no pending landing files")

    triples = sorted(
        [
            file_hash,
            disk_files[path.relative_to(root).as_posix()][2],
            disk_files[path.relative_to(root).as_posix()][3].isoformat(),
        ]
        for path, file_hash in pending
    )
    run_key = hashlib.sha256(json.dumps(triples).encode("utf-8")).hexdigest()
    return RunRequest(run_key=run_key, tags=LANDING_RUN_TAGS)
