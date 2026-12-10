"""Append-only landing ingestion into ``raw.*`` Iceberg tables via PyIceberg."""

from __future__ import annotations

import hashlib
import os
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import batched
from pathlib import Path
from typing import Any, Literal, NamedTuple

from pyiceberg.catalog import Catalog

from . import store
from .bank_statement import parse_bank_statement
from .common import RejectedFile
from .fraud_report import parse_fraud_report
from .heron import parse_heron
from .ibis import parse_ibis
from .kestrel import parse_kestrel
from .reference import EXPECTED_HEADERS, ReferenceKind, parse_reference

IngestStatus = Literal["loaded", "rejected", "duplicate"]


@dataclass(frozen=True)
class IngestResult:
    """Outcome of ingesting a single landing file."""

    file_name: str
    file_hash: str
    status: IngestStatus
    rows: int
    bad_rows: int
    reason: str | None


def _delivered_at_from_stat(st: os.stat_result) -> datetime:
    # Iceberg timestamptz stores microseconds; truncate nanoseconds deterministically.
    sec, rem_ns = divmod(st.st_mtime_ns, 1_000_000_000)
    return datetime.fromtimestamp(sec, tz=UTC) + timedelta(microseconds=rem_ns // 1_000)


def _hash_file(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


class LineSource(NamedTuple):
    """A landing folder whose files are kept line by line in one ``raw`` table."""

    kind: str
    connector: str | None
    table: str
    # Result has ``lines`` / ``sb_rows`` and ``bad_row_count``. A ``stream`` source parses from the
    # file path (``parse(name, path)``, ``lines()`` is a generator) and is never read whole.
    parse: Callable[[str, Any], Any]
    stream: bool = False


# Rows per PyIceberg append for streamed files: bounds memory (one batch of row dicts) and keeps
# the snapshot count of a 2M-row file at ~40.
WRITE_BATCH_ROWS = 50_000


# Dispatch table (spec 2026-12-10 Lát A §4.1). ``reference/<kind>/`` is handled apart because its
# connector (``ref_<kind>``, kept for the S8 models) and table come from the sub-folder.
LINE_SOURCES: dict[str, LineSource] = {
    "ibis": LineSource("settlement", "ibis", "ibis_stl_line", parse_ibis),
    "fraud_reports": LineSource("fraud_report", None, "fraud_report_line", parse_fraud_report),
    "kestrel": LineSource("settlement", "kestrel", "kestrel_sdr_line", parse_kestrel, True),
    "heron": LineSource("settlement", "heron", "heron_itemized_line", parse_heron, True),
    "bank_statement": LineSource(
        "bank_statement", None, "bank_statement_line", parse_bank_statement, True
    ),
}
REFERENCE_DIR = "reference"
UNKNOWN_KIND = "unknown"


def _classify_path(root: Path, path: Path) -> tuple[str | None, str, str | None]:
    """Return ``(connector, kind, ref_kind)``; an unlisted folder gives kind ``unknown``."""
    try:
        rel = path.relative_to(root)
    except ValueError:
        rel = path.resolve().relative_to(root.resolve())

    parts = rel.parts
    if parts and parts[0] in LINE_SOURCES:
        src = LINE_SOURCES[parts[0]]
        return src.connector, src.kind, None
    if len(parts) >= 3 and parts[0] == REFERENCE_DIR:
        return f"ref_{parts[1]}", "reference", parts[1]
    return None, UNKNOWN_KIND, None


def _line_source(root: Path, path: Path) -> LineSource | None:
    try:
        rel = path.relative_to(root)
    except ValueError:
        rel = path.resolve().relative_to(root.resolve())
    return LINE_SOURCES.get(rel.parts[0]) if rel.parts else None


def _iter_landing_candidates(root: Path) -> list[Path]:
    """Every file under each first-level folder of ``root`` (excluding ``*.tmp``)."""
    if not root.is_dir():
        return []
    return [
        p
        for sub in root.iterdir()
        if sub.is_dir()
        for p in sub.rglob("*")
        if p.is_file() and not p.name.endswith(".tmp")
    ]


def _seen_index(
    rows: list[dict[str, Any]],
) -> tuple[dict[tuple[str, str, datetime], dict[str, Any]], dict[str, str]]:
    by_triple: dict[tuple[str, str, datetime], dict[str, Any]] = {}
    hash_statuses: dict[str, str] = {}
    for row in rows:
        delivered = store.require_aware_utc(row["delivered_at"], "delivered_at")
        file_hash = row["file_hash"]
        by_triple[(file_hash, row["file_name"], delivered)] = row
        if file_hash:
            prev = hash_statuses.get(file_hash)
            if prev is None or prev == "duplicate":
                hash_statuses[file_hash] = row["status"]
    return by_triple, hash_statuses


def load_seen_files(
    catalog: Catalog, namespace: str
) -> tuple[set[tuple[str, str, datetime]], dict[str, str]]:
    """Read ``raw.landing_file`` and return seen triples plus known ``file_hash -> status``."""
    rows = store.read_landing_files(catalog, namespace)
    by_triple, hash_statuses = _seen_index(rows)
    return set(by_triple), hash_statuses


def pending_files(
    root: Path,
    seen: set[tuple[str, str, datetime]],
    known_hashes: dict[tuple[str, int, int], str] | None = None,
) -> list[tuple[Path, str]]:
    """Find files under every landing folder (excluding ``*.tmp``) not yet in ``seen``.

    Reuses ``known_hashes[(relative_path, mtime_ns, size_bytes)]`` without reading file bytes
    when present; computes sha256 only for new or modified files and returns ``(path, sha256)``
    sorted by ``(mtime, relative_path)``.
    """
    normalized_seen = {
        (file_hash, file_name, store.require_aware_utc(delivered, "delivered_at"))
        for file_hash, file_name, delivered in seen
    }
    discovered: list[tuple[int, str, Path, str]] = []
    for path in _iter_landing_candidates(root):
        st = path.stat()
        rel_path = path.relative_to(root).as_posix()
        key = (rel_path, st.st_mtime_ns, st.st_size)
        if known_hashes is not None and key in known_hashes:
            file_hash = known_hashes[key]
        else:
            try:
                file_hash = _hash_file(path)
            except OSError:
                file_hash = ""
        delivered_at = _delivered_at_from_stat(st)
        if (file_hash, path.name, delivered_at) in normalized_seen:
            continue
        discovered.append((st.st_mtime_ns, rel_path, path, file_hash))

    discovered.sort(key=lambda item: (item[0], item[1]))
    return [(path, file_hash) for _, _, path, file_hash in discovered]


def _landing_record(
    *,
    file_name: str,
    connector: str | None,
    kind: str,
    file_hash: str,
    size_bytes: int,
    delivered_at: datetime,
    ingested_at: datetime,
    status: IngestStatus,
    reject_reason: str | None,
    row_count: int,
    bad_row_count: int,
) -> dict[str, Any]:
    return {
        "file_name": file_name,
        "connector": connector,
        "kind": kind,
        "file_hash": file_hash,
        "size_bytes": size_bytes,
        "delivered_at": delivered_at,
        "ingested_at": ingested_at,
        "status": status,
        "reject_reason": reject_reason,
        "row_count": row_count,
        "bad_row_count": bad_row_count,
    }


def _parse_payload(
    *,
    file_name: str,
    file_hash: str,
    kind: str,
    ref_kind: str | None,
    data: bytes,
    delivered_at: datetime,
    ingested_at: datetime,
    min_rows_by_kind: dict[str, int] | None = None,
    line_source: LineSource | None = None,
    path: Path | None = None,
) -> tuple[str, Iterable[dict[str, Any]], int]:
    if kind == UNKNOWN_KIND:
        raise RejectedFile("unknown_source", f"{file_name!r} is not under a known landing folder")
    if line_source is not None:
        if line_source.stream:
            parsed = line_source.parse(file_name, path)
            lines = parsed.lines()  # lazy: validated in pass 1, re-read while writing
        else:
            parsed = line_source.parse(file_name, data)
            lines = getattr(parsed, "lines", None) or getattr(parsed, "sb_rows", ())
        rows = (
            {
                "file_hash": file_hash,
                "file_name": file_name,
                "line_no": line.line_no,
                "raw_line": line.raw_line,
                "field_count": len(line.fields),
                "fields": list(line.fields),
                "ingested_at": ingested_at,
            }
            for line in lines
        )
        return line_source.table, rows, parsed.bad_row_count

    if ref_kind not in EXPECTED_HEADERS:
        raise RejectedFile("bad_name", f"unknown reference kind {ref_kind!r}")
    typed_kind: ReferenceKind = ref_kind  # type: ignore[assignment]
    parsed_rows = parse_reference(typed_kind, data)
    min_rows = (min_rows_by_kind or {}).get(typed_kind, 0)
    if len(parsed_rows) < min_rows:
        raise RejectedFile(
            "bad_structure",
            f"{typed_kind} has {len(parsed_rows)} rows, below minimum {min_rows}",
        )
    table_name = f"ref_{typed_kind}"
    rows = [
        {
            "file_hash": file_hash,
            "delivered_at": delivered_at,
            "ingested_at": ingested_at,
            **row,
        }
        for row in parsed_rows
    ]
    return table_name, rows, 0


def ingest_file(
    catalog: Catalog,
    namespace: str,
    root: Path,
    path: Path,
    now: datetime,
    delivered_at: datetime | None = None,
    *,
    min_rows_by_kind: dict[str, int] | None = None,
    seen_rows: list[dict[str, Any]] | None = None,
) -> IngestResult:
    """Ingest one landing file into ``raw.*`` idempotently (append-only, data rows before audit row)."""
    ingested_at = store.require_aware_utc(now, "now")
    connector, kind, ref_kind = _classify_path(root, path)
    line_source = _line_source(root, path)

    data: bytes | None
    size_bytes = 0
    resolved_delivered_at = (
        store.require_aware_utc(delivered_at, "delivered_at")
        if delivered_at is not None
        else ingested_at
    )
    try:
        st = path.stat()
        if delivered_at is None:
            resolved_delivered_at = _delivered_at_from_stat(st)
        size_bytes = st.st_size
        if line_source is not None and line_source.stream:
            # Never held whole in memory: hashed and parsed by streaming.
            data = b""
            file_hash = _hash_file(path)
            size_bytes = st.st_size
        else:
            data = path.read_bytes()
            file_hash = hashlib.sha256(data).hexdigest()
            size_bytes = len(data)
    except Exception:  # noqa: BLE001 - unreadable files become rejected, never blocking later files
        data = None
        file_hash = ""

    existing_rows = (
        seen_rows if seen_rows is not None else store.read_landing_files(catalog, namespace)
    )
    by_triple, hash_statuses = _seen_index(existing_rows)

    triple = (file_hash, path.name, resolved_delivered_at)
    if triple in by_triple:
        existing = by_triple[triple]
        return IngestResult(
            file_name=path.name,
            file_hash=file_hash,
            status=existing["status"],
            rows=0,
            bad_rows=0,
            reason=existing["reject_reason"],
        )

    if data is not None and file_hash in hash_statuses:
        dup_rec = _landing_record(
            file_name=path.name,
            connector=connector,
            kind=kind,
            file_hash=file_hash,
            size_bytes=size_bytes,
            delivered_at=resolved_delivered_at,
            ingested_at=ingested_at,
            status="duplicate",
            reject_reason=None,
            row_count=0,
            bad_row_count=0,
        )
        store.append_rows(catalog, namespace, "landing_file", [dup_rec])
        if seen_rows is not None:
            seen_rows.append(dup_rec)
        return IngestResult(
            file_name=path.name,
            file_hash=file_hash,
            status="duplicate",
            rows=0,
            bad_rows=0,
            reason=None,
        )

    reject_reason: str | None = None
    target_table = ""
    data_rows: Iterable[dict[str, Any]] = ()
    data_rows_count = 0
    bad_rows = 0

    if data is None:
        reject_reason = "unreadable"
    else:
        try:
            target_table, data_rows, bad_rows = _parse_payload(
                file_name=path.name,
                file_hash=file_hash,
                kind=kind,
                ref_kind=ref_kind,
                data=data,
                delivered_at=resolved_delivered_at,
                ingested_at=ingested_at,
                min_rows_by_kind=min_rows_by_kind,
                line_source=line_source,
                path=path,
            )
        except RejectedFile as exc:
            reject_reason = exc.reason
        except Exception:  # noqa: BLE001 - unexpected parse errors reject only this file
            reject_reason = "unreadable"

    if reject_reason is not None:
        rej_rec = _landing_record(
            file_name=path.name,
            connector=connector,
            kind=kind,
            file_hash=file_hash,
            size_bytes=size_bytes,
            delivered_at=resolved_delivered_at,
            ingested_at=ingested_at,
            status="rejected",
            reject_reason=reject_reason,
            row_count=0,
            bad_row_count=0,
        )
        store.append_rows(catalog, namespace, "landing_file", [rej_rec])
        if seen_rows is not None:
            seen_rows.append(rej_rec)
        return IngestResult(
            file_name=path.name,
            file_hash=file_hash,
            status="rejected",
            rows=0,
            bad_rows=0,
            reason=reject_reason,
        )

    # Written outside the parse ``try``: a catalog error must propagate (retry), not reject the file.
    for chunk in batched(data_rows, WRITE_BATCH_ROWS):
        store.append_rows(catalog, namespace, target_table, list(chunk))
        data_rows_count += len(chunk)

    loaded_rec = _landing_record(
        file_name=path.name,
        connector=connector,
        kind=kind,
        file_hash=file_hash,
        size_bytes=size_bytes,
        delivered_at=resolved_delivered_at,
        ingested_at=ingested_at,
        status="loaded",
        reject_reason=None,
        row_count=data_rows_count,
        bad_row_count=bad_rows,
    )
    store.append_rows(catalog, namespace, "landing_file", [loaded_rec])
    if seen_rows is not None:
        seen_rows.append(loaded_rec)
    return IngestResult(
        file_name=path.name,
        file_hash=file_hash,
        status="loaded",
        rows=data_rows_count,
        bad_rows=bad_rows,
        reason=None,
    )
