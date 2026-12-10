"""Append-only PyIceberg store for ``raw.*`` landing tables."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.rest import AUTH_MANAGER, RestCatalog
from pyiceberg.io import load_file_io
from pyiceberg.schema import Schema
from pyiceberg.typedef import EMPTY_DICT
from pyiceberg.types import ListType, LongType, NestedField, StringType, TimestamptzType

from ..settings import Settings
from .reference import EXPECTED_HEADERS

RAW_TABLES: tuple[str, ...] = (
    "landing_file",
    "ibis_stl_line",
    "fraud_report_line",
    "kestrel_sdr_line",
    "heron_itemized_line",
    "bank_statement_line",
    "ref_connector_cost",
    "ref_business_calendar",
    "ref_fx_rate",
    "ref_mcc",
    "ref_merchant_profile",
    "ref_merchant_pricing",
)

_TIMESTAMP_FIELDS: frozenset[str] = frozenset({"delivered_at", "ingested_at"})


def _build_reference_schema(columns: tuple[str, ...]) -> Schema:
    fields = [
        NestedField(1, "file_hash", StringType(), required=False),
        NestedField(2, "delivered_at", TimestamptzType(), required=False),
        NestedField(3, "ingested_at", TimestamptzType(), required=False),
    ]
    for idx, col in enumerate(columns, start=4):
        fields.append(NestedField(idx, col, StringType(), required=False))
    return Schema(*fields)


def _line_schema() -> Schema:
    """Raw line table: one row per data line of a file, values kept as text (decisions/009)."""
    return Schema(
        NestedField(1, "file_hash", StringType(), required=False),
        NestedField(2, "file_name", StringType(), required=False),
        NestedField(3, "line_no", LongType(), required=False),
        NestedField(4, "raw_line", StringType(), required=False),
        NestedField(5, "field_count", LongType(), required=False),
        NestedField(
            6,
            "fields",
            ListType(element_id=8, element_type=StringType(), element_required=False),
            required=False,
        ),
        NestedField(7, "ingested_at", TimestamptzType(), required=False),
    )


RAW_SCHEMAS: dict[str, Schema] = {
    "landing_file": Schema(
        NestedField(1, "file_name", StringType(), required=False),
        NestedField(2, "connector", StringType(), required=False),
        NestedField(3, "kind", StringType(), required=False),
        NestedField(4, "file_hash", StringType(), required=False),
        NestedField(5, "size_bytes", LongType(), required=False),
        NestedField(6, "delivered_at", TimestamptzType(), required=False),
        NestedField(7, "ingested_at", TimestamptzType(), required=False),
        NestedField(8, "status", StringType(), required=False),
        NestedField(9, "reject_reason", StringType(), required=False),
        NestedField(10, "row_count", LongType(), required=False),
        NestedField(11, "bad_row_count", LongType(), required=False),
    ),
    "ibis_stl_line": _line_schema(),
    "fraud_report_line": _line_schema(),
    "kestrel_sdr_line": _line_schema(),
    "heron_itemized_line": _line_schema(),
    "bank_statement_line": _line_schema(),
    "ref_connector_cost": _build_reference_schema(EXPECTED_HEADERS["connector_cost"]),
    "ref_business_calendar": _build_reference_schema(EXPECTED_HEADERS["business_calendar"]),
    "ref_fx_rate": _build_reference_schema(EXPECTED_HEADERS["fx_rate"]),
    "ref_mcc": _build_reference_schema(EXPECTED_HEADERS["mcc"]),
    "ref_merchant_profile": _build_reference_schema(EXPECTED_HEADERS["merchant_profile"]),
    "ref_merchant_pricing": _build_reference_schema(EXPECTED_HEADERS["merchant_pricing"]),
}


class _TohakuRestCatalog(RestCatalog):
    """RestCatalog that keeps explicit client S3 overrides above server table config.

    Lakekeeper returns its internal Docker endpoint (``http://rustfs:9000``) in table config
    when STS credential vending is disabled; host processes and tests need ``s3.endpoint`` from
    ``Settings`` (e.g. ``http://127.0.0.1:19000``) to win for ``PyArrowFileIO``.
    """

    def __init__(self, name: str, s3_overrides: dict[str, str], **properties: str) -> None:
        self._s3_overrides = s3_overrides
        super().__init__(name, **properties)

    def _load_file_io(self, properties=EMPTY_DICT, location: str | None = None):
        merged = {**self.properties, **properties, **self._s3_overrides}
        if self._auth_manager:
            merged[AUTH_MANAGER] = self._auth_manager
        return load_file_io(merged, location)


def _read_properties_credentials(path: Path) -> tuple[str, str]:
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if "=" in line:
            key, val = line.split("=", 1)
            values[key.strip()] = val.strip()
    access = values.get("access-key", "")
    secret = values.get("secret-key", "")
    if not access or not secret:
        raise ValueError(f"{path} must contain access-key= and secret-key= lines")
    return access, secret


def _resolve_s3_credentials(settings: Settings) -> tuple[str, str] | None:
    if settings.s3_access_key or settings.s3_secret_key:
        if not (settings.s3_access_key and settings.s3_secret_key):
            raise ValueError("TOHAKU_S3_ACCESS_KEY and TOHAKU_S3_SECRET_KEY must both be set")
        return settings.s3_access_key, settings.s3_secret_key

    if settings.s3_credentials_file:
        return _read_properties_credentials(Path(settings.s3_credentials_file))

    container_secret = Path("/run/secrets/s3-credentials")
    if container_secret.is_file():
        return _read_properties_credentials(container_secret)

    for base in (Path.cwd(), *Path(__file__).resolve().parents):
        candidate = base / ".secrets" / "iceberg-sink.properties"
        if candidate.is_file():
            return _read_properties_credentials(candidate)

    return None


def rest_catalog(
    lakekeeper_url: str | None = None,
    warehouse: str | None = None,
    settings: Settings | None = None,
) -> RestCatalog:
    """Connect to the Lakekeeper Iceberg REST catalog with S3 overrides from ``Settings``."""
    settings = settings or Settings.from_env()
    uri = f"{(lakekeeper_url or settings.lakekeeper_url).rstrip('/')}/catalog"
    wh = warehouse or settings.warehouse

    s3_props: dict[str, str] = {
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        "s3.endpoint": settings.s3_endpoint,
        "s3.region": settings.s3_region,
        "s3.path-style-access": "true",
        "s3.force-virtual-addressing": "false",
    }
    if creds := _resolve_s3_credentials(settings):
        s3_props["s3.access-key-id"] = creds[0]
        s3_props["s3.secret-access-key"] = creds[1]

    return _TohakuRestCatalog(
        "tohaku",
        s3_overrides=s3_props,
        uri=uri,
        warehouse=wh,
        **s3_props,
    )


def require_aware_utc(dt: datetime, label: str) -> datetime:
    """Validate that ``dt`` is timezone-aware and normalize it to UTC."""
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{label} must be timezone-aware UTC")
    return dt.astimezone(UTC)


def ensure_tables(catalog: Catalog, namespace: str) -> None:
    """Idempotently ensure ``namespace`` and all ``RAW_TABLES`` exist with their declared columns.

    An existing table gains the declared columns it lacks (``union_by_name``: add only, never
    drop or retype; https://py.iceberg.apache.org/api/#schema-evolution). Rows written before
    keep NULL in the new columns; ``raw`` stays append-only (decisions/009).
    """
    catalog.create_namespace_if_not_exists(namespace)
    for table_name in RAW_TABLES:
        declared = RAW_SCHEMAS[table_name]
        table = catalog.create_table_if_not_exists(f"{namespace}.{table_name}", schema=declared)
        current = {f.name for f in table.schema().fields}
        if any(f.name not in current for f in declared.fields):
            with table.update_schema() as update:
                update.union_by_name(declared)


def append_rows(
    catalog: Catalog,
    namespace: str,
    table_name: str,
    rows: list[dict[str, Any]],
) -> None:
    """Append ``rows`` to ``<namespace>.<table_name>`` using the table's Iceberg Arrow schema."""
    if table_name not in RAW_SCHEMAS:
        raise ValueError(f"unknown raw landing table: {table_name!r}")
    if not rows:
        return

    normalized: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        for field in _TIMESTAMP_FIELDS:
            if field in item:
                item[field] = require_aware_utc(item[field], field)
        normalized.append(item)

    table = catalog.load_table(f"{namespace}.{table_name}")
    schema = table.schema()
    known = {f.name for f in schema.fields}
    extra = sorted({k for item in normalized for k in item} - known)
    if extra:
        # from_pylist would drop these silently; the table must be evolved first (ensure_tables).
        raise ValueError(
            f"{namespace}.{table_name} has no column(s) {extra}; run ensure_tables first"
        )
    arrow_table = pa.Table.from_pylist(normalized, schema=schema.as_arrow())
    table.append(arrow_table)


def read_landing_files(catalog: Catalog, namespace: str) -> list[dict[str, Any]]:
    """Read all rows from ``<namespace>.landing_file``."""
    return catalog.load_table(f"{namespace}.landing_file").scan().to_arrow().to_pylist()
