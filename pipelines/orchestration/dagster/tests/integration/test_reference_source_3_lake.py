"""Integration tests for Source 3 reference data (`fx_rate`, `mcc`, `merchant_profile`, `merchant_pricing`)."""
from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path

import pytest

from tohaku_lake.landing import ingest, store
from tohaku_lake.resources import LakeResource

pytestmark = pytest.mark.skipif(
    os.environ.get("TOHAKU_RUN_LAKE_INTEGRATION") != "1",
    reason="requires live Lakekeeper/RustFS/Trino stack (TOHAKU_RUN_LAKE_INTEGRATION=1)",
)


def test_source3_landing_ingest_idempotent_and_overwrite_carry_forward(tmp_path: Path) -> None:
    lake = LakeResource.from_settings()
    catalog = store.rest_catalog(lakekeeper_url=lake.lakekeeper_url, warehouse=lake.warehouse)
    ns = lake.namespace("raw")
    store.ensure_tables(catalog, ns)

    root = tmp_path / "landing"
    fx_dir = root / "reference" / "fx_rate"
    fx_dir.mkdir(parents=True, exist_ok=True)
    cf_file = fx_dir / "fx_rate_20261203.csv"
    cf_file.write_bytes(
        b"rate_date,base_currency,quote_currency,rate,source,data_origin\n"
        b"2026-12-03,USD,VND,26200.0000,carry_forward,carried_forward\n"
    )
    t1 = datetime(2026, 12, 3, 10, 30, tzinfo=UTC)
    res1 = ingest.ingest_file(catalog, ns, root, cf_file, t1, delivered_at=t1)
    assert res1.status == "loaded"

    # Re-ingest exact same file -> idempotent
    res_dup = ingest.ingest_file(catalog, ns, root, cf_file, t1, delivered_at=t1)
    assert res_dup.status == "loaded"
    assert res_dup.rows == 0
