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
    cf_file = fx_dir / "fx_rate_20261203_cf.csv"
    cf_file.write_bytes(
        b"rate_date,base_currency,quote_currency,rate,source,data_origin\n"
        b"2026-12-03,USD,VND,26200.0000,carry_forward,carried_forward\n"
    )
    t1 = datetime(2026, 12, 3, 10, 30, tzinfo=UTC)
    assert ingest.ingest_file(catalog, ns, root, cf_file, t1, delivered_at=t1).status == "loaded"

    # Re-ingest exact same file -> idempotent
    res_dup = ingest.ingest_file(catalog, ns, root, cf_file, t1, delivered_at=t1)
    assert res_dup.status == "loaded"
    assert res_dup.rows == 0

    # Newer real rate for the same rate_date loads cleanly alongside carry_forward
    real_file = fx_dir / "fx_rate_20261203.csv"
    real_file.write_bytes(
        b"rate_date,base_currency,quote_currency,rate,source,data_origin\n"
        b"2026-12-03,USD,VND,26250.0000,vcb_transfer,real\n"
    )
    t2 = datetime(2026, 12, 3, 11, 0, tzinfo=UTC)
    assert ingest.ingest_file(catalog, ns, root, real_file, t2, delivered_at=t2).status == "loaded"

    # Ingest mcc, merchant_profile, and merchant_pricing
    for kind, fname, payload in (
        (
            "mcc",
            "mcc_20261203.csv",
            b"mcc,description,mcc_group,data_origin\n0742,Vet,other,real\n",
        ),
        (
            "merchant_profile",
            "merchant_profile_20261203.csv",
            b"merchant_id,display_name,mcc,segment,onboarded_on,is_test,effective_from,effective_to,data_origin\n"
            b"merchant_1,Tohaku 1,0742,large,2025-10-01,false,2025-09-30,,simulated\n",
        ),
        (
            "merchant_pricing",
            "merchant_pricing_20261203.csv",
            b"merchant_id,card_scheme,region_type,card_funding,pricing_model,blended_pct,fixed_fee_minor,currency,fx_surcharge_pct,chargeback_fee_minor,refund_mdr_returned,effective_from,effective_to,data_origin\n"
            b"merchant_1,Napas,DOMESTIC,,BLENDED,2.2500,1500,VND,1.0000,375000,false,2025-09-30,,reference_pattern\n",
        ),
    ):
        d = root / "reference" / kind
        d.mkdir(parents=True, exist_ok=True)
        p = d / fname
        p.write_bytes(payload)
        assert ingest.ingest_file(catalog, ns, root, p, t2, delivered_at=t2).status == "loaded"
