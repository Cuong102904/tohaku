"""core.connector_cost v2 is idempotent: two runs in a row give the same rows (AGENTS.md rule 7)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from integration.test_dbt_settlement import (
    SETTINGS,
    _dbt,
    _seed_reference_snapshots,
    _write_file,
    lake_env,  # noqa: F401 - pytest fixture
)

from tohaku_lake import trino
from tohaku_lake.landing.ingest import ingest_file
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake


def _rows(table: str) -> list[tuple]:
    return sorted(trino.query(f"SELECT * FROM {table}", SETTINGS.trino_url), key=repr)


def test_connector_cost_v2_two_runs_same_result(lake_env) -> None:  # noqa: F811
    lake, catalog, root, target_dir = lake_env
    delivered = datetime(2026, 4, 1, 23, 0, tzinfo=UTC)
    _seed_reference_snapshots(catalog, lake.raw_namespace, root, delivered)
    # One IC++ wildcard and one specific row, so the v2-only columns are not all NULL.
    kestrel = _write_file(
        root / "reference" / "connector_cost" / "connector_cost_20260402.csv",
        (
            b"connector,card_scheme,region_type,card_funding,pricing_model,expected_fee_pct,interchange_pct,scheme_fee_pct,markup_pct,"
            b"expected_fixed_fee_minor,fx_fee_pct,chargeback_fee_minor,currency,settlement_delay_days,new_merchant_delay_days,day_cutoff_tz,effective_from,"
            b"effective_to,data_origin\n"
            b"ibis,Visa,,,BLENDED,2.2500,,,,1000,0,250000,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,reference_pattern\n"
            b"kestrel,Visa,,,IC_PLUS_PLUS,2.0000,1.5000,0.2000,0.3000,0,1.0000,250000,VND,2,7,Asia/Ho_Chi_Minh,2026-04-01,,simulated\n"
            b"kestrel,Visa,domestic,debit,IC_PLUS_PLUS,1.2000,0.8000,0.1000,0.3000,0,1.0000,250000,VND,2,7,Asia/Ho_Chi_Minh,2026-04-01,,simulated\n"
        ),
        datetime(2026, 4, 2, 23, 0, tzinfo=UTC),
    )
    ingest_file(catalog, lake.raw_namespace, root, kestrel, datetime(2026, 4, 2, 23, 1, tzinfo=UTC))

    table = qualified("core", "connector_cost", lake.prefix)
    # cautious: tests that also need money_event (not built here) stay out.
    build = ("build", "--select", "connector_cost", "--indirect-selection", "cautious")
    _dbt(lake, target_dir, *build, variables={"as_of": "2026-04-10"})
    first = _rows(table)
    _dbt(lake, target_dir, *build, variables={"as_of": "2026-04-10"})
    assert _rows(table) == first

    assert len(first) == 3  # only the newest snapshot
    specific = trino.query(
        f"SELECT pricing_model, region_type, card_funding, chargeback_fee_minor, day_cutoff_tz "
        f"FROM {table} WHERE region_type IS NOT NULL",
        SETTINGS.trino_url,
    )
    assert specific == [("IC_PLUS_PLUS", "domestic", "debit", 250000, "Asia/Ho_Chi_Minh")]
