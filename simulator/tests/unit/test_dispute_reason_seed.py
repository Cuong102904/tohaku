"""The dbt dispute_reason seed must match the simulator catalog (docs/05 section 6)."""

from __future__ import annotations

import csv
from pathlib import Path

from tohaku_sim.world.dispute_reasons import CATALOG

SEED_PATH = Path(__file__).parents[3] / "pipelines/transform/dbt/seeds/dispute_reason.csv"


def test_seed_matches_catalog() -> None:
    with SEED_PATH.open(newline="") as f:
        rows = list(csv.DictReader(f))

    seed = {
        (r["connector"], r["connector_reason_code"], r["reason_category"], r["is_fraud"] == "true")
        for r in rows
    }
    catalog = {(r.connector, r.code, r.category, r.is_fraud) for r in CATALOG}

    assert len(rows) == len(CATALOG) == 18
    assert seed == catalog
