"""The dbt dispute_reason rows must match the simulator catalog (docs/05 section 6).

The rows are read from the model file by path (no import across the simulator/platform boundary).
"""

from __future__ import annotations

import re
from pathlib import Path

from tohaku_sim.world.dispute_reasons import CATALOG

MODEL_PATH = Path(__file__).parents[3] / "pipelines/transform/dbt/models/core/dispute_reason.sql"
_ROW = re.compile(r"^\s*\('([^']*)', '([^']*)', '([^']*)', (true|false)\),?\s*$", re.MULTILINE)


def test_seed_matches_catalog() -> None:
    rows = _ROW.findall(MODEL_PATH.read_text(encoding="utf-8"))

    model = {(c, code, cat, fraud == "true") for c, code, cat, fraud in rows}
    catalog = {(r.connector, r.code, r.category, r.is_fraud) for r in CATALOG}

    assert len(rows) == len(CATALOG) == 18
    assert model == catalog
