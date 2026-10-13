import csv
import json
from datetime import date

import pytest

from tests.conftest import SEED
from tohaku_sim.engine import RunStats
from tohaku_sim.writers.answers import write_answers


def test_write_answers(tmp_path, cfg, card_world):
    stats = RunStats(expected_orders=2990.5, orders=3001, approve_p_sum={"kestrel": 8.6}, approve_n={"kestrel": 10})
    write_answers(tmp_path, cfg, SEED, date(2025, 10, 14), date(2025, 10, 15), stats, card_world)

    with open(tmp_path / "run_info.csv", encoding="utf-8") as f:
        (row,) = list(csv.DictReader(f))
    assert row["seed"] == "42"
    assert row["config_hash"] == cfg.config_hash()
    assert row["generator_version"] == "0.1.0"
    assert (row["run_from"], row["run_to_exclusive"]) == ("2025-10-14", "2025-10-15")

    expected = json.loads((tmp_path / "expected_stats.json").read_text(encoding="utf-8"))
    assert expected["orders"] == 3001
    assert expected["expected_approve_rate"]["kestrel"] == pytest.approx(0.86)

    with open(tmp_path / "bins.csv", encoding="utf-8") as f:
        assert {r["bin"] for r in csv.DictReader(f)} == {b.bin for b in card_world.bins}
