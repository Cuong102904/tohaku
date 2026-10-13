import csv
import gzip
import json
from datetime import date

import pytest

from tests.conftest import SEED
from tohaku_sim.engine import RunStats, run_backfill
from tohaku_sim.writers.answers import OrdersIndex, write_answers


class _NullSink:
    def write(self, event):
        pass

    def flush(self):
        pass


def test_write_answers(tmp_path, cfg, card_world):
    stats = RunStats(
        expected_orders=2990.5, orders=3001, approve_p_sum={"kestrel": 8.6}, approve_n={"kestrel": 10},
        paths={"zombie_auth": 2, "success_3ds": 5},
        demo={
            "zombie_auth": {"payment_id": "pay_z", "created_at": "2025-10-14T08:00:00+07:00", "merchant_id": "m_01"},
            "success_3ds": {"payment_id": "pay_s", "created_at": "2025-10-14T07:00:00+07:00", "merchant_id": "m_02"},
        },
    )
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
    assert expected["paths"] == {"zombie_auth": 2, "success_3ds": 5}

    with open(tmp_path / "bins.csv", encoding="utf-8") as f:
        assert {r["bin"] for r in csv.DictReader(f)} == {b.bin for b in card_world.bins}

    with open(tmp_path / "demo_orders.csv", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert [(r["path"], r["payment_id"]) for r in rows] == [("success_3ds", "pay_s"), ("zombie_auth", "pay_z")]


def test_orders_index_lists_every_order(tmp_path, cfg):
    with OrdersIndex(tmp_path) as index:
        stats = run_backfill(cfg, SEED, date(2025, 10, 14), date(2025, 10, 15), _NullSink(), on_order=index.add)
    with gzip.open(tmp_path / OrdersIndex.FILE, "rt", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == stats.orders
    assert len({r["payment_id"] for r in rows}) == stats.orders
    assert set(rows[0]) == {"payment_id", "hour_index", "k", "path"}
