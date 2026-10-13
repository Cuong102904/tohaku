"""Answer files for the checking step (docs/05 §14). The data platform never reads this directory."""
from __future__ import annotations

import csv
import gzip
import json
from datetime import date
from pathlib import Path

from tohaku_sim import __version__
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.lifecycle import OrderPlan
from tohaku_sim.behavior.paths import PATHS
from tohaku_sim.config import SimConfig
from tohaku_sim.engine import RunStats
from tohaku_sim.world.cards import CardWorld


def write_answers(
    answers_dir: Path,
    cfg: SimConfig,
    seed: int,
    run_from: date,
    run_to_exclusive: date,
    stats: RunStats,
    card_world: CardWorld,
) -> None:
    answers_dir.mkdir(parents=True, exist_ok=True)
    with open(answers_dir / "run_info.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["seed", "config_hash", "generator_version", "window_start", "window_end_exclusive",
                         "run_from", "run_to_exclusive", "orders"])
        writer.writerow([seed, cfg.config_hash(), __version__, cfg.window_start, cfg.window_end_exclusive,
                         run_from, run_to_exclusive, stats.orders])
    (answers_dir / "expected_stats.json").write_text(
        json.dumps(stats.to_dict(), indent=2, sort_keys=True), encoding="utf-8"
    )
    with open(answers_dir / "bins.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["bin", "issuer_id", "issuer_name", "country", "network"])
        for b in card_world.bins:
            writer.writerow([b.bin, b.issuer.issuer_id, b.issuer.name, b.issuer.country, b.network])
    with open(answers_dir / "demo_orders.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["path", "payment_id", "created_at_vn", "merchant_id"])
        for path in PATHS:
            if path in stats.demo:
                d = stats.demo[path]
                writer.writerow([path, d["payment_id"], d["created_at"], d["merchant_id"]])


class OrdersIndex:
    """Streams one row per order: the (hour_index, k) key that re-creates its rng (spec §4.4, §6.4)."""

    FILE = "orders_index.csv.gz"

    def __init__(self, answers_dir: Path) -> None:
        answers_dir.mkdir(parents=True, exist_ok=True)
        self._file = gzip.open(answers_dir / self.FILE, "wt", newline="", encoding="utf-8")
        self._writer = csv.writer(self._file)
        self._writer.writerow(["payment_id", "hour_index", "k", "path"])

    def add(self, arrival: Arrival, plan: OrderPlan, path: str) -> None:
        self._writer.writerow([plan.payment_id, arrival.hour_index, arrival.k, path])

    def close(self) -> None:
        self._file.close()

    def __enter__(self) -> OrdersIndex:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
