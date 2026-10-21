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
from tohaku_sim.clock import VN_TZ
from tohaku_sim.config import SimConfig
from tohaku_sim.engine import RunStats
from tohaku_sim.ledger.events import Event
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


RUN_IDENTITY_FILE = "run_identity.json"
EVENT_COUNTS_FILE = "event_counts.csv"


def write_run_identity(answers_dir: Path, seed: int, config_hash: str, run_from: date) -> None:
    """What a resume must match; written before the first database write of a run."""
    answers_dir.mkdir(parents=True, exist_ok=True)
    identity = {"seed": seed, "config_hash": config_hash, "run_from": run_from.isoformat()}
    (answers_dir / RUN_IDENTITY_FILE).write_text(json.dumps(identity, indent=2), encoding="utf-8")


def read_run_identity(answers_dir: Path) -> dict | None:
    path = answers_dir / RUN_IDENTITY_FILE
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


class EventCounter:
    """Counts generated statements per VN day, table and op: the expected CDC c/u events."""

    def __init__(self) -> None:
        self._counts: dict[tuple[date, str, str], int] = {}

    def add(self, event: Event) -> None:
        key = (event.at.astimezone(VN_TZ).date(), f"public.{event.table}", event.op)
        self._counts[key] = self._counts.get(key, 0) + 1

    def write(self, answers_dir: Path) -> None:
        answers_dir.mkdir(parents=True, exist_ok=True)
        with open(answers_dir / EVENT_COUNTS_FILE, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["day", "table", "op", "count"])
            for (day, table, op), n in sorted(self._counts.items()):
                writer.writerow([day.isoformat(), table, op, n])


_OP_CODE = {"insert": "c", "update": "u"}


def count_events(answers_dir: Path, day_from: date, day_to_exclusive: date) -> dict[str, dict[str, int]]:
    """Statements per table in [day_from, day_to_exclusive), as Debezium op codes."""
    out: dict[str, dict[str, int]] = {}
    with open(answers_dir / EVENT_COUNTS_FILE, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            ops = out.setdefault(row["table"], {"c": 0, "u": 0})
            if day_from <= date.fromisoformat(row["day"]) < day_to_exclusive:
                ops[_OP_CODE[row["op"]]] += int(row["count"])
    return dict(sorted(out.items()))
