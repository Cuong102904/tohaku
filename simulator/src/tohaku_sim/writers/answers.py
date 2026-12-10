"""Answer files for the checking step (docs/05 §14). The data platform never reads this directory."""
from __future__ import annotations

import csv
import gzip
import io
import json
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path

from tohaku_sim import __version__
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.lifecycle import OrderPlan
from tohaku_sim.behavior.paths import PATHS
from tohaku_sim.clock import VN_TZ
from tohaku_sim.config import SimConfig
from tohaku_sim.engine import RunStats
from tohaku_sim.ledger.events import Event
from tohaku_sim.settle.faults import Break, FileEvent, FileSpec
from tohaku_sim.settle.plan import Planned, vn_date
from tohaku_sim.world.cards import CardWorld
from tohaku_sim.writers.ibis_stl import stl_file_name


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


def _format_utc_iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        raise ValueError("delivered_at must be timezone-aware")
    return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _active_file_specs(specs: Sequence[FileSpec]) -> list[FileSpec]:
    """Select the current loaded FileSpec per (settlement_date, part), following §4.2."""
    for spec in specs:
        if spec.delivered_at.tzinfo is None:
            raise ValueError("delivered_at must be timezone-aware")

    latest: dict[tuple[date, int], FileSpec] = {}
    for spec in specs:
        if spec.kind in ("truncated", "resend"):
            continue
        key = (spec.settlement_date, spec.part)
        if key not in latest or spec.delivered_at > latest[key].delivered_at:
            latest[key] = spec

    part1_delivered = {
        d: s.delivered_at for (d, part), s in latest.items() if part == 1
    }
    active = [
        s
        for (d, part), s in latest.items()
        if part == 1 or d not in part1_delivered or s.delivered_at >= part1_delivered[d]
    ]
    active.sort(key=lambda s: (s.delivered_at, stl_file_name(s.settlement_date, s.part)))
    return active


def write_fee_expected(answers_dir: Path, planned: Sequence[Planned], breaks: Sequence[Break]) -> None:
    """Write `fee_expected.csv`: Ibis GMV and cost per VN day x merchant x network x currency (docs/06).

    `expected_cost_minor` sums the tariff fee of every planned capture. `file_cost_minor` sums what the
    settlement file carries: the planted file fee where a break changed it, the tariff fee otherwise, and
    nothing for captures planted as missing_in_file. Cost basis (actual vs estimated) depends on the
    reporting date, so it is not part of this answer.
    """
    missing = {b.connector_transaction_id for b in breaks if b.break_type == "missing_in_file"}
    file_fee = {
        b.connector_transaction_id: b.file_fee_minor
        for b in breaks
        if b.file_fee_minor is not None
    }
    rows: dict[tuple[str, str, str, str], list[int]] = {}
    for p in planned:
        cap = p.capture
        key = (vn_date(cap.captured_at_utc).isoformat(), cap.merchant_id, cap.card_network, cap.currency)
        acc = rows.setdefault(key, [0, 0, 0, 0])
        acc[0] += p.gross_minor
        acc[1] += p.fee_minor
        if cap.connector_transaction_id not in missing:
            acc[2] += file_fee.get(cap.connector_transaction_id, p.fee_minor)
            acc[3] += 1
    with open(answers_dir / "fee_expected.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "date_vn",
                "merchant_id",
                "connector",
                "card_network",
                "currency",
                "gmv_minor",
                "expected_cost_minor",
                "file_cost_minor",
                "file_attempts",
            ]
        )
        for (day, merchant, network, currency), (gmv, exp_cost, file_cost, n_file) in sorted(rows.items()):
            writer.writerow([day, merchant, "ibis", network, currency, gmv, exp_cost, file_cost, n_file])


def write_settle_answers(
    answers_dir: Path,
    breaks: Sequence[Break],
    file_events: Sequence[FileEvent],
    specs: Sequence[FileSpec],
    planned: Sequence[Planned],
) -> None:
    """Write Ibis settlement ground-truth answers (`recon_breaks.csv`, `file_events.csv`, `settlement_expected.csv.gz`, `fee_expected.csv`)."""
    answers_dir.mkdir(parents=True, exist_ok=True)

    with open(answers_dir / "recon_breaks.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "connector",
                "break_type",
                "connector_transaction_id",
                "file_name",
                "settlement_date",
                "expected_gross_minor",
                "file_gross_minor",
                "expected_fee_minor",
                "file_fee_minor",
            ]
        )
        for b in breaks:
            writer.writerow(
                [
                    "ibis",
                    b.break_type,
                    b.connector_transaction_id,
                    b.file_name or "",
                    b.settlement_date.isoformat() if b.settlement_date is not None else "",
                    "" if b.expected_gross_minor is None else str(b.expected_gross_minor),
                    "" if b.file_gross_minor is None else str(b.file_gross_minor),
                    "" if b.expected_fee_minor is None else str(b.expected_fee_minor),
                    "" if b.file_fee_minor is None else str(b.file_fee_minor),
                ]
            )

    with open(answers_dir / "file_events.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["file_name", "kind", "expected_outcome", "quarantined_rows"])
        for fe in file_events:
            writer.writerow([fe.file_name, fe.kind, fe.expected_outcome, str(fe.quarantined_rows)])

    write_fee_expected(answers_dir, planned, breaks)

    active_specs = _active_file_specs(specs)
    settled_location: dict[str, tuple[str, str]] = {}
    for spec in active_specs:
        fname = stl_file_name(spec.settlement_date, spec.part)
        delivered_str = _format_utc_iso(spec.delivered_at)
        for line in spec.lines:
            if line.raw_override is not None or line.event != "payment":
                continue
            settled_location.setdefault(line.transaction_id, (fname, delivered_str))

    with (
        gzip.GzipFile(answers_dir / "settlement_expected.csv.gz", "wb", mtime=0) as gz,
        io.TextIOWrapper(gz, encoding="utf-8", newline="") as f,
    ):
        writer = csv.writer(f)
        writer.writerow(
            [
                "connector_transaction_id",
                "vn_event_date",
                "due_date",
                "file_name",
                "delivered_at_utc",
            ]
        )
        for p in planned:
            tid = p.capture.connector_transaction_id
            fname, delivered_str = settled_location.get(tid, ("", ""))
            writer.writerow(
                [
                    tid,
                    vn_date(p.capture.captured_at_utc).isoformat(),
                    p.due_date.isoformat(),
                    fname,
                    delivered_str,
                ]
            )
