"""Answer files for the checking step (docs/05 §14). The data platform never reads this directory."""
from __future__ import annotations

import csv
import gzip
import io
import json
import os
import shutil
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

from tohaku_sim import __version__
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.lifecycle import OrderPlan
from tohaku_sim.behavior.paths import PATHS
from tohaku_sim.clock import VN_TZ
from tohaku_sim.config import SimConfig
from tohaku_sim.engine import RunStats
from tohaku_sim.ledger.events import Event
from tohaku_sim.ledger.money_events import SCHEMA_VERSION
from tohaku_sim.settle.faults import Break, FileEvent, FileSpec
from tohaku_sim.settle.fraud import HEADER as FRAUD_HEADER
from tohaku_sim.settle.fraud import FraudFile, FraudLabel, expected_reports, fraud_file_events
from tohaku_sim.settle.plan import Planned, event_cost, region_of, vn_date
from tohaku_sim.world.cards import CardWorld
from tohaku_sim.world.merchant_ref import MerchantPricingRow, MerchantProfileRow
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
        writer.writerow(["schema_version", "seed", "config_hash", "generator_version", "window_start",
                         "window_end_exclusive", "run_from", "run_to_exclusive", "orders"])
        writer.writerow([SCHEMA_VERSION, seed, cfg.config_hash(), __version__, cfg.window_start,
                         cfg.window_end_exclusive, run_from, run_to_exclusive, stats.orders])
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


class DuplicateCharges:
    """Double charge pairs the engine created (docs/05 §4.7, §14): ``duplicate_charges.csv``."""

    FILE = "duplicate_charges.csv"

    def __init__(self) -> None:
        self._rows: list[list[str]] = []

    def add(self, arrival: Arrival, plan: OrderPlan) -> None:
        if plan.double_charge_payment_id is not None:
            self._rows.append([str(SCHEMA_VERSION), plan.payment_id, plan.double_charge_payment_id,
                               arrival.merchant.merchant_id])

    def write(self, answers_dir: Path) -> None:
        answers_dir.mkdir(parents=True, exist_ok=True)
        tmp = answers_dir / (self.FILE + ".tmp")
        with open(tmp, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["schema_version", "payment_id", "duplicate_payment_id", "merchant_id"])
            writer.writerows(self._rows)
        tmp.replace(answers_dir / self.FILE)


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


def _stl_line_key(line: Any) -> tuple[str, str] | None:
    """``(event_type, external_ref)`` of an Ibis or Kestrel line; payout and malformed lines settle nothing."""
    if line.raw_override is not None or line.event == "payout":
        return None
    return line.event, line.transaction_id


def settle_answers_dir(answers_dir: Path, connector: str) -> Path:
    """``answers/settle/<connector>/`` (spec 2026-12-10 Lát A §3.1)."""
    return answers_dir / "settle" / connector


@dataclass
class _FeeAcc:
    gmv_minor: int = 0
    expected_cost_minor: int = 0
    file_cost_minor: int = 0
    file_attempts: int = 0
    revenue_decimal: Decimal = Decimal(0)
    missing_pricing: bool = False


def _round_half_up(value: Decimal) -> int:
    return int(value.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _is_test_merchant(
    profiles_by_merchant: Mapping[str, Sequence[MerchantProfileRow]] | None,
    merchant_id: str,
    on: date,
) -> bool:
    if profiles_by_merchant is None:
        return False
    matches = [
        row
        for row in profiles_by_merchant.get(merchant_id, ())
        if row.effective_from <= on and (row.effective_to is None or on < row.effective_to)
    ]
    if len(matches) > 1:
        raise ValueError(f"ambiguous merchant_profile for {merchant_id!r} on {on}")
    return bool(matches and matches[0].is_test)


def _match_pricing(
    pricing_by_key: Mapping[tuple[str, str, str, str], Sequence[MerchantPricingRow]],
    merchant_id: str,
    card_scheme: str,
    region_type: str | None,
    card_funding: str | None,
    currency: str,
    on: date,
) -> MerchantPricingRow | None:
    if not region_type:
        return None
    candidates = [
        row
        for row in pricing_by_key.get((merchant_id, card_scheme, region_type, currency), ())
        if row.effective_from <= on
        and (row.effective_to is None or on < row.effective_to)
        and (row.card_funding is None or row.card_funding == card_funding)
    ]
    if not candidates:
        return None
    best = max(1 if row.card_funding is not None else 0 for row in candidates)
    top = [row for row in candidates if (1 if row.card_funding is not None else 0) == best]
    if len(top) > 1:
        raise ValueError(
            f"ambiguous merchant_pricing for {(merchant_id, card_scheme, region_type, card_funding, currency, on)}"
        )
    return top[0]


def write_fee_expected(
    out_dir: Path,
    planned: Sequence[Planned],
    breaks: Sequence[Break],
    *,
    connector: str = "ibis",
    pricing_rows: Sequence[MerchantPricingRow] | None = None,
    profile_rows: Sequence[MerchantProfileRow] | None = None,
) -> None:
    """Write `fee_expected.csv`: GMV, cost, revenue and margin per VN day x merchant x network x currency.

    Only `settled` events carry a connector cost or merchant MDR revenue. When `profile_rows` is
    provided, merchants with `is_test == True` on the event's VN date (SCD2) are excluded.
    `expected_cost_minor` is always computed in the transaction currency (`ev.currency`) using
    `expected_fee_pct + fx_fee_pct`, while `file_cost_minor` is reported in `file_cost_currency`
    (`VND` for Kestrel, `ev.currency` otherwise). When `pricing_rows` is provided and every event in
    a daily group has a valid region and BLENDED pricing row, `expected_revenue_minor` accumulates
    unrounded Decimal revenue and rounds half-up once per daily group, and
    `expected_margin_minor = expected_revenue_minor - expected_cost_minor`.
    """
    settled_breaks = [b for b in breaks if b.event_type == "settled"]
    missing = {
        b.external_ref or b.connector_transaction_id
        for b in settled_breaks
        if b.break_type == "missing_in_file"
    }
    file_fee = {
        b.external_ref or b.connector_transaction_id: b.file_fee_minor
        for b in settled_breaks
        if b.file_fee_minor is not None
    }

    profiles_by_merchant: dict[str, list[MerchantProfileRow]] | None = None
    if profile_rows is not None:
        profiles_by_merchant = {}
        for profile in profile_rows:
            profiles_by_merchant.setdefault(profile.merchant_id, []).append(profile)

    pricing_by_key: dict[tuple[str, str, str, str], list[MerchantPricingRow]] | None = None
    if pricing_rows is not None:
        pricing_by_key = {}
        for pricing in pricing_rows:
            if pricing.pricing_model == "BLENDED":
                pricing_by_key.setdefault(
                    (pricing.merchant_id, pricing.card_scheme, pricing.region_type, pricing.currency),
                    [],
                ).append(pricing)

    rows: dict[tuple[str, str, str, str], _FeeAcc] = {}
    for p in planned:
        if p.event_type != "settled":
            continue
        ev = p.event
        day = ev.event_date_vn
        if _is_test_merchant(profiles_by_merchant, ev.merchant_id, day):
            continue

        key = (day.isoformat(), ev.merchant_id, ev.card_network, ev.currency)
        acc = rows.setdefault(key, _FeeAcc())
        gross_abs = abs(ev.amount_minor)
        acc.gmv_minor += p.gross_minor

        cost = event_cost(ev)
        acc.expected_cost_minor += (
            _round_half_up(
                Decimal(gross_abs) * (cost.expected_fee_pct + cost.fx_fee_pct) / Decimal(100)
            )
            + cost.expected_fixed_fee_minor
        )

        if p.external_ref not in missing:
            default_file_fee = p.billed.total if hasattr(p, "billed") else p.fee_minor
            acc.file_cost_minor += file_fee.get(p.external_ref, default_file_fee)
            acc.file_attempts += 1

        if pricing_by_key is not None and not acc.missing_pricing:
            pricing = _match_pricing(
                pricing_by_key,
                ev.merchant_id,
                ev.card_network,
                region_of(ev.issuer_country),
                ev.card_funding or None,
                ev.currency,
                day,
            )
            if pricing is None:
                acc.missing_pricing = True
            else:
                gross_dec = Decimal(gross_abs)
                rev = gross_dec * pricing.blended_pct / Decimal(100) + Decimal(pricing.fixed_fee_minor)
                if ev.currency != "VND":
                    rev += gross_dec * pricing.fx_surcharge_pct / Decimal(100)
                acc.revenue_decimal += rev

    with open(out_dir / "fee_expected.csv", "w", newline="", encoding="utf-8") as f:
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
                "file_cost_currency",
                "expected_revenue_minor",
                "expected_margin_minor",
            ]
        )
        for (day, merchant, network, currency), acc in sorted(rows.items()):
            file_cost_currency = "VND" if connector == "kestrel" else currency
            if pricing_by_key is None or acc.missing_pricing:
                exp_rev_str = ""
                exp_margin_str = ""
            else:
                exp_rev = _round_half_up(acc.revenue_decimal)
                exp_margin = exp_rev - acc.expected_cost_minor
                exp_rev_str = str(exp_rev)
                exp_margin_str = str(exp_margin)
            writer.writerow(
                [
                    day,
                    merchant,
                    connector,
                    network,
                    currency,
                    acc.gmv_minor,
                    acc.expected_cost_minor,
                    acc.file_cost_minor,
                    acc.file_attempts,
                    file_cost_currency,
                    exp_rev_str,
                    exp_margin_str,
                ]
            )


def write_settle_answers(
    answers_dir: Path,
    breaks: Sequence[Break],
    file_events: Sequence[FileEvent],
    specs: Sequence[FileSpec],
    planned: Sequence[Planned],
    *,
    connector: str = "ibis",
    d3_late: Sequence[int] = (),
    scenario: str = "D3",
    file_name_fn: Callable[[date, int], str] = stl_file_name,
    extra_csv: Mapping[str, tuple[Sequence[str], Sequence[Sequence[str]]]] | None = None,
    line_key_fn: Callable[[Any], tuple[str, str] | None] = _stl_line_key,
    pricing_rows: Sequence[MerchantPricingRow] | None = None,
    profile_rows: Sequence[MerchantProfileRow] | None = None,
) -> Path:
    """Write settlement answers of one connector into ``answers/settle/<connector>/``.

    Files: ``recon_breaks.csv``, ``file_events.csv``, ``settlement_expected.csv.gz``,
    ``scenarios.csv`` (``d3_late`` indices tagged ``scenario``), plus ``extra_csv`` files given as
    ``name -> (header, rows)``; ``file_name_fn`` names a file from ``(date, part)``; ``line_key_fn`` maps a
    file line to ``(event_type, external_ref)`` or None for lines that settle nothing. Written into a temporary folder then swapped in, so a reader never sees a
    half-written set.
    """
    final = settle_answers_dir(answers_dir, connector)
    tmp = final.with_name(final.name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    v = str(SCHEMA_VERSION)

    def opt(value: object) -> str:
        return "" if value is None else str(value)

    # Delivery time and line currency of every delivered file, for the break columns.
    file_delivered: dict[str, str] = {}
    line_currency: dict[tuple[str, str, str], str] = {}
    for spec in specs:
        fname = file_name_fn(spec.settlement_date, spec.part)
        file_delivered.setdefault(fname, _format_utc_iso(spec.delivered_at))
        for line in spec.lines:
            key = line_key_fn(line)
            if key is not None:
                line_currency.setdefault((fname, *key), line.currency)
    planned_currency = {(p.event_type, p.external_ref): p.currency for p in planned}

    with open(tmp / "recon_breaks.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "schema_version",
                "connector",
                "break_type",
                "event_type",
                "external_ref",
                "parent_ref",
                "connector_transaction_id",
                "file_name",
                "settlement_date",
                "expected_gross_minor",
                "file_gross_minor",
                "expected_fee_minor",
                "file_fee_minor",
                "currency",
                "delivered_at_utc",
            ]
        )
        for b in breaks:
            ref = b.external_ref or b.connector_transaction_id
            fname = b.file_name or ""
            currency = line_currency.get((fname, b.event_type, ref)) or planned_currency.get((b.event_type, ref), "")
            writer.writerow(
                [
                    v,
                    connector,
                    b.break_type,
                    b.event_type,
                    b.external_ref or b.connector_transaction_id,
                    b.connector_transaction_id,
                    b.connector_transaction_id,
                    b.file_name or "",
                    b.settlement_date.isoformat() if b.settlement_date is not None else "",
                    opt(b.expected_gross_minor),
                    opt(b.file_gross_minor),
                    opt(b.expected_fee_minor),
                    opt(b.file_fee_minor),
                    currency if fname else "",
                    file_delivered.get(fname, ""),
                ]
            )

    with open(tmp / "file_events.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["schema_version", "file_name", "kind", "expected_outcome", "quarantined_rows"])
        for fe in file_events:
            writer.writerow([v, fe.file_name, fe.kind, fe.expected_outcome, str(fe.quarantined_rows)])

    write_fee_expected(
        tmp,
        planned,
        breaks,
        connector=connector,
        pricing_rows=pricing_rows,
        profile_rows=profile_rows,
    )

    active_specs = _active_file_specs(specs)
    settled_location: dict[tuple[str, str], tuple[str, str]] = {}
    for spec in active_specs:
        fname = file_name_fn(spec.settlement_date, spec.part)
        delivered_str = _format_utc_iso(spec.delivered_at)
        for line in spec.lines:
            key = line_key_fn(line)
            if key is not None:
                settled_location.setdefault(key, (fname, delivered_str, spec.settlement_date.isoformat()))

    with (
        gzip.GzipFile(tmp / "settlement_expected.csv.gz", "wb", mtime=0) as gz,
        io.TextIOWrapper(gz, encoding="utf-8", newline="") as f,
    ):
        writer = csv.writer(f)
        writer.writerow(
            [
                "schema_version",
                "event_type",
                "external_ref",
                "parent_ref",
                "connector_transaction_id",
                "vn_event_date",
                "due_date",
                "gross_minor",
                "fee_minor",
                "currency",
                "file_name",
                "delivered_at_utc",
                "card_network",
                "settlement_date",
                "contract_due_date",
            ]
        )
        for p in planned:
            fname, delivered_str, settled_on = settled_location.get((p.event_type, p.external_ref), ("", "", ""))
            writer.writerow(
                [
                    v,
                    p.event_type,
                    p.external_ref,
                    p.parent_ref,
                    p.parent_ref,
                    vn_date(p.event_at_utc).isoformat(),
                    p.due_date.isoformat(),
                    str(p.gross_minor),
                    str(p.fee_minor),
                    p.currency,
                    fname,
                    delivered_str,
                    p.event.card_network or "",
                    settled_on,
                    (p.contract_due_date or p.due_date).isoformat(),
                ]
            )

    with open(tmp / "scenarios.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["schema_version", "scenario", "event_type", "external_ref", "vn_event_date", "due_date"])
        for idx in sorted(d3_late):
            p = planned[idx]
            writer.writerow(
                [v, scenario, p.event_type, p.external_ref, vn_date(p.event_at_utc).isoformat(), p.due_date.isoformat()]
            )

    for name, (header, rows) in (extra_csv or {}).items():
        with open(tmp / name, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(header)
            writer.writerows(rows)

    shutil.rmtree(final, ignore_errors=True)
    os.replace(tmp, final)
    return final


def write_fraud_answers(answers_dir: Path, labels: Sequence[FraudLabel], files: Sequence[FraudFile]) -> Path:
    """``answers/fraud/``: ``fraud_labels.csv``, ``fraud_reports_expected.csv``, ``file_events.csv`` (spec Lát A §3.5).

    Written into a temporary folder then swapped in, like the settle answers.
    """
    final = answers_dir / "fraud"
    tmp = final.with_name(final.name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    v = str(SCHEMA_VERSION)
    with open(tmp / "fraud_labels.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["schema_version", "payment_id", "merchant_id", "fraud_kind", "has_dispute", "has_report",
                    "report_id", "note"])
        for lab in sorted(labels, key=lambda lab: lab.payment.payment_id):
            w.writerow([v, lab.payment.payment_id, lab.payment.merchant_id, "minimal",
                        str(lab.has_dispute).lower(), str(lab.has_report).lower(), lab.report_id, lab.note])
    with open(tmp / "fraud_reports_expected.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["schema_version", *FRAUD_HEADER])
        w.writerows([v, *row] for row in expected_reports(labels))
    with open(tmp / "file_events.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["schema_version", "file_name", "kind", "expected_outcome", "quarantined_rows"])
        w.writerows([v, name, kind, outcome, str(bad)] for name, kind, outcome, bad in fraud_file_events(files))
    shutil.rmtree(final, ignore_errors=True)
    os.replace(tmp, final)
    return final


RECON_META_FILE = "recon_meta.json"


def write_recon_meta(answers_dir: Path, deliveries: Sequence[datetime]) -> Path:
    """``answers/settle/recon_meta.json``: the VN date of the last file delivery of any connector,
    the one ``as_of`` at which the settle answers describe what recon sees (spec 2026-12-13 §6)."""
    if not deliveries:
        raise ValueError("no deliveries")
    last = max(deliveries).astimezone(VN_TZ).date()
    out = answers_dir / "settle" / RECON_META_FILE
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_name(out.name + ".tmp")
    tmp.write_text(json.dumps({"schema_version": 1, "last_delivery_vn": last.isoformat()}) + "\n", encoding="utf-8")
    os.replace(tmp, out)
    return out
