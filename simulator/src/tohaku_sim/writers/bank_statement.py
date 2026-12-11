"""Bank statement of the PSP account: one line per positive payout batch of every connector.

docs/05 §7.4, decisions/013, spec 2026-12-10 Lát B §5.3. Files are ``bank_statement_<date>.csv``
(one per statement day, no parts). Faults and the expected status of every batch go to
``answers/settle/bank/`` (``bank_breaks.csv``, ``bank_expected.csv``).
"""
from __future__ import annotations

import csv
import io
import os
import shutil
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from pathlib import Path

import numpy as np

from tohaku_sim.ledger.money_events import SCHEMA_VERSION
from tohaku_sim.world.calendar import add_business_days
from tohaku_sim.writers.answers import _active_file_specs, settle_answers_dir
from tohaku_sim.writers.heron_itemized import format_amount
from tohaku_sim.writers.ibis_stl import stl_file_name
from tohaku_sim.writers.landing import write_atomic

BANK_DIR = "bank_statement"
HEADER = ("statement_date", "value_date", "amount", "currency", "counterparty", "description")
FEE_MINOR = 11_000  # VND transfer fee deducted by the bank
N_FEE, N_MISSING, N_MERGED, N_TRUNCATED = 3, 2, 2, 5  # docs/05 §7.4, per year
TRUNCATED_LEN = 12
_MATCH_WINDOW_DAYS = 3  # calendar days standing in for "+-1 business day" when judging a unique amount


@dataclass(frozen=True)
class Batch:
    connector: str
    ref: str  # Kestrel Batch Number, Heron automatic_payout_id, Ibis STL file name (part 1)
    currency: str
    settlement_date: date
    payout_minor: int  # money received by the PSP bank; <= 0 means no statement line


@dataclass(frozen=True)
class BankLine:
    statement_date: date
    value_date: date
    amount_minor: int
    currency: str
    counterparty: str
    description: str


@dataclass(frozen=True)
class BankBreak:
    batch: Batch
    break_type: str  # fee_deducted | missing | merged | description_truncated
    statement_amount_minor: int | None
    merged_with: str = ""
    statement_date: date | None = None


@dataclass(frozen=True)
class BankExpected:
    batch: Batch
    status: str  # matched | amount_diff | merged | missing_in_bank | matched_by_amount | unidentified | not_expected
    statement_amount_minor: int | None
    statement_date: date | None


@dataclass(frozen=True)
class BankPlan:
    lines: list[BankLine]
    breaks: list[BankBreak]
    expected: list[BankExpected]


def counterparty(connector: str) -> str:
    return connector.upper()


def batches_from_specs(connector: str, specs: Sequence) -> list[Batch]:
    """Payout batches of the files the platform finally loads (superseded and truncated files are skipped).

    Ibis and Kestrel state the payout in a payout line; Heron has none, so a payout is the sum of the net
    of its lines (a line repeated by a duplicate fault counts once, an unreadable line not at all).
    """
    active = _active_file_specs(specs)
    out: list[Batch] = []
    if connector == "heron":
        net: dict[tuple[str, date, str], int] = {}
        seen: set[tuple[str, str, str, str]] = set()
        for spec in active:
            for ln in spec.lines:
                key = (ln.payout_id, ln.category, ln.source_id, ln.charge_id)
                if ln.raw_override is not None or key in seen:
                    continue
                seen.add(key)
                k = (ln.payout_id, spec.settlement_date, ln.currency)
                net[k] = net.get(k, 0) + ln.net_minor
        return [Batch(connector, ref, cur, day, total) for (ref, day, cur), total in sorted(net.items())]
    for spec in active:
        for ln in spec.lines:
            if ln.event != "payout":
                continue
            ref = str(ln.batch_number) if connector == "kestrel" else stl_file_name(spec.settlement_date, 1)
            out.append(Batch(connector, ref, ln.currency, spec.settlement_date, -ln.net_minor))
    return sorted(out, key=lambda b: (b.settlement_date, b.currency, b.ref))


def _description(connector: str, ref: str) -> str:
    return f"{counterparty(connector)} {ref}"


def plan_bank_statement(batches: Iterable[Batch], rng: np.random.Generator) -> BankPlan:
    """Statement lines, planted faults and the expected status of every batch."""
    batches = sorted(batches, key=lambda b: (b.settlement_date, b.connector, b.currency, b.ref))
    paying = [b for b in batches if b.payout_minor > 0]
    value = {b: add_business_days(b.settlement_date, int(rng.integers(0, 2))) for b in paying}

    free = set(paying)

    def take(pool: list[Batch], k: int) -> list[Batch]:
        pool = [b for b in pool if b in free]
        picked = [pool[i] for i in sorted(rng.choice(len(pool), size=min(k, len(pool)), replace=False))] if pool else []
        free.difference_update(picked)
        return picked

    # Two consecutive batches of one connector and currency paid as one transfer.
    pairs: list[tuple[Batch, Batch]] = []
    for _ in range(N_MERGED):
        by_key: dict[tuple[str, str], list[Batch]] = defaultdict(list)
        for b in paying:
            by_key[(b.connector, b.currency)].append(b)
        cands = [
            (a, b) for seq in by_key.values() for a, b in zip(seq, seq[1:], strict=False) if a in free and b in free
        ]
        if not cands:
            break
        a, b = cands[int(rng.integers(0, len(cands)))]
        free.difference_update((a, b))
        pairs.append((a, b))
    missing = take([b for b in paying], N_MISSING)
    fee = take([b for b in paying if b.currency == "VND" and b.payout_minor > FEE_MINOR], N_FEE)
    trunc = take([b for b in paying if len(_description(b.connector, b.ref)) > TRUNCATED_LEN], N_TRUNCATED)

    lines: list[BankLine] = []
    breaks: list[BankBreak] = []
    status: dict[Batch, tuple[str, int | None, date | None]] = {}
    merged_member = {b for pair in pairs for b in pair}
    skipped = set(missing) | merged_member
    for b in paying:
        if b in skipped:
            continue
        amount, desc = b.payout_minor, _description(b.connector, b.ref)
        if b in fee:
            amount -= FEE_MINOR
            breaks.append(BankBreak(b, "fee_deducted", amount, statement_date=value[b]))
            status[b] = ("amount_diff", amount, value[b])
        elif b in trunc:
            desc = desc[:TRUNCATED_LEN]
            breaks.append(BankBreak(b, "description_truncated", amount, statement_date=value[b]))
            twins = [
                o for o in paying
                if o is not b and (o.connector, o.currency, o.payout_minor) == (b.connector, b.currency, b.payout_minor)
                and abs((o.settlement_date - b.settlement_date).days) <= _MATCH_WINDOW_DAYS
            ]
            status[b] = ("unidentified" if twins else "matched_by_amount", amount, value[b])
        else:
            status[b] = ("matched", amount, value[b])
        lines.append(BankLine(value[b], value[b], amount, b.currency, counterparty(b.connector), desc))
    for b in missing:
        breaks.append(BankBreak(b, "missing", None))
        status[b] = ("missing_in_bank", None, None)
    for a, b in pairs:
        day, total = value[b], a.payout_minor + b.payout_minor
        desc = f"{_description(a.connector, a.ref)}+{b.ref}"
        lines.append(BankLine(day, day, total, a.currency, counterparty(a.connector), desc))
        for x, y in ((a, b), (b, a)):
            breaks.append(BankBreak(x, "merged", total, merged_with=y.ref, statement_date=day))
            status[x] = ("merged", total, day)

    expected = [
        BankExpected(b, *status[b]) if b in status else BankExpected(b, "not_expected", None, None) for b in batches
    ]
    lines.sort(key=lambda ln: (ln.statement_date, ln.counterparty, ln.description))
    breaks.sort(key=lambda x: (x.batch.settlement_date, x.batch.connector, x.batch.ref, x.batch.currency))
    return BankPlan(lines, breaks, expected)


def render_bank_statement(lines: Sequence[BankLine]) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(HEADER)
    for ln in lines:
        writer.writerow([
            ln.statement_date.isoformat(), ln.value_date.isoformat(), format_amount(ln.amount_minor, ln.currency),
            ln.currency, ln.counterparty, ln.description,
        ])
    return buf.getvalue().encode("utf-8")


def write_bank_statement(landing_dir: Path, lines: Sequence[BankLine]) -> list[Path]:
    """One file per statement day under ``landing/bank_statement/``, delivered at 09:00 UTC of that day."""
    by_day: dict[date, list[BankLine]] = defaultdict(list)
    for ln in lines:
        by_day[ln.statement_date].append(ln)
    paths = []
    for day, day_lines in sorted(by_day.items()):
        path = landing_dir / BANK_DIR / f"bank_statement_{day.isoformat()}.csv"
        write_atomic(path, render_bank_statement(day_lines), datetime.combine(day, time(9), tzinfo=UTC))
        paths.append(path)
    return paths


def _opt(value: object) -> str:
    return "" if value is None else str(value)


def write_bank_answers(answers_dir: Path, plan: BankPlan) -> Path:
    """``answers/settle/bank/``: written into a temporary folder, then swapped in."""
    final = settle_answers_dir(answers_dir, "bank")
    tmp = final.with_name(final.name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    v = str(SCHEMA_VERSION)
    with open(tmp / "bank_breaks.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["schema_version", "connector", "batch_ref", "currency", "settlement_date", "break_type",
                    "expected_amount_minor", "statement_amount_minor", "merged_with", "statement_date"])
        for x in plan.breaks:
            b = x.batch
            w.writerow([v, b.connector, b.ref, b.currency, b.settlement_date.isoformat(), x.break_type,
                        b.payout_minor, _opt(x.statement_amount_minor), x.merged_with,
                        x.statement_date.isoformat() if x.statement_date else ""])
    with open(tmp / "bank_expected.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["schema_version", "connector", "batch_ref", "currency", "settlement_date", "expected_payout_minor",
                    "expected_status", "statement_amount_minor", "statement_date"])
        for e in plan.expected:
            b = e.batch
            w.writerow([v, b.connector, b.ref, b.currency, b.settlement_date.isoformat(), b.payout_minor, e.status,
                        _opt(e.statement_amount_minor), e.statement_date.isoformat() if e.statement_date else ""])
    shutil.rmtree(final, ignore_errors=True)
    os.replace(tmp, final)
    return final
