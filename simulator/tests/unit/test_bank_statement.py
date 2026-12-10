"""Unit tests for the bank statement writer and its planted faults (docs/05 §7.4)."""
from __future__ import annotations

import csv
import io
import re
from datetime import date, timedelta

import numpy as np

from tests.unit.test_heron_itemized import _build as build_heron
from tohaku_sim.world.calendar import add_business_days, is_business_day
from tohaku_sim.writers.bank_statement import (
    HEADER,
    Batch,
    batches_from_specs,
    plan_bank_statement,
    render_bank_statement,
    write_bank_answers,
    write_bank_statement,
)


def _batches(days: int = 120) -> list[Batch]:
    out, day, n = [], date(2026, 1, 5), 0
    while len(out) < days * 3:
        if is_business_day(day):
            n += 1
            out += [
                Batch("kestrel", str(n), "VND", day, 5_000_000 + n * 1000),
                Batch("heron", f"po_{day:%Y%m%d}_VND", "VND", day, 7_000_000 + n * 1000),
                Batch("heron", f"po_{day:%Y%m%d}_USD", "USD", day, 12_345 + n),
            ]
        day += timedelta(days=1)
    return out


def test_faults_counts_lines_and_value_dates():
    batches = _batches() + [Batch("kestrel", "999", "VND", date(2026, 8, 3), -40_000)]
    plan = plan_bank_statement(batches, np.random.default_rng(3))
    kinds = [b.break_type for b in plan.breaks]
    assert kinds.count("fee_deducted") == 3
    assert kinds.count("missing") == 2
    assert kinds.count("merged") == 4  # two merged transfers, one break row per batch
    assert kinds.count("description_truncated") == 5
    # one line per positive batch, minus 2 missing, minus 2 merged transfers (2 batches -> 1 line)
    assert len(plan.lines) == 360 - 2 - 2
    status = {(e.batch.connector, e.batch.ref): e.status for e in plan.expected}
    assert status[("kestrel", "999")] == "not_expected"
    assert sum(s == "missing_in_bank" for s in status.values()) == 2
    for ln in plan.lines:
        assert is_business_day(ln.value_date)
    by_ref = {(b.connector, b.ref, b.currency): b for b in batches}
    for e in plan.expected:
        if e.status == "matched":
            ln = next(x for x in plan.lines if x.description.endswith(e.batch.ref) and x.currency == e.batch.currency)
            assert ln.value_date in (e.batch.settlement_date, add_business_days(e.batch.settlement_date, 1))
            assert ln.amount_minor == by_ref[(e.batch.connector, e.batch.ref, e.batch.currency)].payout_minor
    fee_breaks = [b for b in plan.breaks if b.break_type == "fee_deducted"]
    assert all(b.batch.payout_minor - b.statement_amount_minor == 11_000 for b in fee_breaks)
    for b in plan.breaks:
        if b.break_type == "description_truncated":
            ln = next(x for x in plan.lines if x.amount_minor == b.statement_amount_minor and len(x.description) == 12)
            assert not ln.description.endswith(b.batch.ref)


def test_merged_line_sums_two_consecutive_batches_and_is_deterministic():
    plan = plan_bank_statement(_batches(), np.random.default_rng(3))
    merged = [ln for ln in plan.lines if "+" in ln.description]
    assert len(merged) == 2
    for ln in merged:
        first, second = ln.description.split(" ", 1)[1].split("+")
        assert first != second
    again = plan_bank_statement(_batches(), np.random.default_rng(3))
    assert again == plan


def test_files_match_the_pipeline_contract(tmp_path):
    plan = plan_bank_statement(_batches(), np.random.default_rng(3))
    paths = write_bank_statement(tmp_path, plan.lines)
    assert paths and sum(len(p.read_text().splitlines()) - 1 for p in paths) == len(plan.lines)
    for p in paths:
        assert re.fullmatch(r"bank_statement_\d{4}-\d{2}-\d{2}\.csv", p.name)
        assert p.parent.name == "bank_statement"
        rows = list(csv.reader(io.StringIO(p.read_text())))
        assert tuple(rows[0]) == HEADER
        for r in rows[1:]:
            assert len(r) == 6 and re.fullmatch(r"-?\d+(\.\d+)?", r[2])
    usd = render_bank_statement([ln for ln in plan.lines if ln.currency == "USD"][:1]).decode()
    assert re.search(r",\d+\.\d\d,USD,HERON,", usd)

    out = write_bank_answers(tmp_path / "answers", plan)
    assert out == tmp_path / "answers" / "settle" / "bank"
    assert {p.name for p in out.iterdir()} == {"bank_breaks.csv", "bank_expected.csv"}
    with open(out / "bank_expected.csv", newline="") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == len(plan.expected) and {r["schema_version"] for r in rows} == {"2"}


def test_heron_batch_payout_is_the_sum_of_net_per_payout_and_currency():
    from datetime import UTC, datetime

    from tohaku_sim.settle.heron import HeronFileSpec
    from tohaku_sim.writers.heron_itemized import HeronLine

    day, at = date(2026, 3, 4), datetime(2026, 3, 4, 3, tzinfo=UTC)

    def line(cat, ref, gross, fee, cur="VND", raw=None):
        return HeronLine(f"txn_{ref}", f"po_20260304_{cur}", ref, f"ch_{ref}", cat, gross, fee, cur, at, day,
                         raw_override=raw)

    lines = [
        line("charge", "A", 1_000_000, 20_000), line("refund", "B", -200_000, 0),
        line("charge", "A", 1_000_000, 20_000),  # repeated by a duplicate fault: counted once
        line("charge", "X", 9, 0, raw="garbage"),  # unreadable: not counted
        line("charge", "U", 1_000, 10, cur="USD"),
    ]
    spec = HeronFileSpec(day, 1, 1, lines, at)
    got = {(b.ref, b.currency): b.payout_minor for b in batches_from_specs("heron", [spec])}
    assert got == {("po_20260304_VND", "VND"): 780_000, ("po_20260304_USD", "USD"): 990}
    _planned, specs, _b, _e = build_heron()
    assert all(b.ref.startswith("po_") for b in batches_from_specs("heron", specs))
