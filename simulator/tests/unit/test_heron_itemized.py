"""Unit tests for the Heron itemized writer and its planning and fault logic."""
from __future__ import annotations

import csv
import io
from datetime import UTC, date, datetime, timedelta

import numpy as np

from tohaku_sim.settle.heron import build_heron_files, plan_heron
from tohaku_sim.settle.plan import LedgerEvent
from tohaku_sim.writers.heron_itemized import (
    HERON_FIELDS,
    HeronLine,
    format_amount,
    heron_file_name,
    payout_id,
    render_heron,
)

NEW = "m_new"
OLD = "m_old"
ONBOARDED = {NEW: date(2026, 2, 1), OLD: date(2025, 9, 1)}


def _ev(ref, at, *, etype="settled", merchant=OLD, amount=1_000_000, currency="VND", parent=None):
    return LedgerEvent(etype, "heron", ref, parent or f"ch_{ref}", merchant, "Visa", amount, currency, at)


def _utc(*a):
    return datetime(*a, tzinfo=UTC)


def test_file_name_and_amount_format():
    assert heron_file_name(date(2026, 3, 2)) == "payout_reconciliation_itemized_2026-03-02.csv"
    assert heron_file_name(date(2026, 3, 2), 2, 2).endswith("_part2.csv")
    assert format_amount(12345, "USD") == "123.45"
    assert format_amount(-5, "USD") == "-0.05"
    assert format_amount(1_000_000, "VND") == "1000000"


def test_cutoff_utc_and_new_merchant():
    # 2026-03-03 06:30 VN = 2026-03-02 23:30 UTC (Mon) -> UTC day Monday + 2 = Wed 03-04.
    early = _ev("c1", _utc(2026, 3, 2, 23, 30))
    # 07:00 VN = 00:00 UTC Tuesday 03-03 -> Thu 03-05.
    late = _ev("c2", _utc(2026, 3, 3, 0, 0))
    new = _ev("c3", _utc(2026, 3, 3, 0, 0), merchant=NEW)  # onboarded 2026-02-01, within 90 days
    dispute = _ev("d1", _utc(2026, 3, 3, 0, 0), etype="chargeback", amount=-1000)
    p = plan_heron([early, late, new, dispute], ONBOARDED)
    assert [x.due_date for x in p] == [date(2026, 3, 4), date(2026, 3, 5), date(2026, 3, 12), date(2026, 3, 4)]


def _events(n_days=12, per_day=40):
    out = []
    start = _utc(2026, 5, 4, 3, 0)
    for d in range(n_days):
        for k in range(per_day):
            at = start + timedelta(days=d, minutes=7 * k)
            cur = "USD" if k % 5 == 0 else "VND"
            amt = 2500 if cur == "USD" else 500_000 + 1000 * k
            out.append(_ev(f"cap{d}_{k}", at, amount=amt, currency=cur))
            if k % 10 == 1:
                out.append(_ev(f"ref{d}_{k}", at + timedelta(hours=1), etype="refund", amount=-amt, currency=cur,
                               parent=f"ch_cap{d}_{k}"))
            if k % 20 == 2:
                out.append(_ev(f"dsp{d}_{k}", at + timedelta(hours=2), etype="chargeback", amount=-amt,
                               currency=cur, parent=f"ch_cap{d}_{k}"))
                out.append(_ev(f"fee{d}_{k}", at + timedelta(hours=2), etype="chargeback_fee", amount=-1000,
                               currency=cur, parent=f"ch_cap{d}_{k}"))
    return out


def _build(seed=7):
    planned = plan_heron(_events(), ONBOARDED)
    return planned, *build_heron_files(planned, np.random.default_rng(seed))


def _rows(spec):
    return list(csv.DictReader(io.StringIO(render_heron(spec.lines))))


def test_files_format_and_invariants():
    planned, specs, breaks, events = _build()
    assert render_heron([]).strip().split(",") == list(HERON_FIELDS)
    assert not any(e.kind == "truncated" for e in events)
    assert {s.kind for s in specs} <= {"normal", "late", "resend", "correction"}
    seen_btx: set[str] = set()
    payouts: dict[tuple[date, str], str] = {}
    by_ref = {p.external_ref: p for p in planned}
    for s in specs:
        if s.kind in ("resend", "correction"):
            continue
        for row in _rows(s):
            if row["reporting_category"] not in ("charge", "refund", "dispute", "dispute_reversal", "fee"):
                continue  # malformed raw rows
            if len(row) != len(HERON_FIELDS) or row["balance_transaction_id"].startswith("txn_MALFORMED"):
                continue
            assert row["balance_transaction_id"] not in seen_btx
            seen_btx.add(row["balance_transaction_id"])
            key = (s.settlement_date, row["currency"])
            assert payouts.setdefault(key, row["automatic_payout_id"]) == row["automatic_payout_id"]
            assert row["automatic_payout_id"] == payout_id(*key)
            p = by_ref.get(row["source_id"])
            if p is None:
                continue  # missing_internal
            assert row["charge_id"] == p.parent_ref
            decimals = 2 if row["currency"] == "USD" else 0
            assert len(row["gross"].split(".")[1]) == decimals if decimals else "." not in row["gross"]
            cat = row["reporting_category"]
            if cat in ("refund", "dispute"):
                assert row["gross"].startswith("-")
            if cat == "fee":
                assert float(row["gross"]) == 0 and float(row["fee"]) > 0 and float(row["net"]) < 0
    assert len(payouts) == len(set(payouts))
    assert {b.break_type for b in breaks} <= {
        "missing_in_file", "missing_internal", "amount_diff", "fee_diff", "duplicate_in_file",
        "duplicate_across_files",
    }


def test_chargeback_fee_row_present():
    planned, specs, _, _ = _build()
    cats = {r["reporting_category"] for s in specs for r in _rows(s)}
    assert {"charge", "refund", "dispute", "fee"} <= cats


def test_file_events_and_determinism():
    _, specs, _, events = _build()
    kinds = [e.kind for e in events]
    assert kinds.count("late") >= 1 and kinds.count("correction") >= 1
    assert kinds.count("resend") == 2
    assert any(e.kind == "malformed" for e in events)
    assert any(s.parts == 2 for s in specs)
    _, specs2, _, _ = _build()
    assert [render_heron(s.lines) for s in specs] == [render_heron(s.lines) for s in specs2]


def test_line_net():
    ln = HeronLine("txn_1", "po", "s", "c", "charge", 1000, 30, "VND", _utc(2026, 1, 1), date(2026, 1, 3))
    assert ln.net_minor == 970
