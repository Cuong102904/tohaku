"""Unit tests for Ibis settlement fault injection and answer generation."""
from __future__ import annotations

import csv
import gzip
import io
from collections import Counter
from datetime import UTC, date, datetime, timedelta

import numpy as np
import pytest

from tohaku_sim.settle.faults import (
    BREAK_SHARES,
    FileSpec,
    build_files,
)
from tohaku_sim.settle.plan import Capture, Planned, plan_settlement, vn_date
from tohaku_sim.writers.answers import write_settle_answers
from tohaku_sim.writers.ibis_stl import SB_FIELDS, render_stl, stl_file_name


def _make_planned(n: int = 2000, *, start_day: date = date(2026, 3, 2)) -> list[Planned]:
    """Build `n` deterministic Ibis captures spread across ~20 weekdays."""
    rng = np.random.default_rng(12345)
    networks = ("Visa", "Mastercard", "JCB", "Napas")
    captures: list[Capture] = []
    for i in range(n):
        day_offset = i % 28
        # Spread across March 2026 so due_dates span ~20 business days.
        cap_dt = datetime(start_day.year, start_day.month, start_day.day, 3, 0) + timedelta(
            days=day_offset,
            seconds=i,
        )
        net = networks[i % len(networks)]
        currency = "USD" if (net != "Napas" and i % 7 == 0) else "VND"
        amount = int(rng.integers(50, 500) * 100) if currency == "USD" else int(rng.integers(50, 3000) * 1000)
        captures.append(
            Capture(
                attempt_id=f"pay_{i:06d}_1",
                connector_transaction_id=f"IBIS{i:013d}",
                merchant_id=f"mrc_{i % 10:03d}",
                amount_minor=amount,
                currency=currency,
                card_network=net,
                captured_at_utc=cap_dt,
            )
        )
    return plan_settlement(captures)


def _active_specs(specs: list[FileSpec]) -> dict[tuple[date, int], FileSpec]:
    """Return the winning loaded FileSpec per (settlement_date, part), mirroring §4.2."""
    by_key: dict[tuple[date, int], FileSpec] = {}
    for spec in specs:
        if spec.kind in ("truncated", "resend"):
            continue
        key = (spec.settlement_date, spec.part)
        if key not in by_key or spec.delivered_at > by_key[key].delivered_at:
            by_key[key] = spec
    return by_key


def test_break_count_is_half_percent() -> None:
    planned = _make_planned(2000)
    _, breaks, _ = build_files(planned, np.random.default_rng(42))
    assert len(breaks) == round(0.005 * len(planned))

    planned_large = _make_planned(3600)
    _, breaks_large, _ = build_files(planned_large, np.random.default_rng(42))
    assert len(breaks_large) == round(0.005 * len(planned_large))


def test_break_mix_within_one_of_share() -> None:
    planned = _make_planned(4000)
    _, breaks, _ = build_files(planned, np.random.default_rng(99))
    counts = Counter(b.break_type for b in breaks)
    assert set(counts) <= set(BREAK_SHARES)
    total = len(breaks)
    for break_type, share in BREAK_SHARES.items():
        assert abs(counts[break_type] - total * share) <= 1.0


def test_missing_internal_ids_not_in_oltp_set() -> None:
    planned = _make_planned(2000)
    oltp_ids = {p.capture.connector_transaction_id for p in planned}
    specs, breaks, _ = build_files(planned, np.random.default_rng(42))

    missing_internal = [b for b in breaks if b.break_type == "missing_internal"]
    assert len(missing_internal) >= 1

    active = _active_specs(specs)
    by_name = {stl_file_name(s.settlement_date, s.part): s for s in active.values()}

    for b in missing_internal:
        assert b.connector_transaction_id not in oltp_ids
        assert b.file_name is not None
        assert b.settlement_date is not None
        assert b.expected_gross_minor is None
        assert b.expected_fee_minor is None
        assert b.file_gross_minor is not None
        assert b.file_fee_minor is not None
        spec = by_name[b.file_name]
        assert any(
            line.raw_override is None and line.transaction_id == b.connector_transaction_id
            for line in spec.lines
        )


def test_duplicate_in_file_appears_twice_same_file() -> None:
    planned = _make_planned(2000)
    specs, breaks, _ = build_files(planned, np.random.default_rng(42))

    dup_in_file = [b for b in breaks if b.break_type == "duplicate_in_file"]
    assert len(dup_in_file) >= 1

    active = _active_specs(specs)
    by_name = {stl_file_name(s.settlement_date, s.part): s for s in active.values()}

    for b in dup_in_file:
        assert b.file_name is not None
        spec = by_name[b.file_name]
        matches = [
            line
            for line in spec.lines
            if line.raw_override is None and line.transaction_id == b.connector_transaction_id
        ]
        assert len(matches) == 2


def test_duplicate_across_files_original_not_on_corrected_day() -> None:
    planned = _make_planned(2000)
    specs, breaks, _ = build_files(planned, np.random.default_rng(42))

    correction_dates = {s.settlement_date for s in specs if s.kind == "correction"}
    assert len(correction_dates) == 1

    dup_across = [b for b in breaks if b.break_type == "duplicate_across_files"]
    assert len(dup_across) >= 1

    active = _active_specs(specs)
    by_name = {stl_file_name(s.settlement_date, s.part): s for s in active.values()}
    for b in dup_across:
        assert b.file_name is not None
        occurrences = [
            (s.settlement_date, s.delivered_at)
            for s in active.values()
            for line in s.lines
            if line.raw_override is None and line.transaction_id == b.connector_transaction_id
        ]
        assert len(occurrences) == 2
        occurrences.sort(key=lambda x: x[1])
        orig_date, orig_delivered = occurrences[0]
        dup_date, dup_delivered = occurrences[1]
        assert orig_date not in correction_dates
        assert dup_delivered > orig_delivered
        assert b.file_name in by_name
        assert b.settlement_date == dup_date


def test_correction_changes_no_broken_line() -> None:
    planned = _make_planned(2000)
    specs, breaks, file_events = build_files(planned, np.random.default_rng(42))

    broken_ids = {b.connector_transaction_id for b in breaks}
    corr_specs = [s for s in specs if s.kind == "correction"]
    assert len(corr_specs) >= 1
    corr_dates = {s.settlement_date for s in corr_specs}
    assert len(corr_dates) == 1
    corr_date = next(iter(corr_dates))

    orig_parts = {s.part: s for s in specs if s.settlement_date == corr_date and s.kind == "normal"}
    corr_parts = {s.part: s for s in corr_specs}
    assert set(orig_parts) == set(corr_parts)

    changed_ids: list[str] = []
    for part, corr_spec in corr_parts.items():
        orig_spec = orig_parts[part]
        assert corr_spec.delivered_at > orig_spec.delivered_at
        assert len(corr_spec.lines) == len(orig_spec.lines)
        for orig_line, corr_line in zip(orig_spec.lines, corr_spec.lines, strict=False):
            assert orig_line.transaction_id == corr_line.transaction_id
            assert orig_line.gross_minor == corr_line.gross_minor
            assert orig_line.fee_minor == corr_line.fee_minor
            if orig_line.completed_at != corr_line.completed_at:
                changed_ids.append(corr_line.transaction_id)

    assert 5 <= len(changed_ids) <= 15
    assert set(changed_ids).isdisjoint(broken_ids)
    assert any(fe.kind == "correction" and fe.expected_outcome == "replaces_batch" for fe in file_events)


def test_truncated_followed_by_full_file() -> None:
    planned = _make_planned(2000)
    specs, _, file_events = build_files(planned, np.random.default_rng(42))

    trunc_specs = [s for s in specs if s.kind == "truncated"]
    full_specs = [s for s in specs if s.kind == "full_after_truncated"]
    assert len(trunc_specs) == 1
    assert len(full_specs) == 1

    trunc = trunc_specs[0]
    full = full_specs[0]
    assert trunc.settlement_date == full.settlement_date
    assert trunc.part == full.part
    assert trunc.truncate_after is not None
    assert 0 <= trunc.truncate_after < len(trunc.lines)
    assert full.truncate_after is None
    assert full.delivered_at > trunc.delivered_at
    assert full.delivered_at - trunc.delivered_at >= timedelta(hours=12)

    trunc_bytes = render_stl(
        trunc.settlement_date, trunc.part, trunc.lines, truncate_after=trunc.truncate_after
    )
    rows = list(csv.reader(io.StringIO(trunc_bytes.decode("utf-8"))))
    sb_rows = [r for r in rows if r[0] == "SB"]
    sc_row = next(r for r in rows if r[0] == "SC")
    assert len(sb_rows) == trunc.truncate_after
    assert int(sc_row[1]) == len(trunc.lines)

    trunc_name = stl_file_name(trunc.settlement_date, trunc.part)
    assert any(
        fe.file_name == trunc_name and fe.kind == "truncated" and fe.expected_outcome == "rejected"
        for fe in file_events
    )


def test_payout_only_in_last_part() -> None:
    planned = _make_planned(2000)
    specs, _, _ = build_files(planned, np.random.default_rng(42))

    active = _active_specs(specs)
    parts_by_date: dict[date, list[FileSpec]] = {}
    for spec in active.values():
        parts_by_date.setdefault(spec.settlement_date, []).append(spec)

    multi_part_dates = [d for d, parts in parts_by_date.items() if len(parts) > 1]
    assert len(multi_part_dates) >= 3

    for parts in parts_by_date.values():
        parts.sort(key=lambda s: s.part)
        for p_spec in parts[:-1]:
            assert all(line.event != "payout" for line in p_spec.lines)
        last_spec = parts[-1]
        payout_lines = [line for line in last_spec.lines if line.event == "payout"]
        payment_lines = [
            line
            for p_spec in parts
            for line in p_spec.lines
            if line.raw_override is None and line.event == "payment"
        ]
        if payment_lines:
            assert len(payout_lines) == 1
            assert last_spec.lines[-1] == payout_lines[0]
            assert payout_lines[0].direction == "DR"
            expected_net = sum(line.gross_minor - line.fee_minor for line in payment_lines)
            assert payout_lines[0].gross_minor == expected_net

        if len(parts) > 1:
            for prev_spec, next_spec in zip(parts, parts[1:], strict=False):
                delta = next_spec.delivered_at - prev_spec.delivered_at
                assert timedelta(minutes=1) <= delta <= timedelta(minutes=30)


def test_malformed_lines_are_extra_not_replacing() -> None:
    planned = _make_planned(2000)
    specs, breaks, file_events = build_files(planned, np.random.default_rng(42))

    active = _active_specs(specs)
    valid_payment_lines = [
        line
        for spec in active.values()
        for line in spec.lines
        if line.raw_override is None and line.event == "payment"
    ]
    bad_lines = [
        line
        for spec in active.values()
        for line in spec.lines
        if line.raw_override is not None
    ]

    counts = Counter(b.break_type for b in breaks)
    expected_valid_payments = (
        len(planned)
        - counts["missing_in_file"]
        + counts["missing_internal"]
        + counts["duplicate_in_file"]
        + counts["duplicate_across_files"]
    )
    assert len(valid_payment_lines) == expected_valid_payments
    assert 12 <= len(bad_lines) <= 22

    quarantined_events = [fe for fe in file_events if fe.expected_outcome == "row_quarantined"]
    assert len(quarantined_events) >= 1
    assert sum(fe.quarantined_rows for fe in quarantined_events) == len(bad_lines)

    for line in bad_lines:
        assert line.raw_override is not None
        parsed = next(csv.reader(io.StringIO(line.raw_override)))
        assert parsed[0] == "SB"
        is_wrong_len = len(parsed[1:]) != len(SB_FIELDS)
        is_bad_amt = False
        if not is_wrong_len:
            gross_str = parsed[1 + SB_FIELDS.index("gross_transaction_amount")]
            is_bad_amt = not gross_str.isdigit()
        assert is_wrong_len or is_bad_amt


def test_every_capture_has_one_outcome(tmp_path) -> None:
    planned = _make_planned(2000)
    specs, breaks, file_events = build_files(planned, np.random.default_rng(42))
    write_settle_answers(tmp_path, breaks, file_events, specs, planned)

    missing_ids = {b.connector_transaction_id for b in breaks if b.break_type == "missing_in_file"}
    with gzip.open(tmp_path / "settlement_expected.csv.gz", "rt", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    assert len(rows) == len(planned)
    seen_ids = set()
    for row in rows:
        tid = row["connector_transaction_id"]
        seen_ids.add(tid)
        if tid in missing_ids:
            assert row["file_name"] == ""
            assert row["delivered_at_utc"] == ""
        else:
            assert row["file_name"].startswith("STL-")
            assert row["delivered_at_utc"].endswith("Z")
            datetime.fromisoformat(row["delivered_at_utc"])
    assert seen_ids == {p.capture.connector_transaction_id for p in planned}


def test_late_file_delivered_after_due_date() -> None:
    planned = _make_planned(2000)
    specs, _, file_events = build_files(planned, np.random.default_rng(42))

    late_specs = [s for s in specs if s.kind == "late"]
    assert len(late_specs) == 2
    for s in late_specs:
        assert vn_date(s.delivered_at) > s.settlement_date
        assert any(
            fe.file_name == stl_file_name(s.settlement_date, s.part)
            and fe.kind == "late"
            and fe.expected_outcome == "loaded_late"
            for fe in file_events
        )


def test_resend_produces_identical_bytes_delivered_later() -> None:
    planned = _make_planned(2000)
    specs, _, file_events = build_files(planned, np.random.default_rng(42))

    resend_specs = [s for s in specs if s.kind == "resend"]
    assert len(resend_specs) == 2

    for resend in resend_specs:
        originals = [
            s
            for s in specs
            if s.settlement_date == resend.settlement_date
            and s.part == resend.part
            and s.kind == "normal"
        ]
        assert len(originals) == 1
        orig = originals[0]
        assert resend.delivered_at > orig.delivered_at
        orig_bytes = render_stl(orig.settlement_date, orig.part, orig.lines)
        resend_bytes = render_stl(resend.settlement_date, resend.part, resend.lines)
        assert orig_bytes == resend_bytes
        assert any(
            fe.file_name == stl_file_name(resend.settlement_date, resend.part)
            and fe.kind == "resend"
            and fe.expected_outcome == "skipped"
            for fe in file_events
        )


def test_answers_roundtrip_csv(tmp_path) -> None:
    planned = _make_planned(2000)
    specs, breaks, file_events = build_files(planned, np.random.default_rng(42))
    write_settle_answers(tmp_path, breaks, file_events, specs, planned)

    with open(tmp_path / "recon_breaks.csv", newline="", encoding="utf-8") as f:
        break_reader = csv.DictReader(f)
        assert break_reader.fieldnames == [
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
        break_rows = list(break_reader)
    assert len(break_rows) == len(breaks)
    assert all(r["connector"] == "ibis" for r in break_rows)

    with open(tmp_path / "file_events.csv", newline="", encoding="utf-8") as f:
        fe_reader = csv.DictReader(f)
        assert fe_reader.fieldnames == [
            "file_name",
            "kind",
            "expected_outcome",
            "quarantined_rows",
        ]
        fe_rows = list(fe_reader)
    assert len(fe_rows) == len(file_events)

    with gzip.open(tmp_path / "settlement_expected.csv.gz", "rt", encoding="utf-8") as f:
        exp_reader = csv.DictReader(f)
        assert exp_reader.fieldnames == [
            "connector_transaction_id",
            "vn_event_date",
            "due_date",
            "file_name",
            "delivered_at_utc",
        ]
        exp_rows = list(exp_reader)
    assert len(exp_rows) == len(planned)


def test_naive_delivered_at_rejected(tmp_path) -> None:
    naive_dt = datetime(2026, 3, 5, 6, 0)
    with pytest.raises(ValueError):
        FileSpec(
            settlement_date=date(2026, 3, 5),
            part=1,
            lines=[],
            delivered_at=naive_dt,
        )

    valid_spec = FileSpec(
        settlement_date=date(2026, 3, 5),
        part=1,
        lines=[],
        delivered_at=datetime(2026, 3, 4, 23, 0, tzinfo=UTC),
    )
    # Bypass __post_init__ to ensure write_settle_answers also rejects naive delivered_at.
    valid_spec.delivered_at = naive_dt
    with pytest.raises(ValueError):
        write_settle_answers(tmp_path, [], [], [valid_spec], [])


def test_determinism_same_seed_same_output() -> None:
    planned = _make_planned(2000)
    specs_a, breaks_a, events_a = build_files(planned, np.random.default_rng(777))
    specs_b, breaks_b, events_b = build_files(planned, np.random.default_rng(777))
    assert specs_a == specs_b
    assert breaks_a == breaks_b
    assert events_a == events_b


def test_amount_and_fee_diff_ranges_and_render_all() -> None:
    planned = _make_planned(2000)
    by_tid = {p.capture.connector_transaction_id: p for p in planned}
    specs, breaks, _ = build_files(planned, np.random.default_rng(42))

    amt_diffs = [b for b in breaks if b.break_type == "amount_diff"]
    fee_diffs = [b for b in breaks if b.break_type == "fee_diff"]
    assert len(amt_diffs) >= 1
    assert len(fee_diffs) >= 1

    for b in amt_diffs:
        p = by_tid[b.connector_transaction_id]
        assert b.expected_gross_minor == p.gross_minor
        assert b.file_gross_minor is not None
        diff = abs(b.file_gross_minor - p.gross_minor)
        if p.capture.currency == "VND":
            assert 1_000 <= diff <= 50_000
        else:
            assert 1 <= diff <= 500
        assert b.file_fee_minor == p.fee_minor

    for b in fee_diffs:
        p = by_tid[b.connector_transaction_id]
        assert b.expected_gross_minor == p.gross_minor
        assert b.file_gross_minor == p.gross_minor
        assert b.expected_fee_minor == p.fee_minor
        assert b.file_fee_minor is not None
        assert b.file_fee_minor != p.fee_minor
        if p.fee_minor > 0:
            ratio = abs(b.file_fee_minor - p.fee_minor) / p.fee_minor
            assert 0.04 <= ratio <= 0.51

    for spec in specs:
        rendered = render_stl(
            spec.settlement_date, spec.part, spec.lines, truncate_after=spec.truncate_after
        )
        assert len(rendered) > 0


def test_empty_planned_returns_empty(tmp_path) -> None:
    specs, breaks, events = build_files([], np.random.default_rng(42))
    assert (specs, breaks, events) == ([], [], [])
    write_settle_answers(tmp_path, breaks, events, specs, [])
    with gzip.open(tmp_path / "settlement_expected.csv.gz", "rt", encoding="utf-8") as f:
        assert list(csv.DictReader(f)) == []


def test_fee_expected_matches_independent_decimal_sums(tmp_path) -> None:
    """fee_expected.csv totals equal a Decimal recomputation from the tariff (docs/06), file side follows breaks."""
    from decimal import ROUND_HALF_UP, Decimal

    from tohaku_sim.world.connector_cost import cost_for

    planned = _make_planned(2000)
    specs, breaks, file_events = build_files(planned, np.random.default_rng(42))
    write_settle_answers(tmp_path, breaks, file_events, specs, planned)

    expected: dict[tuple, list[int]] = {}
    missing = {b.connector_transaction_id for b in breaks if b.break_type == "missing_in_file"}
    file_fee = {b.connector_transaction_id: b.file_fee_minor for b in breaks if b.file_fee_minor is not None}
    for p in planned:
        c = p.capture
        day = vn_date(c.captured_at_utc)
        row = cost_for("ibis", c.card_network, c.currency, day)
        fee = int(
            (Decimal(c.amount_minor) * row.expected_fee_pct / 100).quantize(Decimal(1), rounding=ROUND_HALF_UP)
        ) + row.expected_fixed_fee_minor
        acc = expected.setdefault((day.isoformat(), c.merchant_id, c.card_network, c.currency), [0, 0, 0])
        acc[0] += c.amount_minor
        acc[1] += fee
        if c.connector_transaction_id not in missing:
            acc[2] += file_fee.get(c.connector_transaction_id, fee)

    with open(tmp_path / "fee_expected.csv", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    got = {
        (r["date_vn"], r["merchant_id"], r["card_network"], r["currency"]): [
            int(r["gmv_minor"]),
            int(r["expected_cost_minor"]),
            int(r["file_cost_minor"]),
        ]
        for r in rows
    }
    assert got == expected
    assert {r["connector"] for r in rows} == {"ibis"}
