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
from tohaku_sim.settle.plan import LedgerEvent, Planned, plan_settlement, vn_date
from tohaku_sim.writers.answers import write_settle_answers
from tohaku_sim.writers.ibis_stl import SB_FIELDS, render_stl, stl_file_name


def _make_planned(n: int = 2000, *, start_day: date = date(2026, 3, 2)) -> list[Planned]:
    """Build ``n`` deterministic Ibis money events spread across ~20 weekdays.

    Every 10th event is a refund and every 50th a chargeback with its fee, so the faults run over
    every money event type (spec 2026-12-10 Lát A §3.4).
    """
    rng = np.random.default_rng(12345)
    networks = ("Visa", "Mastercard", "JCB", "Napas")
    events: list[LedgerEvent] = []
    for i in range(n):
        day_offset = i % 28
        at = datetime(start_day.year, start_day.month, start_day.day, 3, 0, tzinfo=UTC) + timedelta(
            days=day_offset, seconds=i
        )
        net = networks[i % len(networks)]
        currency = "USD" if (net != "Napas" and i % 7 == 0) else "VND"
        amount = int(rng.integers(50, 500) * 100) if currency == "USD" else int(rng.integers(50, 3000) * 1000)
        txn = f"IBIS{i:013d}"
        if i % 50 == 49:
            kinds = [("chargeback", f"cdsp_{i:06d}", -amount), ("chargeback_fee", f"cdsp_{i:06d}", 0)]
        elif i % 10 == 9:
            kinds = [("refund", f"{txn}_r{i:06d}", -amount // 2)]
        else:
            kinds = [("settled", txn, amount)]
        for event_type, ref, signed in kinds:
            events.append(
                LedgerEvent(
                    event_type=event_type,
                    connector="ibis",
                    external_ref=ref,
                    parent_ref=txn,
                    merchant_id=f"mrc_{i % 10:03d}",
                    card_network=net,
                    amount_minor=signed,
                    currency=currency,
                    event_at_utc=at,
                )
            )
    return plan_settlement(events)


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
    oltp_ids = {p.external_ref for p in planned}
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
            line.raw_override is None and (line.event, line.transaction_id) == (b.event_type, b.external_ref)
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
            if line.raw_override is None and (line.event, line.transaction_id) == (b.event_type, b.external_ref)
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
            if line.raw_override is None and (line.event, line.transaction_id) == (b.event_type, b.external_ref)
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
            if line.raw_override is None and line.event != "payout"
        ]
        if payment_lines:
            net: dict[str, int] = {}
            for line in payment_lines:
                net[line.currency] = net.get(line.currency, 0) + line.net_minor
            assert sorted(pl.currency for pl in payout_lines) == sorted(net)
            assert last_spec.lines[-len(payout_lines):] == payout_lines
            for pl in payout_lines:
                assert pl.direction == ("DR" if net[pl.currency] >= 0 else "CR")
                assert pl.gross_minor == abs(net[pl.currency])
                assert pl.fee_minor == 0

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
        if line.raw_override is None and line.event != "payout"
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

    missing_ids = {(b.event_type, b.external_ref) for b in breaks if b.break_type == "missing_in_file"}
    with gzip.open(tmp_path / "settle" / "ibis" / "settlement_expected.csv.gz", "rt", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    assert len(rows) == len(planned)
    seen_ids = set()
    for row in rows:
        key = (row["event_type"], row["external_ref"])
        seen_ids.add(key)
        if key in missing_ids:
            assert row["file_name"] == ""
            assert row["delivered_at_utc"] == ""
        else:
            assert row["file_name"].startswith("STL-")
            assert row["delivered_at_utc"].endswith("Z")
            datetime.fromisoformat(row["delivered_at_utc"])
    assert seen_ids == {(p.event_type, p.external_ref) for p in planned}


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

    with open(tmp_path / "settle" / "ibis" / "recon_breaks.csv", newline="", encoding="utf-8") as f:
        break_reader = csv.DictReader(f)
        assert break_reader.fieldnames == [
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
        break_rows = list(break_reader)
    assert len(break_rows) == len(breaks)
    assert all(r["connector"] == "ibis" for r in break_rows)

    with open(tmp_path / "settle" / "ibis" / "file_events.csv", newline="", encoding="utf-8") as f:
        fe_reader = csv.DictReader(f)
        assert fe_reader.fieldnames == [
            "schema_version",
            "file_name",
            "kind",
            "expected_outcome",
            "quarantined_rows",
        ]
        fe_rows = list(fe_reader)
    assert len(fe_rows) == len(file_events)

    with gzip.open(tmp_path / "settle" / "ibis" / "settlement_expected.csv.gz", "rt", encoding="utf-8") as f:
        exp_reader = csv.DictReader(f)
        assert exp_reader.fieldnames == [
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
    by_tid = {p.external_ref: p for p in planned}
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
        if p.currency == "VND":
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
    with gzip.open(tmp_path / "settle" / "ibis" / "settlement_expected.csv.gz", "rt", encoding="utf-8") as f:
        assert list(csv.DictReader(f)) == []


# ---- Lát A §3.4: every event type, D3, unit_x100 -------------------------------------------

from tohaku_sim.settle.faults import UNIT_X100_DATE, apply_d3, d3_share  # noqa: E402
from tohaku_sim.writers.ibis_stl import EVENT_CODES  # noqa: E402


def test_each_event_type_has_its_code_direction_and_reference() -> None:
    planned = _make_planned(500)
    specs, _, _ = build_files(planned, np.random.default_rng(1))
    lines = [ln for s in specs for ln in s.lines if ln.raw_override is None and ln.event != "payout"]
    by_event = {ln.event: ln for ln in lines}
    assert {"settled", "refund", "chargeback", "chargeback_fee"} <= set(by_event)
    assert by_event["settled"].direction == "CR" and by_event["settled"].paypal_reference_id == ""
    for event in ("refund", "chargeback", "chargeback_fee"):
        assert by_event[event].direction == "DR"
        assert by_event[event].paypal_reference_id.startswith("IBIS")
    assert by_event["chargeback_fee"].gross_minor == 0 and by_event["chargeback_fee"].fee_minor > 0
    rendered = render_stl(specs[0].settlement_date, specs[0].part, lines[:50]).decode()
    assert '"I0002"' in rendered or '"I0003"' in rendered or '"I0004"' in rendered
    assert set(EVENT_CODES.values()) == {"I0001", "I0002", "I0003", "I0004", "I0005", "I0400"}


def test_d3_share_ramps_to_a_quarter_in_september() -> None:
    assert d3_share(date(2026, 2, 28)) == 0.0
    assert 0.03 < d3_share(date(2026, 3, 1)) < 0.04
    assert d3_share(date(2026, 9, 15)) == pytest.approx(0.25)
    assert d3_share(date(2026, 10, 1)) == pytest.approx(0.25)


def test_apply_d3_delays_the_planned_share_to_t5_t7_and_protects_lines() -> None:
    planned = _make_planned(4000, start_day=date(2026, 9, 1))
    delayed, late = apply_d3(planned, np.random.default_rng(3))
    eligible = [i for i, p in enumerate(planned) if p.event_type in ("settled", "refund")]
    assert 0.22 <= len(late) / len(eligible) <= 0.28
    for i in late:
        from tohaku_sim.world.calendar import add_business_days

        options = {add_business_days(planned[i].event.event_date_vn, d) for d in (5, 6, 7)}
        assert delayed[i].due_date in options
    _, breaks, _ = build_files(delayed, np.random.default_rng(3), protected=late)
    late_refs = {(planned[i].event_type, planned[i].external_ref) for i in late}
    assert not late_refs & {(b.event_type, b.external_ref) for b in breaks}


def test_unit_x100_file_is_corrected_the_next_day() -> None:
    planned = _make_planned(1200, start_day=date(2026, 8, 1))
    specs, breaks, file_events = build_files(planned, np.random.default_rng(5))
    x100 = [s for s in specs if s.kind == "unit_x100"]
    fixes = [s for s in specs if s.kind == "correction" and s.settlement_date == UNIT_X100_DATE]
    assert x100 and len(x100) == len(fixes)
    for bad, good in zip(sorted(x100, key=lambda s: s.part), sorted(fixes, key=lambda s: s.part), strict=True):
        assert good.delivered_at - bad.delivered_at == timedelta(days=1)
        for b_line, g_line in zip(bad.lines, good.lines, strict=True):
            factor = 100 if g_line.currency == "VND" else 1
            assert (b_line.gross_minor, b_line.fee_minor) == (g_line.gross_minor * factor, g_line.fee_minor * factor)
    assert not [b for b in breaks if b.settlement_date == UNIT_X100_DATE]
    assert {fe.kind for fe in file_events if fe.file_name.startswith("STL-20260807")} == {"unit_x100", "correction"}


def test_fee_expected_matches_independent_decimal_sums(tmp_path) -> None:
    """fee_expected.csv totals equal a Decimal recomputation from the tariff (docs/06), file side follows breaks."""
    from decimal import ROUND_HALF_UP, Decimal

    from tohaku_sim.world.connector_cost import cost_for

    planned = _make_planned(2000)
    specs, breaks, file_events = build_files(planned, np.random.default_rng(42))
    write_settle_answers(tmp_path, breaks, file_events, specs, planned)

    expected: dict[tuple, list[int]] = {}
    settled_breaks = [b for b in breaks if b.event_type == "settled"]
    missing = {b.external_ref for b in settled_breaks if b.break_type == "missing_in_file"}
    file_fee = {b.external_ref: b.file_fee_minor for b in settled_breaks if b.file_fee_minor is not None}
    for p in planned:
        if p.event_type != "settled":
            continue
        e = p.event
        day = e.event_date_vn
        row = cost_for("ibis", e.card_network, e.currency, day)
        fee = int(
            (Decimal(e.amount_minor) * row.expected_fee_pct / 100).quantize(Decimal(1), rounding=ROUND_HALF_UP)
        ) + row.expected_fixed_fee_minor
        acc = expected.setdefault((day.isoformat(), e.merchant_id, e.card_network, e.currency), [0, 0, 0])
        acc[0] += e.amount_minor
        acc[1] += fee
        if e.external_ref not in missing:
            acc[2] += file_fee.get(e.external_ref, fee)

    with open(tmp_path / "settle" / "ibis" / "fee_expected.csv", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        assert reader.fieldnames == [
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
        rows = list(reader)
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
    assert all(r["file_cost_currency"] == r["currency"] for r in rows)
    assert all(r["expected_revenue_minor"] == "" and r["expected_margin_minor"] == "" for r in rows)


def test_fee_expected_revenue_margin_rounding_fx_and_is_test(tmp_path) -> None:
    """Revenue accumulates exact Decimal per daily group before one half-up round; excludes is_test."""
    from decimal import Decimal

    from tohaku_sim.world.merchant_ref import MerchantPricingRow, MerchantProfileRow
    from tohaku_sim.writers.answers import write_fee_expected

    day1 = date(2026, 3, 10)
    day2 = date(2026, 3, 11)
    at1 = datetime(2026, 3, 10, 4, 0, tzinfo=UTC)
    at2 = datetime(2026, 3, 11, 4, 0, tzinfo=UTC)

    # Two VND Visa domestic attempts in the same daily group whose unrounded revenues each end in .30:
    # 1010 * 2.25% + 0 = 22.725 -> wait: use 1012 * 2.50% = 25.30 and 1012 * 2.50% = 25.30.
    # Per-attempt rounding would yield 25 + 25 = 50, whereas single group half-up rounding yields
    # round_half_up(50.60) = 51!
    events = [
        LedgerEvent("settled", "ibis", "ext_1", "p_1", "m_live", "Visa", 1012, "VND", at1, "debit", "VN"),
        LedgerEvent("settled", "ibis", "ext_2", "p_2", "m_live", "Visa", 1012, "VND", at1, "credit", "VN"),
        # USD event with fx_surcharge_pct = 1.00: 1000 * (3.05 + 1.00) / 100 + 30 = 40.5 + 30 = 70.5 -> 71
        LedgerEvent("settled", "ibis", "ext_usd", "p_usd", "m_live", "Visa", 1000, "USD", at1, "credit", "US"),
        # Missing issuer_country -> group expected_revenue_minor & expected_margin_minor must be ""
        LedgerEvent("settled", "ibis", "ext_noreg", "p_noreg", "m_live", "Mastercard", 100_000, "VND", at1, "credit", ""),
        # Test merchant: excluded when is_test=True on day1 (SCD2), included on day2 if flipped False
        LedgerEvent("settled", "ibis", "ext_test1", "p_t1", "m_test", "Visa", 50_000, "VND", at1, "credit", "VN"),
        LedgerEvent("settled", "ibis", "ext_test2", "p_t2", "m_test", "Visa", 50_000, "VND", at2, "credit", "VN"),
    ]
    planned = plan_settlement(events)

    profiles = [
        MerchantProfileRow("m_live", "Live", "5399", "large", date(2025, 10, 1), False, date(2025, 9, 30), None),
        MerchantProfileRow("m_test", "Test", "5399", "small", date(2025, 10, 1), True, date(2025, 9, 30), day2),
        MerchantProfileRow("m_test", "Test", "5399", "small", date(2025, 10, 1), False, day2, None),
    ]
    pricing = [
        # Wildcard and funding-specific rows: credit=2.50%, wildcard=2.50% (both give 25.30 for 1012)
        MerchantPricingRow("m_live", "Visa", "DOMESTIC", None, "BLENDED", Decimal("2.00"), 0, "VND", Decimal("1.00"), 0, False, date(2025, 9, 30), None),
        MerchantPricingRow("m_live", "Visa", "DOMESTIC", "debit", "BLENDED", Decimal("2.50"), 0, "VND", Decimal("1.00"), 0, False, date(2025, 9, 30), None),
        MerchantPricingRow("m_live", "Visa", "DOMESTIC", "credit", "BLENDED", Decimal("2.50"), 0, "VND", Decimal("1.00"), 0, False, date(2025, 9, 30), None),
        MerchantPricingRow("m_live", "Visa", "INTERNATIONAL", None, "BLENDED", Decimal("3.05"), 30, "USD", Decimal("1.00"), 0, False, date(2025, 9, 30), None),
        MerchantPricingRow("m_live", "Mastercard", "DOMESTIC", None, "BLENDED", Decimal("2.25"), 1500, "VND", Decimal("1.00"), 0, False, date(2025, 9, 30), None),
        MerchantPricingRow("m_test", "Visa", "DOMESTIC", None, "BLENDED", Decimal("2.90"), 1500, "VND", Decimal("1.00"), 0, False, date(2025, 9, 30), None),
    ]

    write_fee_expected(tmp_path, planned, [], connector="ibis", pricing_rows=pricing, profile_rows=profiles)
    with open(tmp_path / "fee_expected.csv", encoding="utf-8") as f:
        by_key = {
            (r["date_vn"], r["merchant_id"], r["card_network"], r["currency"]): r
            for r in csv.DictReader(f)
        }

    # m_test on day1 excluded; m_test on day2 included
    assert (day1.isoformat(), "m_test", "Visa", "VND") not in by_key
    assert (day2.isoformat(), "m_test", "Visa", "VND") in by_key

    vnd = by_key[(day1.isoformat(), "m_live", "Visa", "VND")]
    assert vnd["gmv_minor"] == "2024"
    # Specific card_funding row (2.50%) beat wildcard (2.00%) and single half-up round of 50.60 -> 51
    assert vnd["expected_revenue_minor"] == "51"
    assert int(vnd["expected_margin_minor"]) == 51 - int(vnd["expected_cost_minor"])

    usd = by_key[(day1.isoformat(), "m_live", "Visa", "USD")]
    assert usd["file_cost_currency"] == "USD"
    # 1000 * 4.05% + 30 = 70.5 -> 71; Ibis USD cost = round_half_up(1000 * 2.10%) + 25 = 21 + 25 = 46
    assert usd["expected_revenue_minor"] == "71"
    assert usd["expected_cost_minor"] == "46"
    assert usd["expected_margin_minor"] == "25"

    noreg = by_key[(day1.isoformat(), "m_live", "Mastercard", "VND")]
    assert noreg["expected_revenue_minor"] == ""
    assert noreg["expected_margin_minor"] == ""


def test_heron_fee_expected_written_with_revenue_and_margin(tmp_path) -> None:
    from decimal import Decimal

    from tohaku_sim.settle.heron import build_heron_files, plan_heron, write_heron_answers
    from tohaku_sim.world.merchant_ref import MerchantPricingRow, MerchantProfileRow

    at = datetime(2026, 3, 10, 4, 0, tzinfo=UTC)
    events = [
        LedgerEvent("settled", "heron", "h_1", "hc_1", "m_1", "Visa", 1_000_000, "VND", at, "credit", "VN"),
        LedgerEvent("settled", "heron", "h_2", "hc_2", "m_test", "Visa", 500_000, "VND", at, "credit", "VN"),
    ]
    planned = plan_heron(events, {"m_1": date(2025, 9, 1), "m_test": date(2025, 9, 1)})
    specs, breaks, file_events = build_heron_files(planned, np.random.default_rng(1))
    profiles = [
        MerchantProfileRow("m_1", "M1", "5399", "large", date(2025, 9, 1), False, date(2025, 9, 30), None),
        MerchantProfileRow("m_test", "MT", "5399", "small", date(2025, 9, 1), True, date(2025, 9, 30), None),
    ]
    pricing = [
        MerchantPricingRow("m_1", "Visa", "DOMESTIC", None, "BLENDED", Decimal("2.00"), 1500, "VND", Decimal("1.00"), 0, False, date(2025, 9, 30), None),
    ]
    out = write_heron_answers(
        tmp_path, planned, specs, breaks, file_events, pricing_rows=pricing, profile_rows=profiles
    )
    with open(out / "fee_expected.csv", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 1
    row = rows[0]
    assert row["connector"] == "heron"
    assert row["merchant_id"] == "m_1"
    assert row["file_cost_currency"] == "VND"
    # Heron on 2026-03-10: 1.70 + 0.70 = 2.40% -> 24,000 + 1,000 = 25,000; rev = 21,500; margin = -3,500
    assert row["expected_cost_minor"] == "25000"
    assert row["expected_revenue_minor"] == "21500"
    assert row["expected_margin_minor"] == "-3500"
