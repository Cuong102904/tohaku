"""Plant Ibis settlement reconciliation breaks and file-level events deterministically.

Lines come from the money event ledger (settle/plan.py): every money event type, one payout per
currency, the D3 late-settlement story and the unit_x100 file (spec 2026-12-10 Lát A §3.4).
"""
from __future__ import annotations

import csv
import io
import math
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta

import numpy as np

from tohaku_sim.clock import vn_datetime
from tohaku_sim.settle.plan import Planned
from tohaku_sim.world.calendar import add_business_days
from tohaku_sim.world.connector_cost import cost_for, fee_minor
from tohaku_sim.world.connectors import connector_transaction_id
from tohaku_sim.writers.ibis_stl import EVENT_CODES, EVENT_DIRECTIONS, StlLine, stl_file_name

# docs/05 §10.2: on this settlement date every VND line is multiplied by 100; footers still add up.
UNIT_X100_DATE = date(2026, 8, 7)
# docs/05 §9 D3: from 2026-03-01 the late share rises each month to 25% in September.
D3_START = date(2026, 3, 1)
D3_MAX_SHARE = 0.25
D3_RAMP_MONTHS = 7  # March .. September
D3_LATE_BUSINESS_DAYS = (5, 7)
_D3_EVENTS = frozenset({"settled", "refund"})

BREAK_SHARES: dict[str, float] = {
    "missing_in_file": 25 / 90,
    "missing_internal": 10 / 90,
    "amount_diff": 15 / 90,
    "fee_diff": 15 / 90,
    "duplicate_in_file": 15 / 90,
    "duplicate_across_files": 10 / 90,
}

VALID_FILE_KINDS: frozenset[str] = frozenset(
    {"normal", "late", "resend", "correction", "truncated", "full_after_truncated", "unit_x100"}
)

_DEFAULT_MALFORMED_COUNT = 17
_DEFAULT_CORRECTION_LINES = 10
_DEFAULT_LATE_FILES = 2
_DEFAULT_RESEND_FILES = 2
_DEFAULT_MULTI_PART_DAYS = 4


@dataclass
class FileSpec:
    """Specification for one Ibis STL file to render and deliver."""

    settlement_date: date
    part: int
    lines: list[StlLine]
    delivered_at: datetime
    truncate_after: int | None = None
    kind: str = "normal"

    def __post_init__(self) -> None:
        if self.delivered_at.tzinfo is None:
            raise ValueError("delivered_at must be timezone-aware")
        if self.kind not in VALID_FILE_KINDS:
            raise ValueError(f"unknown FileSpec kind {self.kind!r}")
        if self.part < 1:
            raise ValueError(f"part must be >= 1, got {self.part}")


@dataclass(frozen=True)
class Break:
    """One planted reconciliation break (ground truth).

    ``connector_transaction_id`` keeps the S6 meaning for old readers: the parent transaction.
    """

    break_type: str
    connector_transaction_id: str
    file_name: str | None
    settlement_date: date | None
    expected_gross_minor: int | None
    file_gross_minor: int | None
    expected_fee_minor: int | None
    file_fee_minor: int | None
    event_type: str = "settled"
    external_ref: str = ""


@dataclass(frozen=True)
class FileEvent:
    """One planted file-level event or quarantined-row batch (ground truth)."""

    file_name: str
    kind: str
    expected_outcome: str
    quarantined_rows: int


def _allocate_break_counts(total_breaks: int) -> dict[str, int]:
    """Allocate `total_breaks` across `BREAK_SHARES` using largest-remainder apportionment."""
    if total_breaks <= 0:
        return {k: 0 for k in BREAK_SHARES}

    exact = {k: total_breaks * share for k, share in BREAK_SHARES.items()}
    counts = {k: math.floor(v) for k, v in exact.items()}
    remainder = total_breaks - sum(counts.values())
    order = sorted(
        enumerate(BREAK_SHARES.keys()),
        key=lambda item: (-(exact[item[1]] - counts[item[1]]), item[0]),
    )
    for _, key in order[:remainder]:
        counts[key] += 1
    return counts


def _utc_aware(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _payment_line_from_planned(
    p: Planned,
    *,
    gross_minor: int | None = None,
    fee_minor_val: int | None = None,
    completed_at: datetime | None = None,
) -> StlLine:
    initiated = _utc_aware(p.event_at_utc)
    return StlLine(
        transaction_id=p.external_ref,
        event=p.event_type,
        initiated_at=initiated,
        completed_at=completed_at or initiated,
        direction=EVENT_DIRECTIONS[p.event_type],
        gross_minor=p.gross_minor if gross_minor is None else gross_minor,
        currency=p.currency,
        fee_minor=p.fee_minor if fee_minor_val is None else fee_minor_val,
        paypal_reference_id="" if p.event_type == "settled" else p.parent_ref,
    )


def _ref(p: Planned) -> tuple[str, str]:
    return (p.event_type, p.external_ref)


def d3_share(event_date: date) -> float:
    """Late share of Ibis lines for the month of ``event_date`` (docs/05 §9 D3)."""
    if event_date < D3_START:
        return 0.0
    k = (event_date.year * 12 + event_date.month) - (D3_START.year * 12 + D3_START.month)
    return D3_MAX_SHARE * min(k + 1, D3_RAMP_MONTHS) / D3_RAMP_MONTHS


def apply_d3(planned: Sequence[Planned], rng: np.random.Generator) -> tuple[list[Planned], set[int]]:
    """Delay a growing share of settled/refund lines to T+5..T+7; returns the indices delayed."""
    out: list[Planned] = []
    late: set[int] = set()
    for idx, p in enumerate(planned):
        share = d3_share(p.event.event_date_vn) if p.event_type in _D3_EVENTS else 0.0
        if share > 0 and float(rng.random()) < share:
            days = int(rng.integers(D3_LATE_BUSINESS_DAYS[0], D3_LATE_BUSINESS_DAYS[1] + 1))
            out.append(replace(p, due_date=add_business_days(p.event.event_date_vn, days), contract_due_date=p.due_date))
            late.add(idx)
        else:
            out.append(p)
    return out, late


def _format_malformed_raw(idx: int, rng: np.random.Generator, when: datetime) -> str:
    """Build a raw malformed `SB` CSV line (either wrong column count or bad amount)."""
    tid = f"MALFORMED_{idx:04d}"
    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_NONNUMERIC, lineterminator="")
    if idx % 2 == 0:
        writer.writerow(["SB", tid, "MALFORMED", "MISSING_FIELDS"])
    else:
        ts = when.astimezone(UTC).isoformat().replace("+00:00", "Z")
        bad_token = "NOT_A_NUMBER" if rng.integers(0, 2) == 0 else "-500"
        writer.writerow(
            [
                "SB",
                tid,
                "",
                "",
                "",
                EVENT_CODES["settled"],
                ts,
                ts,
                "CR",
                bad_token,
                "VND",
                "DR",
                "1000",
                "VND",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
            ]
        )
    return buf.getvalue()


def _pick_indices(
    pool: list[int],
    k: int,
    rng: np.random.Generator,
) -> list[int]:
    if k <= 0 or not pool:
        return []
    n = min(k, len(pool))
    chosen = rng.choice(len(pool), size=n, replace=False)
    return [pool[int(i)] for i in sorted(chosen)]


def _assign_day_roles(
    by_date: dict[date, list[int]],
    rng: np.random.Generator,
) -> tuple[date | None, date | None, set[date], set[date]]:
    """Select dates for correction, truncated, late, and multi-part days."""
    all_dates = sorted(by_date)
    if not all_dates:
        return None, None, set(), set()

    used: set[date] = set()

    # Correction day: prefer a day with >= 10 captures so ~10 lines can be updated.
    corr_candidates = [d for d in all_dates if len(by_date[d]) >= _DEFAULT_CORRECTION_LINES]
    if not corr_candidates:
        corr_candidates = all_dates
    corr_date = corr_candidates[int(rng.integers(0, len(corr_candidates)))]
    used.add(corr_date)

    trunc_candidates = [d for d in all_dates if d not in used]
    trunc_date: date | None = None
    if trunc_candidates:
        trunc_date = trunc_candidates[int(rng.integers(0, len(trunc_candidates)))]
        used.add(trunc_date)

    late_candidates = [d for d in all_dates if d not in used]
    late_dates: set[date] = set()
    if late_candidates:
        n_late = min(_DEFAULT_LATE_FILES, len(late_candidates))
        chosen_late = rng.choice(len(late_candidates), size=n_late, replace=False)
        late_dates = {late_candidates[int(i)] for i in chosen_late}
        used.update(late_dates)

    multi_candidates = [d for d in all_dates if d not in used and len(by_date[d]) >= 2]
    multi_part_dates: set[date] = set()
    if multi_candidates:
        n_multi = min(_DEFAULT_MULTI_PART_DAYS, len(multi_candidates))
        chosen_multi = rng.choice(len(multi_candidates), size=n_multi, replace=False)
        multi_part_dates = {multi_candidates[int(i)] for i in chosen_multi}

    return corr_date, trunc_date, late_dates, multi_part_dates


def _times_100(line: StlLine) -> StlLine:
    if line.raw_override is not None or line.currency != "VND":
        return line
    return replace(line, gross_minor=line.gross_minor * 100, fee_minor=line.fee_minor * 100)


def _compute_amount_diff(p: Planned, rng: np.random.Generator) -> int:
    if p.currency == "VND":
        delta = int(rng.integers(1_000, 50_001))
    else:
        delta = int(rng.integers(1, 501))
    sign = -1 if int(rng.integers(0, 2)) == 0 else 1
    if sign < 0 and p.gross_minor - delta <= p.fee_minor:
        sign = 1
    return p.gross_minor + sign * delta


def _compute_fee_diff(p: Planned, rng: np.random.Generator) -> int:
    pct = float(rng.uniform(0.05, 0.50))
    delta = max(1, round(p.fee_minor * pct)) if p.fee_minor > 0 else 100
    sign = -1 if int(rng.integers(0, 2)) == 0 else 1
    if sign < 0 and p.fee_minor - delta < 0:
        sign = 1
    if sign > 0 and p.fee_minor + delta >= p.gross_minor and p.fee_minor - delta >= 0:
        sign = -1
    candidate = p.fee_minor + sign * delta
    if candidate == p.fee_minor:
        candidate = p.fee_minor + 1
    return candidate


def build_files(
    planned: Sequence[Planned],
    rng: np.random.Generator,
    *,
    protected: Iterable[int] = (),
) -> tuple[list[FileSpec], list[Break], list[FileEvent]]:
    """Build Ibis settlement file specs, planted breaks, and file events.

    ``protected`` lines (D3) never receive a planted break (docs/05 §10.1).
    """
    if not planned:
        return [], [], []

    by_date: dict[date, list[int]] = {}
    for idx, p in enumerate(planned):
        by_date.setdefault(p.due_date, []).append(idx)
    all_dates = sorted(by_date)
    x100_date = UNIT_X100_DATE if UNIT_X100_DATE in by_date else None

    corr_date, trunc_date, late_dates, multi_part_dates = _assign_day_roles(
        {d: v for d, v in by_date.items() if d != x100_date}, rng
    )

    total_breaks = round(0.005 * len(planned))
    break_counts = _allocate_break_counts(total_breaks)

    # Reserve at least min(10, len) captures on corr_date so correction has clean lines,
    # and at least 1 capture on trunc_date / each late_date so those file events are never empty.
    reserved_clean: set[int] = set(protected)
    if x100_date is not None:
        reserved_clean.update(by_date[x100_date])
    if corr_date is not None:
        corr_indices = by_date[corr_date]
        keep_n = min(_DEFAULT_CORRECTION_LINES, len(corr_indices))
        reserved_clean.update(_pick_indices(corr_indices, keep_n, rng))
    if trunc_date is not None and by_date[trunc_date]:
        reserved_clean.add(by_date[trunc_date][0])
    for ld in sorted(late_dates):
        if by_date[ld]:
            reserved_clean.add(by_date[ld][0])

    assigned: dict[int, str] = {}
    broken_ids: set[tuple[str, str]] = set()

    # 1. duplicate_across_files: original must sit on a non-corrected day with a later day available.
    special = {corr_date, trunc_date, x100_date, *late_dates}
    non_special_dates = [d for d in all_dates if d not in special]
    if len(non_special_dates) >= 2:
        dup_target_dates = non_special_dates
    else:
        dup_target_dates = [d for d in all_dates if d not in (corr_date, x100_date)]

    dup_across_pairs: list[tuple[int, date]] = []
    if len(dup_target_dates) >= 2 and break_counts["duplicate_across_files"] > 0:
        max_orig_date = dup_target_dates[-1]
        eligible_orig = [
            i
            for d in dup_target_dates
            if d < max_orig_date
            for i in by_date[d]
            if i not in reserved_clean
        ]
        if not eligible_orig and len(all_dates) >= 2:
            eligible_orig = [
                i
                for d in all_dates[:-1]
                if d != corr_date
                for i in by_date[d]
                if i not in reserved_clean
            ]
        picked = _pick_indices(eligible_orig, break_counts["duplicate_across_files"], rng)
        for i in picked:
            assigned[i] = "duplicate_across_files"
            broken_ids.add(_ref(planned[i]))
            orig_d = planned[i].due_date
            later_dates = [d for d in dup_target_dates if d > orig_d]
            if not later_dates:
                later_dates = [d for d in all_dates if d > orig_d and d != corr_date]
            if not later_dates:
                later_dates = [d for d in all_dates if d > orig_d]
            target_d = later_dates[int(rng.integers(0, len(later_dates)))]
            dup_across_pairs.append((i, target_d))

    for bt in ("missing_in_file", "amount_diff", "fee_diff", "duplicate_in_file"):
        need = break_counts[bt]
        if need <= 0:
            continue
        pool = [i for i in range(len(planned)) if i not in assigned and i not in reserved_clean]
        if bt == "amount_diff":
            # A chargeback fee line has gross 0: an amount break there is not a realistic case.
            pool = [i for i in pool if planned[i].event_type != "chargeback_fee"]
        if bt == "duplicate_in_file":
            single_part_pool = [i for i in pool if planned[i].due_date not in multi_part_dates]
            if len(single_part_pool) >= need:
                pool = single_part_pool
        picked = _pick_indices(pool, need, rng)
        for i in picked:
            assigned[i] = bt
            broken_ids.add(_ref(planned[i]))

    altered_values: dict[int, tuple[int, int]] = {}
    for i, bt in assigned.items():
        p = planned[i]
        if bt == "amount_diff":
            altered_values[i] = (_compute_amount_diff(p, rng), p.fee_minor)
        elif bt == "fee_diff":
            altered_values[i] = (p.gross_minor, _compute_fee_diff(p, rng))

    dup_across_by_target_date: dict[date, list[int]] = {}
    for orig_idx, target_d in dup_across_pairs:
        dup_across_by_target_date.setdefault(target_d, []).append(orig_idx)

    oltp_ids = {p.external_ref for p in planned} | {p.parent_ref for p in planned}
    synthetic_ids_used: set[str] = set()
    missing_internal_dates = [d for d in all_dates if d not in special] or [
        d for d in all_dates if d != x100_date
    ]
    missing_internal_by_date: dict[date, list[StlLine]] = {}
    for _ in range(break_counts["missing_internal"]):
        d = missing_internal_dates[int(rng.integers(0, len(missing_internal_dates)))]
        tid = connector_transaction_id(rng, "ibis")
        while tid in oltp_ids or tid in synthetic_ids_used:
            tid = connector_transaction_id(rng, "ibis")
        synthetic_ids_used.add(tid)
        broken_ids.add(("settled", tid))

        gross = int(rng.integers(50, 2000) * 1000)
        fee = fee_minor(gross, cost_for("ibis", "Visa", "VND", d))
        ts = vn_datetime(d, 10).astimezone(UTC) - timedelta(days=3)
        missing_internal_by_date.setdefault(d, []).append(
            StlLine(
                transaction_id=tid,
                event="settled",
                initiated_at=ts,
                completed_at=ts,
                direction="CR",
                gross_minor=gross,
                currency="VND",
                fee_minor=fee,
            )
        )

    # Each entry in day_items: (line, break_info_or_none)
    # break_info: (break_type, expected_gross, file_gross, expected_fee, file_fee)
    BreakInfo = tuple[str, int | None, int, int | None, int]
    breaks: list[Break] = []
    file_events: list[FileEvent] = []
    specs: list[FileSpec] = []

    malformed_candidate_dates = [d for d in all_dates if d not in special]
    if not malformed_candidate_dates:
        malformed_candidate_dates = [d for d in all_dates if d not in (trunc_date, x100_date)] or all_dates

    # Reserve up to 2 normal days without malformed lines for clean `resend` candidates if possible.
    resend_reserved_dates: set[date] = set()
    if len(malformed_candidate_dates) > _DEFAULT_RESEND_FILES:
        resend_reserved_dates = set(malformed_candidate_dates[:_DEFAULT_RESEND_FILES])
        malformed_pool_dates = [d for d in malformed_candidate_dates if d not in resend_reserved_dates]
    else:
        malformed_pool_dates = malformed_candidate_dates

    malformed_by_date: dict[date, list[StlLine]] = {}
    for m_idx in range(_DEFAULT_MALFORMED_COUNT):
        target_d = malformed_pool_dates[int(rng.integers(0, len(malformed_pool_dates)))]
        when = vn_datetime(target_d, 6).astimezone(UTC)
        raw = _format_malformed_raw(m_idx, rng, when)
        malformed_by_date.setdefault(target_d, []).append(
            StlLine(
                transaction_id=f"MALFORMED_{m_idx:04d}",
                event="settled",
                initiated_at=when,
                completed_at=when,
                direction="CR",
                gross_minor=0,
                currency="VND",
                fee_minor=0,
                raw_override=raw,
            )
        )

    normal_specs_for_resend: list[FileSpec] = []

    for sdate in all_dates:
        day_base_delivered = vn_datetime(sdate, 6).astimezone(UTC)
        day_items: list[tuple[StlLine, BreakInfo | None]] = []

        for idx in by_date[sdate]:
            p = planned[idx]
            bt = assigned.get(idx)
            if bt == "missing_in_file":
                breaks.append(
                    Break(
                        break_type="missing_in_file",
                        connector_transaction_id=p.parent_ref,
                        file_name=None,
                        settlement_date=None,
                        expected_gross_minor=p.gross_minor,
                        file_gross_minor=None,
                        expected_fee_minor=p.fee_minor,
                        file_fee_minor=None,
                        event_type=p.event_type,
                        external_ref=p.external_ref,
                    )
                )
                continue

            if bt in ("amount_diff", "fee_diff"):
                fgross, ffee = altered_values[idx]
                line = _payment_line_from_planned(p, gross_minor=fgross, fee_minor_val=ffee)
                day_items.append((line, (bt, p.gross_minor, fgross, p.fee_minor, ffee)))
            elif bt == "duplicate_in_file":
                line = _payment_line_from_planned(p)
                day_items.append((line, None))
                day_items.append((replace(line), ("duplicate_in_file", p.gross_minor, p.gross_minor, p.fee_minor, p.fee_minor)))
            else:
                day_items.append((_payment_line_from_planned(p), None))

        for orig_idx in dup_across_by_target_date.get(sdate, ()):
            p = planned[orig_idx]
            line = _payment_line_from_planned(p)
            day_items.append(
                (line, ("duplicate_across_files", p.gross_minor, p.gross_minor, p.fee_minor, p.fee_minor))
            )

        for syn_line in missing_internal_by_date.get(sdate, ()):
            day_items.append(
                (syn_line, ("missing_internal", None, syn_line.gross_minor, None, syn_line.fee_minor))
            )

        if not day_items and sdate not in malformed_by_date:
            continue

        # Split into 1 or 2 parts without splitting a duplicate_in_file pair across parts.
        if sdate in multi_part_dates and len(day_items) >= 2:
            mid = len(day_items) // 2
            if day_items[mid][1] is not None and day_items[mid][1][0] == "duplicate_in_file":
                if mid + 1 < len(day_items):
                    mid += 1
                    part_items_list = [day_items[:mid], day_items[mid:]]
                elif mid > 1:
                    mid -= 1
                    part_items_list = [day_items[:mid], day_items[mid:]]
                else:
                    part_items_list = [day_items]
            else:
                part_items_list = [day_items[:mid], day_items[mid:]]
        else:
            part_items_list = [day_items]

        part_lines_list: list[list[StlLine]] = []
        net_by_currency: dict[str, int] = {}
        for part_no, p_items in enumerate(part_items_list, start=1):
            fname = stl_file_name(sdate, part_no)
            p_lines: list[StlLine] = []
            for line, binfo in p_items:
                p_lines.append(line)
                net_by_currency[line.currency] = net_by_currency.get(line.currency, 0) + line.net_minor
                if binfo is not None:
                    bt, exp_g, file_g, exp_f, file_f = binfo
                    breaks.append(
                        Break(
                            break_type=bt,
                            connector_transaction_id=line.paypal_reference_id or line.transaction_id,
                            file_name=fname,
                            settlement_date=sdate,
                            expected_gross_minor=exp_g,
                            file_gross_minor=file_g,
                            expected_fee_minor=exp_f,
                            file_fee_minor=file_f,
                            event_type=line.event,
                            external_ref=line.transaction_id,
                        )
                    )
            part_lines_list.append(p_lines)

        bad_lines = malformed_by_date.get(sdate, [])
        if bad_lines:
            part_lines_list[0].extend(bad_lines)
            file_events.append(
                FileEvent(
                    file_name=stl_file_name(sdate, 1),
                    kind="malformed",
                    expected_outcome="row_quarantined",
                    quarantined_rows=len(bad_lines),
                )
            )

        # One payout line per currency, ONLY in the last part (decisions/012). Signed payout_amount
        # = -signed gross: DR when the batch net is positive, CR when Ibis debits the PSP bank.
        for currency in sorted(net_by_currency):
            total_net = net_by_currency[currency]
            part_lines_list[-1].append(
                StlLine(
                    transaction_id=f"PAYOUT_{sdate.strftime('%Y%m%d')}_{currency}",
                    event="payout",
                    initiated_at=day_base_delivered,
                    completed_at=day_base_delivered,
                    direction="DR" if total_net >= 0 else "CR",
                    gross_minor=abs(total_net),
                    currency=currency,
                    fee_minor=0,
                )
            )

        if sdate == x100_date:
            for part_no, p_lines in enumerate(part_lines_list, start=1):
                delivered = day_base_delivered + timedelta(minutes=5 * (part_no - 1))
                specs.append(
                    FileSpec(
                        settlement_date=sdate,
                        part=part_no,
                        lines=[_times_100(line) for line in p_lines],
                        delivered_at=delivered,
                        kind="unit_x100",
                    )
                )
                specs.append(
                    FileSpec(
                        settlement_date=sdate,
                        part=part_no,
                        lines=list(p_lines),
                        delivered_at=delivered + timedelta(days=1),
                        kind="correction",
                    )
                )
                fname = stl_file_name(sdate, part_no)
                file_events.append(FileEvent(fname, "unit_x100", "amount_plausibility_warn", 0))
                file_events.append(FileEvent(fname, "correction", "replaces_batch", 0))
            continue

        if sdate == trunc_date:
            part_lines = part_lines_list[0]
            trunc_after = int(rng.integers(1, len(part_lines))) if len(part_lines) > 1 else 0
            trunc_name = stl_file_name(sdate, 1)
            specs.append(
                FileSpec(
                    settlement_date=sdate,
                    part=1,
                    lines=list(part_lines),
                    delivered_at=day_base_delivered,
                    truncate_after=trunc_after,
                    kind="truncated",
                )
            )
            specs.append(
                FileSpec(
                    settlement_date=sdate,
                    part=1,
                    lines=list(part_lines),
                    delivered_at=day_base_delivered + timedelta(days=1),
                    truncate_after=None,
                    kind="full_after_truncated",
                )
            )
            file_events.append(
                FileEvent(
                    file_name=trunc_name,
                    kind="truncated",
                    expected_outcome="rejected",
                    quarantined_rows=0,
                )
            )
            continue

        if sdate in late_dates:
            delay_days = int(rng.choice([1, 2]))
            for part_no, p_lines in enumerate(part_lines_list, start=1):
                delivered = day_base_delivered + timedelta(days=delay_days, minutes=5 * (part_no - 1))
                specs.append(
                    FileSpec(
                        settlement_date=sdate,
                        part=part_no,
                        lines=list(p_lines),
                        delivered_at=delivered,
                        kind="late",
                    )
                )
                file_events.append(
                    FileEvent(
                        file_name=stl_file_name(sdate, part_no),
                        kind="late",
                        expected_outcome="loaded_late",
                        quarantined_rows=0,
                    )
                )
            continue

        orig_day_specs: list[FileSpec] = []
        for part_no, p_lines in enumerate(part_lines_list, start=1):
            delivered = day_base_delivered + timedelta(minutes=5 * (part_no - 1))
            spec = FileSpec(
                settlement_date=sdate,
                part=part_no,
                lines=list(p_lines),
                delivered_at=delivered,
                kind="normal",
            )
            specs.append(spec)
            orig_day_specs.append(spec)
            if sdate != corr_date and not bad_lines:
                normal_specs_for_resend.append(spec)

        if sdate == corr_date:
            clean_positions = [
                (p_idx, l_idx)
                for p_idx, p_lines in enumerate(part_lines_list)
                for l_idx, line in enumerate(p_lines)
                if (
                    line.raw_override is None
                    and line.event != "payout"
                    and (line.event, line.transaction_id) not in broken_ids
                )
            ]
            n_mod = min(_DEFAULT_CORRECTION_LINES, len(clean_positions))
            chosen_pos = set(_pick_indices(list(range(len(clean_positions))), n_mod, rng))
            mod_set = {clean_positions[i] for i in chosen_pos}

            for p_idx, orig_spec in enumerate(orig_day_specs):
                corr_lines: list[StlLine] = []
                for l_idx, line in enumerate(orig_spec.lines):
                    if (p_idx, l_idx) in mod_set:
                        shift = timedelta(minutes=int(rng.integers(1, 30)))
                        corr_lines.append(replace(line, completed_at=line.completed_at + shift))
                    else:
                        corr_lines.append(line)
                specs.append(
                    FileSpec(
                        settlement_date=sdate,
                        part=orig_spec.part,
                        lines=corr_lines,
                        delivered_at=orig_spec.delivered_at + timedelta(hours=6),
                        kind="correction",
                    )
                )
                file_events.append(
                    FileEvent(
                        file_name=stl_file_name(sdate, orig_spec.part),
                        kind="correction",
                        expected_outcome="replaces_batch",
                        quarantined_rows=0,
                    )
                )

    if not normal_specs_for_resend:
        normal_specs_for_resend = [s for s in specs if s.kind == "normal" and s.settlement_date != corr_date]
    if not normal_specs_for_resend:
        normal_specs_for_resend = [s for s in specs if s.kind == "normal"]

    resend_chosen = _pick_indices(
        list(range(len(normal_specs_for_resend))), _DEFAULT_RESEND_FILES, rng
    )
    for idx in resend_chosen:
        orig_spec = normal_specs_for_resend[idx]
        specs.append(
            FileSpec(
                settlement_date=orig_spec.settlement_date,
                part=orig_spec.part,
                lines=list(orig_spec.lines),
                delivered_at=orig_spec.delivered_at + timedelta(days=1),
                kind="resend",
            )
        )
        file_events.append(
            FileEvent(
                file_name=stl_file_name(orig_spec.settlement_date, orig_spec.part),
                kind="resend",
                expected_outcome="skipped",
                quarantined_rows=0,
            )
        )

    specs.sort(key=lambda s: (s.delivered_at, s.settlement_date, s.part, s.kind))
    return specs, breaks, file_events
