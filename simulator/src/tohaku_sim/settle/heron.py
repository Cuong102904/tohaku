"""Plan Heron itemized settlement lines and plant faults (spec 2026-12-10 Lát B §5.2).

Differences from Ibis: the day is the UTC day (capture 00:00-06:59 VN settles on the previous UTC
day + n), new merchants wait 7 business days, one payout per settlement day and currency, no
footer and no payout row, so no truncation fault, no D3, no unit fault and no fx break.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import numpy as np

from tohaku_sim.clock import vn_datetime
from tohaku_sim.config import SimConfig
from tohaku_sim.rng import ALPHANUMERIC, random_string
from tohaku_sim.settle.faults import (
    Break,
    FileEvent,
    _allocate_break_counts,
    _assign_day_roles,
    _compute_amount_diff,
    _compute_fee_diff,
    _pick_indices,
)
from tohaku_sim.settle.plan import LedgerEvent, Planned, event_cost, plan_settlement
from tohaku_sim.world.calendar import add_business_days
from tohaku_sim.world.connector_cost import cost_for, fee_minor
from tohaku_sim.world.connectors import connector_transaction_id
from tohaku_sim.world.merchant_ref import (
    MerchantPricingRow,
    MerchantProfileRow,
    build_merchant_profiles,
)
from tohaku_sim.writers.answers import write_settle_answers
from tohaku_sim.writers.disp_answers import append_chargeback_fees, chargeback_fees
from tohaku_sim.writers.heron_itemized import (
    REPORTING_CATEGORIES,
    HeronLine,
    heron_file_name,
    payout_id,
    signed_gross,
)

NEW_MERCHANT_DAYS = 90
_DISPUTE_EVENTS = frozenset({"chargeback", "chargeback_fee", "chargeback_reversal"})
_N_MALFORMED = 17
_N_CORRECTION_LINES = 10
_N_LATE = 2
_N_RESEND = 2
_N_SPLIT_DAYS = 1

# Heron has no fx_rate column and no footer: only these six break types are planted.
HERON_BREAK_TYPES = (
    "missing_in_file",
    "missing_internal",
    "amount_diff",
    "fee_diff",
    "duplicate_in_file",
    "duplicate_across_files",
)
VALID_HERON_FILE_KINDS = frozenset({"normal", "late", "resend", "correction"})


@dataclass
class HeronFileSpec:
    """One Heron file to deliver (``parts`` > 1 puts ``_part<N>`` in the name)."""

    settlement_date: date
    part: int
    parts: int
    lines: list[HeronLine]
    delivered_at: datetime
    kind: str = "normal"

    def __post_init__(self) -> None:
        if self.delivered_at.tzinfo is None:
            raise ValueError("delivered_at must be timezone-aware")
        if self.kind not in VALID_HERON_FILE_KINDS:
            raise ValueError(f"unknown Heron file kind {self.kind!r}")

    @property
    def file_name(self) -> str:
        return heron_file_name(self.settlement_date, self.part, self.parts)


def onboarded_by_merchant(cfg: SimConfig) -> dict[str, date]:
    """``merchant_id -> onboarded_on`` from the merchant reference generator."""
    return {r.merchant_id: r.onboarded_on for r in build_merchant_profiles(cfg)}


def heron_due_date(event: LedgerEvent, onboarded_on: date | None) -> date:
    """Settlement date: UTC day of the event + n business days (VN calendar)."""
    utc_day = event.event_at_utc.astimezone(UTC).date()
    cost = event_cost(event)
    if event.event_type in _DISPUTE_EVENTS:
        delay = 1  # docs/05 §7.1 dispute money moves T+1
    elif onboarded_on is not None and event.event_date_vn < onboarded_on + timedelta(days=NEW_MERCHANT_DAYS):
        delay = cost.new_merchant_delay_days
    else:
        delay = cost.settlement_delay_days
    return add_business_days(utc_day, delay)


def plan_heron(events: Iterable[LedgerEvent], onboarded: Mapping[str, date]) -> list[Planned]:
    """Planned lines with the Heron UTC cut-off and new-merchant due dates."""
    return [
        replace(p, due_date=heron_due_date(p.event, onboarded.get(p.event.merchant_id)))
        for p in plan_settlement(events)
    ]


def _new_btx(rng: np.random.Generator, used: set[str]) -> str:
    while True:
        btx = "txn_" + random_string(rng, 24, ALPHANUMERIC)
        if btx not in used:
            used.add(btx)
            return btx


def _line(p: Planned, btx: str, *, gross: int | None = None, fee: int | None = None) -> HeronLine:
    cat = REPORTING_CATEGORIES[p.event_type]
    return HeronLine(
        balance_transaction_id=btx,
        payout_id=payout_id(p.due_date, p.currency),
        source_id=p.external_ref,
        charge_id=p.parent_ref,
        category=cat,
        gross_minor=signed_gross(cat, p.gross_minor if gross is None else gross),
        fee_minor=p.fee_minor if fee is None else fee,
        currency=p.currency,
        created=p.event_at_utc,
        available_on=p.due_date,
        card_brand=p.event.card_network,
    )


def _malformed(idx: int, rng: np.random.Generator, when: datetime, due: date) -> HeronLine:
    """A raw row with a wrong column count or a wrong number of decimals for its currency."""
    ts = when.strftime("%Y-%m-%d %H:%M:%S")
    if int(rng.integers(0, 2)) == 0:
        raw = f"po_{due:%Y%m%d}_VND,{due} 00:00:00,txn_MALFORMED{idx:04d},ch_x"  # too few columns
    else:
        # VND must have 0 decimals; the row is otherwise well formed.
        raw = ",".join(
            [f"po_{due:%Y%m%d}_VND", f"{due} 00:00:00", f"txn_MALFORMED{idx:04d}", f"ch_MALFORMED{idx:04d}",
             f"cap_MALFORMED{idx:04d}", "", "charge", "charge", "1000.50", "25.00", "975.50", "VND", ts,
             due.isoformat(), "Visa", "", ""]
        )
    return HeronLine(
        balance_transaction_id=f"txn_MALFORMED{idx:04d}", payout_id="", source_id="", charge_id="",
        category="charge", gross_minor=0, fee_minor=0, currency="VND", created=when, available_on=due,
        raw_override=raw,
    )


def build_heron_files(
    planned: Sequence[Planned], rng: np.random.Generator
) -> tuple[list[HeronFileSpec], list[Break], list[FileEvent]]:
    """Heron file specs, planted breaks and file events (docs/05 §10.1, §10.2; no truncation)."""
    if not planned:
        return [], [], []
    by_date: dict[date, list[int]] = {}
    for idx, p in enumerate(planned):
        by_date.setdefault(p.due_date, []).append(idx)
    all_dates = sorted(by_date)
    corr_date, _trunc, late_dates, multi = _assign_day_roles(by_date, rng)
    split_dates = set(sorted(multi)[:_N_SPLIT_DAYS])
    counts = _allocate_break_counts(round(0.005 * len(planned)))

    reserved: set[int] = set()
    if corr_date is not None:
        reserved.update(_pick_indices(by_date[corr_date], min(_N_CORRECTION_LINES, len(by_date[corr_date])), rng))
    for ld in late_dates:
        reserved.add(by_date[ld][0])

    assigned: dict[int, str] = {}
    dup_across: dict[date, list[int]] = {}
    eligible = [
        i for d in all_dates[:-1] if d != corr_date and d not in late_dates for i in by_date[d] if i not in reserved
    ]
    for i in _pick_indices(eligible, counts["duplicate_across_files"], rng):
        assigned[i] = "duplicate_across_files"
        later = [d for d in all_dates if d > planned[i].due_date and d != corr_date]
        if later:
            dup_across.setdefault(later[int(rng.integers(0, len(later)))], []).append(i)
    for bt in ("missing_in_file", "amount_diff", "fee_diff", "duplicate_in_file"):
        pool = [i for i in range(len(planned)) if i not in assigned and i not in reserved]
        if bt == "amount_diff":
            pool = [i for i in pool if planned[i].event_type != "chargeback_fee"]  # gross is 0
        if bt == "fee_diff":
            pool = [i for i in pool if planned[i].event_type in ("settled", "chargeback_fee")]
        for i in _pick_indices(pool, counts[bt], rng):
            assigned[i] = bt

    used_btx: set[str] = set()
    oltp_ids = {p.external_ref for p in planned} | {p.parent_ref for p in planned}
    syn_dates = [d for d in all_dates if d != corr_date and d not in late_dates] or all_dates
    syn_by_date: dict[date, list[tuple[HeronLine, int]]] = {}
    for _ in range(counts["missing_internal"]):
        d = syn_dates[int(rng.integers(0, len(syn_dates)))]
        while (charge := connector_transaction_id(rng, "heron")) in oltp_ids:
            pass
        while (source := connector_transaction_id(rng, "heron")) in oltp_ids or source == charge:
            pass
        oltp_ids.update((charge, source))
        gross = int(rng.integers(50, 2000)) * 1000
        fee = fee_minor(gross, cost_for("heron", "Visa", "VND", d))
        ts = vn_datetime(d, 10).astimezone(UTC) - timedelta(days=3)
        syn_by_date.setdefault(d, []).append(
            (HeronLine(_new_btx(rng, used_btx), payout_id(d, "VND"), source, charge, "charge", gross, fee,
                       "VND", ts, d, "Visa"), fee)
        )

    malformed_dates = [d for d in all_dates if d != corr_date and d not in late_dates] or all_dates
    # Keep two untouched normal days for clean resends.
    pool_dates = malformed_dates[_N_RESEND:] or malformed_dates
    malformed: dict[date, list[HeronLine]] = {}
    for m in range(_N_MALFORMED):
        d = pool_dates[int(rng.integers(0, len(pool_dates)))]
        malformed.setdefault(d, []).append(_malformed(m, rng, vn_datetime(d, 6).astimezone(UTC), d))

    breaks: list[Break] = []
    events: list[FileEvent] = []
    specs: list[HeronFileSpec] = []
    resend_pool: list[HeronFileSpec] = []

    for sdate in all_dates:
        items: list[tuple[HeronLine, tuple | None]] = []  # (line, break info)
        for idx in by_date[sdate]:
            p = planned[idx]
            bt = assigned.get(idx)
            if bt == "missing_in_file":
                breaks.append(Break(bt, p.parent_ref, None, None, p.gross_minor, None, p.fee_minor, None,
                                    p.event_type, p.external_ref))
                continue
            btx = _new_btx(rng, used_btx)
            if bt == "amount_diff":
                g = _compute_amount_diff(p, rng)
                items.append((_line(p, btx, gross=g), (bt, p, g, p.fee_minor)))
            elif bt == "fee_diff":
                f = _compute_fee_diff(p, rng)
                items.append((_line(p, btx, fee=f), (bt, p, p.gross_minor, f)))
            elif bt == "duplicate_in_file":
                line = _line(p, btx)
                items.append((line, None))
                items.append((replace(line, balance_transaction_id=_new_btx(rng, used_btx)),
                              (bt, p, p.gross_minor, p.fee_minor)))
            else:
                items.append((_line(p, btx), None))
        for oi in dup_across.get(sdate, ()):
            p = planned[oi]
            line = replace(_line(p, _new_btx(rng, used_btx)), payout_id=payout_id(sdate, p.currency), available_on=sdate)
            items.append((line, ("duplicate_across_files", p, p.gross_minor, p.fee_minor)))
        for line, fee in syn_by_date.get(sdate, ()):
            items.append((line, ("missing_internal", None, line.gross_minor, fee)))
        bad = malformed.get(sdate, [])
        if not items and not bad:
            continue

        # Split without separating a duplicate_in_file pair.
        chunks = [items]
        if sdate in split_dates and len(items) >= 2:
            mid = len(items) // 2
            if items[mid][1] is not None and items[mid][1][0] == "duplicate_in_file" and mid + 1 < len(items):
                mid += 1
            chunks = [items[:mid], items[mid:]]
        parts = len(chunks)
        base = vn_datetime(sdate, 6).astimezone(UTC)
        day_specs: list[HeronFileSpec] = []
        for n, chunk in enumerate(chunks, start=1):
            lines = [ln for ln, _ in chunk] + (bad if n == 1 else [])
            spec = HeronFileSpec(sdate, n, parts, lines, base + timedelta(minutes=5 * (n - 1)))
            for ln, info in chunk:
                if info is not None:
                    bt, p, fg, ff = info
                    breaks.append(Break(bt, (p.parent_ref if p else ln.charge_id), spec.file_name, sdate,
                                        p.gross_minor if p else None, fg, p.fee_minor if p else None, ff,
                                        p.event_type if p else "settled", p.external_ref if p else ln.source_id))
            day_specs.append(spec)
        if bad:
            events.append(FileEvent(day_specs[0].file_name, "malformed", "row_quarantined", len(bad)))

        if sdate in late_dates:
            delay = timedelta(days=int(rng.choice([1, 2])))
            for s in day_specs:
                s.delivered_at += delay
                s.kind = "late"
                events.append(FileEvent(s.file_name, "late", "loaded_late", 0))
            specs.extend(day_specs)
            continue
        specs.extend(day_specs)
        if sdate == corr_date:
            broken = {(b.event_type, b.external_ref) for b in breaks}
            cands = [
                (si, li)
                for si, s in enumerate(day_specs)
                for li, ln in enumerate(s.lines)
                if ln.raw_override is None and (REVERSE[ln.category], ln.source_id) not in broken
            ]
            chosen = {cands[i] for i in _pick_indices(list(range(len(cands))), min(_N_CORRECTION_LINES, len(cands)), rng)}
            for si, s in enumerate(day_specs):
                fixed = [
                    replace(ln, created=ln.created + timedelta(minutes=int(rng.integers(1, 30))))
                    if (si, li) in chosen else ln
                    for li, ln in enumerate(s.lines)
                ]
                specs.append(HeronFileSpec(sdate, s.part, s.parts, fixed, s.delivered_at + timedelta(hours=6),
                                           "correction"))
                events.append(FileEvent(s.file_name, "correction", "replaces_batch", 0))
        elif not bad:
            resend_pool.extend(day_specs)

    for i in _pick_indices(list(range(len(resend_pool))), _N_RESEND, rng):
        o = resend_pool[i]
        specs.append(HeronFileSpec(o.settlement_date, o.part, o.parts, list(o.lines),
                                   o.delivered_at + timedelta(days=1), "resend"))
        events.append(FileEvent(o.file_name, "resend", "skipped", 0))
    specs.sort(key=lambda s: (s.delivered_at, s.settlement_date, s.part, s.kind))
    return specs, breaks, events


REVERSE = {v: k for k, v in REPORTING_CATEGORIES.items()}


def _heron_line_key(line: HeronLine) -> tuple[str, str] | None:
    return None if line.raw_override is not None else (REVERSE[line.category], line.source_id)


def write_heron_answers(
    answers_dir: Path,
    planned: Sequence[Planned],
    specs: Sequence[HeronFileSpec],
    breaks: Sequence[Break],
    file_events: Sequence[FileEvent],
    *,
    pricing_rows: Sequence[MerchantPricingRow] | None = None,
    profile_rows: Sequence[MerchantProfileRow] | None = None,
) -> Path:
    """``answers/settle/heron/`` (schema v2); ``categories`` map back to money event types via ``REVERSE``."""
    names = {(s.settlement_date, s.part): s.file_name for s in specs}
    append_chargeback_fees(answers_dir, "heron", chargeback_fees("heron", specs))
    return write_settle_answers(
        answers_dir, breaks, file_events, specs, planned,
        connector="heron", d3_late=(), file_name_fn=lambda d, p: names[(d, p)], line_key_fn=_heron_line_key,
        pricing_rows=pricing_rows,
        profile_rows=profile_rows,
    )
