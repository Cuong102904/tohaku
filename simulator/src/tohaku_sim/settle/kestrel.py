"""Plan Kestrel settlement lines and plant their faults deterministically (spec 2026-12-10 Lát B §5.1).

Input is the money event ledger (``plan.read_ledger_events(answers_dir, "kestrel")``); nothing reads the
OLTP. Units: ``fee_*`` and net are in the fee/net currency of the file row (VND; for USD rows the
fee is converted with the row's own ``Exchange Rate``, Lát A §5.1/§5.2), gross in the transaction currency.
"""
from __future__ import annotations

import csv
import io
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import numpy as np

from tohaku_sim.clock import vn_datetime
from tohaku_sim.ledger.money_events import SCHEMA_VERSION
from tohaku_sim.settle.faults import Break, FileEvent, FileSpec
from tohaku_sim.settle.plan import LedgerEvent, Planned, event_cost
from tohaku_sim.settle.reserve import Reserve, plan_reserves
from tohaku_sim.world.calendar import add_business_days
from tohaku_sim.world.connector_cost import CostRow, match_cost
from tohaku_sim.world.connectors import connector_transaction_id
from tohaku_sim.world.merchant_ref import MerchantPricingRow, MerchantProfileRow
from tohaku_sim.writers.answers import write_settle_answers
from tohaku_sim.writers.disp_answers import append_chargeback_fees, chargeback_fees
from tohaku_sim.writers.kestrel_sdr import (
    COMPANY_ACCOUNT,
    SDR_COLUMNS,
    KestrelLine,
    kestrel_file_name,
)

FX_SPREAD = Decimal("0.01")  # Exchange Rate = Vietcombank transfer rate - 100 bps (docs/05 §7.2)
DOWNGRADE_AFTER = timedelta(hours=48)
DOWNGRADE_FACTOR = Decimal("1.5")
NEW_MERCHANT_DAYS = 90
_DISPUTE_DELAY_DAYS = 1
_DISPUTE_EVENTS = frozenset({"chargeback", "chargeback_fee", "chargeback_reversal"})
D4_DATES = (date(2026, 6, 18), date(2026, 6, 19))  # docs/05 §9 D4
D4_LINES = 150

# docs/05 §10.1 shares of the planted breaks, seven kinds for Kestrel (fx_diff only on USD rows).
BREAK_SHARES: dict[str, float] = {
    "missing_in_file": 0.25,
    "missing_internal": 0.10,
    "amount_diff": 0.15,
    "fee_diff": 0.15,
    "fx_diff": 0.10,
    "duplicate_in_file": 0.15,
    "duplicate_across_files": 0.10,
}
_MALFORMED_COUNT = 17
_CORRECTION_LINES = 10
_LATE_FILES = 2
_RESEND_FILES = 2
_DIRECTION = {"settled": "CR", "refund": "DR", "chargeback": "DR", "chargeback_fee": "DR", "chargeback_reversal": "CR"}
_NET_SIGN = {"settled": 1, "refund": -1, "chargeback": -1, "chargeback_fee": 0, "chargeback_reversal": 1}


def _half_up(x: Decimal) -> int:
    return int(x.quantize(Decimal(1), rounding=ROUND_HALF_UP))


@dataclass(frozen=True)
class KFee:
    """A fee split; ``markup`` is the remainder so the three parts add up to ``total``."""

    total: int
    interchange: int
    scheme: int
    markup: int


_NO_FEE = KFee(0, 0, 0, 0)


def kestrel_rate(vcb_transfer_rate: Decimal) -> Decimal:
    return (vcb_transfer_rate * (1 - FX_SPREAD)).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)


def convert(minor: int, rate: Decimal | None) -> int:
    """USD cents to VND dong at ``rate`` (half-up); unchanged when there is no rate (VND row)."""
    return minor if rate is None else _half_up(Decimal(minor) * rate / 100)


def split_fee(gross_minor: int, cost: CostRow, rate: Decimal | None = None, *, downgrade: bool = False) -> KFee:
    """Fee of one Settled row in the single rounding order of Lát A §5.2.

    Components are computed exact in the transaction currency, converted by ``rate`` when set, then
    rounded half-up each; ``markup = total - interchange - scheme`` (the fixed fee and rounding land there).
    ``fx_fee_pct`` joins the markup share on USD rows; ``downgrade`` multiplies interchange by 1.5.
    """
    scale = Decimal(1) if rate is None else rate / 100
    pct = cost.expected_fee_pct + (cost.fx_fee_pct if rate is not None else 0)
    g = Decimal(gross_minor)
    interchange0 = g * cost.interchange_pct / 100
    interchange = interchange0 * DOWNGRADE_FACTOR if downgrade else interchange0
    scheme = g * cost.scheme_fee_pct / 100
    total = g * pct / 100 + cost.expected_fixed_fee_minor + (interchange - interchange0)
    t, i, s = _half_up(total * scale), _half_up(interchange * scale), _half_up(scheme * scale)
    return KFee(t, i, s, t - i - s)


@dataclass(frozen=True)
class KestrelPlanned(Planned):
    """``Planned`` plus the Kestrel row facts. ``fee`` is expected, ``billed`` is what the file shows."""

    rate: Decimal | None = None
    fee: KFee = _NO_FEE
    billed: KFee = _NO_FEE
    downgrade: bool = False


def _cost(ev: LedgerEvent) -> CostRow:
    return event_cost(ev)


def _fee(ev: LedgerEvent, rate: Decimal | None, *, downgrade: bool = False) -> KFee:
    cost = _cost(ev)
    if ev.event_type == "settled":
        return split_fee(abs(ev.amount_minor), cost, rate, downgrade=downgrade)
    if ev.event_type == "chargeback_fee":
        v = convert(cost.chargeback_fee_minor, rate)
        return KFee(v, 0, 0, v)
    return _NO_FEE  # refunds return no fee (decisions/012); chargeback and reversal carry none


def _net(event_type: str, gross: int, rate: Decimal | None, billed: KFee) -> int:
    if event_type == "chargeback_fee":
        return -billed.total
    return _NET_SIGN[event_type] * convert(gross, rate) - (billed.total if event_type == "settled" else 0)


def plan_kestrel(
    events: Iterable[LedgerEvent], vcb_rates: Mapping[date, Decimal], onboarded_on: Mapping[str, date]
) -> list[KestrelPlanned]:
    """Due date, expected fee split, file rate and billed fee of each Kestrel money event.

    ``vcb_rates`` maps an event date (VN) to the Vietcombank USD transfer rate (``world/fx_rate.py``).
    """
    out: list[KestrelPlanned] = []
    for ev in events:
        day = ev.event_date_vn
        if ev.currency == "VND":
            rate = None
        elif ev.currency == "USD":
            rate = kestrel_rate(vcb_rates[day])
        else:
            raise ValueError(f"unsupported currency {ev.currency!r}")
        cost = _cost(ev)
        start = onboarded_on.get(ev.merchant_id)
        if ev.event_type in _DISPUTE_EVENTS:
            delay = _DISPUTE_DELAY_DAYS
        elif start is not None and start <= day < start + timedelta(days=NEW_MERCHANT_DAYS):
            delay = cost.new_merchant_delay_days
        else:
            delay = cost.settlement_delay_days
        late = (
            ev.event_type == "settled"
            and ev.authorized_at_utc is not None
            and ev.event_at_utc - ev.authorized_at_utc > DOWNGRADE_AFTER
        )
        fee = _fee(ev, rate)
        out.append(
            KestrelPlanned(
                event=ev,
                due_date=add_business_days(day, delay),
                gross_minor=0 if ev.event_type == "chargeback_fee" else abs(ev.amount_minor),
                fee_minor=fee.total,
                rate=rate,
                fee=fee,
                billed=_fee(ev, rate, downgrade=True) if late else fee,
                downgrade=late,
            )
        )
    return out


def line_from_planned(
    p: KestrelPlanned, *, gross: int | None = None, billed: KFee | None = None, rate: Decimal | None = None
) -> KestrelLine:
    """The SDR row of ``p``; arguments override what the file shows (planted faults)."""
    ev = p.event
    gross = p.gross_minor if gross is None else gross
    billed = p.billed if billed is None else billed
    rate = p.rate if rate is None else rate
    network = ev.card_network.lower()
    has_fee = ev.event_type in ("settled", "chargeback_fee")
    return KestrelLine(
        event=ev.event_type,
        transaction_id=ev.external_ref,
        created_at=ev.event_at_utc,
        direction=_DIRECTION[ev.event_type],
        gross_minor=gross,
        currency=ev.currency,
        net_minor=_net(ev.event_type, gross, rate, billed),
        merchant_account=ev.merchant_id,
        psp_reference=ev.parent_ref,
        merchant_reference=ev.parent_ref,
        payment_method=network,
        payment_method_variant=f"{network}{ev.card_funding}" if ev.card_funding else "",
        exchange_rate=rate,
        fee_interchange=billed.interchange if has_fee else None,
        fee_scheme=billed.scheme if has_fee else None,
        fee_markup=billed.markup if has_fee else None,
    )


@dataclass
class KestrelFiles:
    specs: list[FileSpec]
    breaks: list[Break]
    file_events: list[FileEvent]
    split_dates: frozenset[date]
    d4: list[int]  # indices into ``planned``
    reserve_rows: list[tuple[str, str, date, str, int]]  # merchant, hold|release, day, ref, signed VND

    def file_name(self, day: date, part: int) -> str:
        return kestrel_file_name(day, part if day in self.split_dates else None)


def _allocate(total: int) -> dict[str, int]:
    """Largest-remainder split of ``total`` breaks over ``BREAK_SHARES``."""
    exact = {k: total * s for k, s in BREAK_SHARES.items()}
    counts = {k: math.floor(v) for k, v in exact.items()}
    order = sorted(exact, key=lambda k: (-(exact[k] - counts[k]), list(exact).index(k)))
    for k in order[: total - sum(counts.values())]:
        counts[k] += 1
    return counts


def _pick(rng: np.random.Generator, pool: Sequence, k: int) -> list:
    n = min(k, len(pool))
    if n <= 0:
        return []
    return [pool[int(i)] for i in sorted(rng.choice(len(pool), size=n, replace=False))]


def _malformed_raw(idx: int, when: datetime) -> str:
    """A raw body line the parser must quarantine: wrong column count, unreadable amount, or both fee styles."""
    base = [""] * len(SDR_COLUMNS)
    base[0], base[1], base[2] = COMPANY_ACCOUNT, "MALFORMED", f"MALFORMED_{idx:04d}"
    base[5] = when.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    base[6], base[8], base[12] = "Settled", "VND", "VND"
    kind = idx % 3
    if kind == 0:
        base = base[:7]
    elif kind == 1:
        base[10], base[14] = "NOT_A_NUMBER", "NOT_A_NUMBER"
    else:
        base[10], base[14], base[15], base[16] = "1000", "1000", "10", "10"
    buf = io.StringIO()
    csv.writer(buf, lineterminator="").writerow(base)
    return buf.getvalue()


def build_kestrel_files(
    planned: Sequence[KestrelPlanned],
    onboarded_on: Mapping[str, date],
    rng: np.random.Generator,
) -> KestrelFiles:
    """Group lines by settlement day, add reserve rows and payouts, plant faults (docs/05 §10).

    One batch per settlement day: ``Batch Number`` counts the file days in order and is shared by the
    parts of a split day; ``MerchantPayout`` closes the last part with net = sum of the batch's other rows.
    """
    if not planned:
        return KestrelFiles([], [], [], frozenset(), [], [])

    by_date: dict[date, list[int]] = {}
    for i, p in enumerate(planned):
        by_date.setdefault(p.due_date, []).append(i)
    last_due = max(by_date)

    # Reserve: hold on the settlement day, release 90 days later while still inside the produced range.
    gross_vnd: dict[tuple[str, date], int] = {}
    for p in planned:
        if p.event_type == "settled":
            key = (p.event.merchant_id, p.due_date)
            gross_vnd[key] = gross_vnd.get(key, 0) + convert(p.gross_minor, p.rate)
    reserves = plan_reserves(gross_vnd, onboarded_on)
    reserve_by_day: dict[date, list[KestrelLine]] = {}
    reserve_rows: list[tuple[str, str, date, str, int]] = []

    def add_reserve(r: Reserve, day: date, entry: str) -> None:
        credit = entry == "release"
        ref = r.release_ref if credit else r.hold_ref
        reserve_by_day.setdefault(day, []).append(
            KestrelLine(
                event="reserve_adjustment", transaction_id=ref, created_at=vn_datetime(day, 6).astimezone(UTC),
                direction="CR" if credit else "DR", gross_minor=r.amount_minor, currency="VND",
                net_minor=r.amount_minor if credit else -r.amount_minor, merchant_account=r.merchant_id,
            )
        )
        reserve_rows.append((r.merchant_id, entry, day, ref, r.amount_minor if credit else -r.amount_minor))

    for r in reserves:
        add_reserve(r, r.hold_date, "hold")
        if r.release_date <= last_due:
            add_reserve(r, r.release_date, "release")

    all_days = sorted(set(by_date) | set(reserve_by_day))
    batch_of = {d: n for n, d in enumerate(all_days, start=1)}

    # D4: 150 Settled rows on 2026-06-18/19 carry all three fee parts doubled (docs/05 §9).
    d4_pool = [i for i, p in enumerate(planned) if p.event_type == "settled" and p.due_date in D4_DATES and not p.downgrade]
    d4 = _pick(rng, d4_pool, D4_LINES)
    billed_of: dict[int, KFee] = {}
    for i in d4:
        f = planned[i].fee
        billed_of[i] = KFee(2 * f.total, 2 * f.interchange, 2 * f.scheme, 2 * f.markup)

    # Day roles (disjoint): correction, truncated (never split), late, one split day.
    free = sorted(by_date)
    corr_pool = [d for d in free if len(by_date[d]) >= _CORRECTION_LINES] or free
    corr_date = _pick(rng, corr_pool, 1)[0]
    free = [d for d in free if d != corr_date]
    trunc_date = (_pick(rng, free, 1) or [None])[0]
    free = [d for d in free if d != trunc_date]
    late_dates = set(_pick(rng, free, _LATE_FILES))
    free = [d for d in free if d not in late_dates and len(by_date[d]) >= 2]
    split_dates = frozenset(_pick(rng, free, 1))
    special = {corr_date, trunc_date, *late_dates}

    # Lines that must stay clean: D4, downgrade, and a few per special day so those events are never empty.
    clean: set[int] = set(d4) | {i for i, p in enumerate(planned) if p.downgrade}
    corr_idx = [i for i in by_date[corr_date] if i not in clean]
    clean.update(_pick(rng, corr_idx, _CORRECTION_LINES))
    for d in sorted({trunc_date, *late_dates} - {None}):
        clean.add(by_date[d][0])

    counts = _allocate(round(0.005 * len(planned)))
    assigned: dict[int, str] = {}
    non_special = [d for d in sorted(by_date) if d not in special]
    dup_target: dict[int, date] = {}
    pool = [i for d in non_special[:-1] for i in by_date[d] if i not in clean]
    for i in _pick(rng, pool, counts["duplicate_across_files"]):
        assigned[i] = "duplicate_across_files"
        later = [d for d in non_special if d > planned[i].due_date]
        dup_target[i] = later[int(rng.integers(0, len(later)))]
    for kind in ("missing_in_file", "amount_diff", "fee_diff", "fx_diff", "duplicate_in_file"):
        pool = [i for i in range(len(planned)) if i not in assigned and i not in clean]
        if kind == "amount_diff":
            pool = [i for i in pool if planned[i].event_type != "chargeback_fee"]
        elif kind == "fee_diff":
            pool = [i for i in pool if planned[i].event_type == "settled"]
        elif kind == "fx_diff":
            pool = [i for i in pool if planned[i].rate is not None and planned[i].event_type != "chargeback_fee"]
        elif kind == "duplicate_in_file":
            single = [i for i in pool if planned[i].due_date not in split_dates]
            pool = single if len(single) >= counts[kind] else pool
        for i in _pick(rng, pool, counts[kind]):
            assigned[i] = kind

    BreakInfo = tuple[str, int | None, int, int | None, int]
    file_line: dict[int, tuple[KestrelLine, BreakInfo | None]] = {}
    for i, p in enumerate(planned):
        kind = assigned.get(i)
        b = billed_of.get(i)
        info: BreakInfo | None = None
        if i in billed_of:
            line = line_from_planned(p, billed=b)
            info = ("fee_diff", p.gross_minor, p.gross_minor, p.fee.total, b.total)
        elif p.downgrade:
            info = ("fee_downgrade", p.gross_minor, p.gross_minor, p.fee.total, p.billed.total)
            line = line_from_planned(p)
        elif kind == "amount_diff":
            delta = int(rng.integers(1_000, 50_001)) if p.currency == "VND" else int(rng.integers(1, 501))
            sign = 1 if int(rng.integers(0, 2)) or p.gross_minor - delta <= 0 else -1
            gross = p.gross_minor + sign * delta
            line = line_from_planned(p, gross=gross)
            info = (kind, p.gross_minor, gross, p.fee.total, p.billed.total)
        elif kind == "fee_diff":
            delta = max(1, round(p.fee.total * float(rng.uniform(0.05, 0.50))))
            sign = 1 if int(rng.integers(0, 2)) or p.fee.markup - delta < 0 else -1
            billed = KFee(p.fee.total + sign * delta, p.fee.interchange, p.fee.scheme, p.fee.markup + sign * delta)
            line = line_from_planned(p, billed=billed)
            info = (kind, p.gross_minor, p.gross_minor, p.fee.total, billed.total)
        elif kind == "fx_diff":
            shift = Decimal(str(round(float(rng.uniform(0.005, 0.02)), 4)))
            file_rate = (p.rate * (1 + shift if int(rng.integers(0, 2)) else 1 - shift)).quantize(
                Decimal("0.0001"), rounding=ROUND_HALF_UP
            )
            # The row stays self-consistent at the wrong rate, so only the rate is wrong (Lát A §5.1).
            billed = _fee(p.event, file_rate)
            line = line_from_planned(p, billed=billed, rate=file_rate)
            info = (kind, p.gross_minor, p.gross_minor, p.fee.total, billed.total)
        else:
            line = line_from_planned(p)
        file_line[i] = (line, info)

    oltp_ids = {p.external_ref for p in planned} | {p.parent_ref for p in planned}
    merchants = sorted({p.event.merchant_id for p in planned})
    synthetic: dict[date, list[KestrelLine]] = {}
    used: set[str] = set()
    md_dates = [d for d in sorted(by_date) if d not in special] or sorted(by_date)
    for _ in range(counts["missing_internal"]):
        d = md_dates[int(rng.integers(0, len(md_dates)))]
        tid = connector_transaction_id(rng, "kestrel")
        while tid in oltp_ids or tid in used:
            tid = connector_transaction_id(rng, "kestrel")
        used.add(tid)
        gross = int(rng.integers(50, 2000) * 1000)
        cost = match_cost("kestrel", "Visa", "VND", d, card_funding="credit")
        fee = split_fee(gross, cost)
        merchant = merchants[int(rng.integers(0, len(merchants)))]
        synthetic.setdefault(d, []).append(
            KestrelLine(
                event="settled", transaction_id=tid, created_at=vn_datetime(d, 10).astimezone(UTC) - timedelta(days=1),
                direction="CR", gross_minor=gross, currency="VND", net_minor=gross - fee.total,
                merchant_account=merchant, psp_reference=tid, merchant_reference=tid, payment_method="visa",
                payment_method_variant="visacredit", fee_interchange=fee.interchange, fee_scheme=fee.scheme,
                fee_markup=fee.markup,
            )
        )

    bad_days = [d for d in sorted(by_date) if d not in special and d not in split_dates] or sorted(by_date)
    malformed: dict[date, list[KestrelLine]] = {}
    for m in range(_MALFORMED_COUNT):
        d = bad_days[int(rng.integers(0, len(bad_days)))]
        when = vn_datetime(d, 6).astimezone(UTC)
        malformed.setdefault(d, []).append(
            KestrelLine(
                event="settled", transaction_id=f"MALFORMED_{m:04d}", created_at=when, direction="CR", gross_minor=0,
                currency="VND", net_minor=0, raw_override=_malformed_raw(m, when),
            )
        )

    breaks: list[Break] = []
    file_events: list[FileEvent] = []
    specs: list[FileSpec] = []
    resend_pool: list[FileSpec] = []
    files = KestrelFiles(specs, breaks, file_events, split_dates, d4, reserve_rows)

    dup_across: dict[date, list[int]] = {}
    for i, d in dup_target.items():
        dup_across.setdefault(d, []).append(i)

    for day in all_days:
        batch = batch_of[day]
        base_at = vn_datetime(day, 6).astimezone(UTC)
        items: list[tuple[KestrelLine, BreakInfo | None]] = []
        for i in by_date.get(day, ()):
            line, info = file_line[i]
            p = planned[i]
            kind = assigned.get(i)
            if kind == "missing_in_file":
                breaks.append(
                    Break(kind, p.parent_ref, None, None, p.gross_minor, None, p.fee.total, None, p.event_type, p.external_ref)
                )
                continue
            items.append((line, info))
            if kind == "duplicate_in_file":
                items.append((replace(line), (kind, p.gross_minor, p.gross_minor, p.fee.total, p.fee.total)))
        for i in dup_across.get(day, ()):
            p = planned[i]
            items.append((file_line[i][0], ("duplicate_across_files", p.gross_minor, p.gross_minor, p.fee.total, p.fee.total)))
        for line in synthetic.get(day, ()):
            items.append((line, ("missing_internal", None, line.gross_minor, None, _fee_sum(line))))
        items.extend((line, None) for line in reserve_by_day.get(day, ()))
        items = [(replace(line, batch_number=batch), info) for line, info in items]

        if day in split_dates and len(items) >= 2:
            mid = len(items) // 2
            if items[mid][1] is not None and items[mid][1][0] == "duplicate_in_file":
                mid += 1 if mid + 1 < len(items) else -1
            parts = [items[:mid], items[mid:]]
        else:
            parts = [items]

        net = 0
        part_lines: list[list[KestrelLine]] = []
        for part_no, part in enumerate(parts, start=1):
            fname = files.file_name(day, part_no)
            lines = []
            for line, info in part:
                lines.append(line)
                net += line.net_minor
                if info is not None:
                    kind, eg, fg, ef, ff = info
                    breaks.append(
                        Break(kind, line.psp_reference or line.transaction_id, fname, day, eg, fg, ef, ff,
                              line.event, line.transaction_id)
                    )
            part_lines.append(lines)

        bad = malformed.get(day, [])
        if bad:
            part_lines[0].extend(bad)
            file_events.append(FileEvent(files.file_name(day, 1), "malformed", "row_quarantined", len(bad)))
        # Payout closes the last part: money leaves the acquirer balance, so a positive batch net is a debit.
        part_lines[-1].append(
            KestrelLine(
                event="payout", transaction_id=f"PAYOUT_{day.strftime('%Y%m%d')}", created_at=base_at,
                direction="DR" if net >= 0 else "CR", gross_minor=abs(net), currency="VND", net_minor=-net,
                batch_number=batch,
            )
        )

        if day == trunc_date:
            lines = part_lines[0]
            cut = int(rng.integers(1, len(lines))) if len(lines) > 1 else 0  # payout is last, so it is always lost
            name = files.file_name(day, 1)
            specs.append(FileSpec(day, 1, list(lines), base_at, truncate_after=cut, kind="truncated"))
            specs.append(FileSpec(day, 1, list(lines), base_at + timedelta(days=1), kind="full_after_truncated"))
            file_events.append(FileEvent(name, "truncated", "rejected", 0))
            continue
        delay = timedelta(days=int(rng.choice([1, 2]))) if day in late_dates else timedelta(0)
        kind = "late" if day in late_dates else "normal"
        day_specs = []
        for part_no, lines in enumerate(part_lines, start=1):
            spec = FileSpec(day, part_no, list(lines), base_at + delay + timedelta(minutes=5 * (part_no - 1)), kind=kind)
            specs.append(spec)
            day_specs.append(spec)
            if kind == "late":
                file_events.append(FileEvent(files.file_name(day, part_no), "late", "loaded_late", 0))
            elif day != corr_date and not bad:
                resend_pool.append(spec)
        if day == corr_date:
            broken = {(b.event_type, b.external_ref) for b in breaks}
            movable = [
                (s, k)
                for s, sp in enumerate(day_specs)
                for k, ln in enumerate(sp.lines)
                if ln.raw_override is None
                and ln.event not in ("payout", "reserve_adjustment")
                and (ln.event, ln.transaction_id) not in broken
            ]
            mod = set(_pick(rng, movable, _CORRECTION_LINES))
            for s, sp in enumerate(day_specs):
                lines = [
                    replace(ln, created_at=ln.created_at + timedelta(minutes=int(rng.integers(1, 30))))
                    if (s, k) in mod else ln
                    for k, ln in enumerate(sp.lines)
                ]
                specs.append(FileSpec(day, sp.part, lines, sp.delivered_at + timedelta(hours=6), kind="correction"))
                file_events.append(FileEvent(files.file_name(day, sp.part), "correction", "replaces_batch", 0))

    for spec in _pick(rng, resend_pool, _RESEND_FILES):
        specs.append(replace(spec, delivered_at=spec.delivered_at + timedelta(days=1), kind="resend"))
        file_events.append(FileEvent(files.file_name(spec.settlement_date, spec.part), "resend", "skipped", 0))
    specs.sort(key=lambda s: (s.delivered_at, s.settlement_date, s.part, s.kind))
    return files


def _fee_sum(line: KestrelLine) -> int:
    return (line.fee_interchange or 0) + (line.fee_scheme or 0) + (line.fee_markup or 0)


def write_kestrel_answers(
    answers_dir: Path,
    planned: Sequence[KestrelPlanned],
    files: KestrelFiles,
    *,
    pricing_rows: Sequence[MerchantPricingRow] | None = None,
    profile_rows: Sequence[MerchantProfileRow] | None = None,
) -> Path:
    """``answers/settle/kestrel/`` incl. ``reserve_expected.csv``; D4 rows are listed in ``scenarios.csv``."""
    v = str(SCHEMA_VERSION)
    reserve = [
        [v, m, entry, day.isoformat(), ref, str(amount), "VND"] for m, entry, day, ref, amount in sorted(files.reserve_rows)
    ]
    append_chargeback_fees(answers_dir, "kestrel", chargeback_fees("kestrel", files.specs))
    return write_settle_answers(
        answers_dir, files.breaks, files.file_events, files.specs, planned,
        connector="kestrel", d3_late=files.d4, scenario="D4", file_name_fn=files.file_name,
        extra_csv={"reserve_expected.csv": (
            ["schema_version", "merchant_id", "entry", "settlement_date", "external_ref", "amount_minor", "currency"],
            reserve,
        )},
        pricing_rows=pricing_rows,
        profile_rows=profile_rows,
    )
