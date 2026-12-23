import csv
import io
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import numpy as np
import pytest

from tohaku_sim.settle.kestrel import (
    D4_DATES,
    build_kestrel_files,
    convert,
    kestrel_rate,
    plan_kestrel,
    split_fee,
    write_kestrel_answers,
)
from tohaku_sim.settle.plan import LedgerEvent
from tohaku_sim.settle.reserve import release_date, reserve_applies
from tohaku_sim.world.calendar import is_business_day
from tohaku_sim.world.connector_cost import match_cost
from tohaku_sim.writers.kestrel_sdr import SDR_COLUMNS, KestrelLine, kestrel_file_name, render_sdr

NEW_MERCHANT = "m_new"
ONBOARDED = {NEW_MERCHANT: date(2026, 1, 15)}


def _cost(network, currency, region, funding):
    return match_cost("kestrel", network, currency, date(2026, 5, 4), region_type=region, card_funding=funding)


# Rounding vectors (spec Lát A §5.2), the same table as simulator/README.md.
@pytest.mark.parametrize(
    ("network", "currency", "region", "funding", "gross", "rate", "downgrade", "expected"),
    [
        ("Visa", "VND", "DOMESTIC", "credit", 1_000_000, None, False, (20_200, 15_500, 1_200, 3_500)),
        ("Visa", "VND", "DOMESTIC", "credit", 1_000_000, None, True, (27_950, 23_250, 1_200, 3_500)),
        ("Visa", "VND", "DOMESTIC", "debit", 33_333, None, False, (1_090, 450, 40, 600)),
        ("Visa", "USD", "INTERNATIONAL", "credit", 10_000, Decimal("25000.0000"), False, (85_500, 38_750, 24_250, 22_500)),
    ],
)
def test_fee_split_rounding_vectors(network, currency, region, funding, gross, rate, downgrade, expected):
    fee = split_fee(gross, _cost(network, currency, region, funding), rate, downgrade=downgrade)
    assert (fee.total, fee.interchange, fee.scheme, fee.markup) == expected
    assert fee.interchange + fee.scheme + fee.markup == fee.total


def test_rate_is_vcb_minus_100_bps_and_convert_rounds_half_up():
    assert kestrel_rate(Decimal("25000.5000")) == Decimal("24750.4950")
    assert convert(1, Decimal("24750.5000")) == 248  # 247.505 -> half up
    assert convert(777, None) == 777


def test_header_has_the_29_contract_columns():
    assert len(SDR_COLUMNS) == 29
    assert SDR_COLUMNS[:3] == ("Company Account", "Merchant Account", "Psp Reference")
    assert SDR_COLUMNS[21:] == ("Batch Number", *(f"Reserved{i}" for i in range(4, 11)))
    assert kestrel_file_name(date(2026, 6, 1)) == "settlement_detail_report_2026-06-01.csv"
    assert kestrel_file_name(date(2026, 6, 1), 2) == "settlement_detail_report_2026-06-01_part2.csv"


def test_truncate_after_drops_tail_and_raw_override_is_verbatim():
    t = datetime(2026, 6, 1, tzinfo=UTC)
    mk = lambda ref, raw=None: KestrelLine("settled", ref, t, "CR", 10, "VND", 10, raw_override=raw)  # noqa: E731
    rows = render_sdr([mk("A"), mk("B", "x,y"), mk("C")], truncate_after=2).decode().splitlines()
    assert len(rows) == 3 and rows[2] == "x,y"


def _ledger(seed: int = 1) -> tuple[list[LedgerEvent], dict[date, Decimal]]:
    rng = np.random.default_rng(seed)
    events: list[LedgerEvent] = []
    day = date(2026, 3, 1)
    n = 0
    while day <= date(2026, 6, 30):
        per_day = 130 if day in (date(2026, 6, 17), date(2026, 6, 18)) else 33
        for _ in range(per_day):
            n += 1
            usd = rng.random() < 0.2
            at = datetime(day.year, day.month, day.day, int(rng.integers(1, 15)), int(rng.integers(0, 60)), tzinfo=UTC)
            late = rng.random() < 0.03
            kind = rng.random()
            parent = f"TXN{n:06d}"
            common = dict(
                connector="kestrel", parent_ref=parent,
                merchant_id=NEW_MERCHANT if rng.random() < 0.3 else f"m_{int(rng.integers(1, 4))}",
                card_network=["Visa", "Mastercard", "JCB", "Napas"][int(rng.integers(0, 4))],
                currency="USD" if usd else "VND", event_at_utc=at,
                card_funding="credit" if rng.random() < 0.5 else "debit",
                issuer_country="US" if usd else "VN",
                authorized_at_utc=at - (timedelta(hours=60) if late else timedelta(hours=1)),
            )
            amount = int(rng.integers(500, 50_000)) if usd else int(rng.integers(50, 5000)) * 1000
            if kind < 0.9:
                events.append(LedgerEvent("settled", external_ref=f"CAP{n:06d}", amount_minor=amount, **common))
            elif kind < 0.95:
                events.append(LedgerEvent("refund", external_ref=f"RF{n:06d}", amount_minor=-amount, **common))
            else:
                events.append(LedgerEvent("chargeback", external_ref=f"DP{n:06d}", amount_minor=-amount, **common))
                events.append(LedgerEvent("chargeback_fee", external_ref=f"DF{n:06d}", amount_minor=0, **common))
        day += timedelta(days=1)
    events.sort(key=lambda e: (e.event_at_utc, e.external_ref))
    vcb = {date(2026, 3, 1) + timedelta(days=i): Decimal("25000") + i for i in range(200)}
    return events, vcb


@pytest.fixture(scope="module")
def built():
    events, vcb = _ledger()
    planned = plan_kestrel(events, vcb, ONBOARDED)
    files = build_kestrel_files(planned, ONBOARDED, np.random.default_rng(7))
    return planned, files, vcb


def _rows(spec):
    text = render_sdr(spec.lines, truncate_after=spec.truncate_after).decode()
    return [dict(zip(SDR_COLUMNS, r, strict=False)) for r in list(csv.reader(io.StringIO(text)))[1:]]


def _good(rows):
    return [r for r in rows if "MALFORMED" not in r["Psp Reference"]]


def _net(r):
    return int(r["Net Credit (NC)"] or 0) - int(r["Net Debit (NC)"] or 0)


def test_batch_number_counts_days_and_payout_balances_the_batch(built):
    _, files, _ = built
    days = {}
    for s in files.specs:
        if s.kind in ("normal", "late", "full_after_truncated"):
            days.setdefault(s.settlement_date, []).append(s)
    assert [b for b in range(1, len(days) + 1)] == sorted(
        {int(r["Batch Number"]) for d in days.values() for s in d for r in _good(_rows(s)) if r["Type"] != "MerchantPayout"}
    )
    for parts in days.values():
        parts.sort(key=lambda s: s.part)
        assert len({int(r["Batch Number"]) for s in parts for r in _good(_rows(s))}) == 1
        rows = [r for s in parts for r in _good(_rows(s))]
        payouts = [r for r in rows if r["Type"] == "MerchantPayout"]
        assert len(payouts) == 1 and rows[-1] is payouts[0]
        assert len([r for s in parts[:-1] for r in _rows(s) if r["Type"] == "MerchantPayout"]) == 0
        body = [r for r in rows if r["Type"] != "MerchantPayout"]
        total = sum(_net(r) for r in body)
        assert -_net(payouts[0]) == total
        assert (payouts[0]["Net Debit (NC)"] != "") == (total >= 0)
        # gross of the payout mirrors the net: payout_amount = -signed gross (Lát A §5.1)
        assert int(payouts[0]["Gross Debit (GC)"] or 0) - int(payouts[0]["Gross Credit (GC)"] or 0) == total


def test_fee_rows_split_and_usd_rows_use_the_row_rate(built):
    planned, files, vcb = built
    seen = {"fee": 0, "usd": 0, "settled": 0}
    for s in files.specs:
        if s.kind != "normal":
            continue
        for r in _good(_rows(s)):
            if r["Type"] == "Fee":
                seen["fee"] += 1
                assert (r["Gross Debit (GC)"], r["Gross Credit (GC)"]) == ("0", "")
                assert r["Interchange (NC)"] == r["Scheme Fees (NC)"] == "0"
                assert r["Commission (NC)"] == "" and r["Markup (NC)"] == r["Net Debit (NC)"]
            if r["Type"] == "Settled":
                seen["settled"] += 1
                assert r["Commission (NC)"] == ""
                assert int(r["Interchange (NC)"]) + int(r["Scheme Fees (NC)"]) + int(r["Markup (NC)"]) >= 0
            assert r["Net Currency"] == "VND"
            if r["Gross Currency"] == "USD":
                seen["usd"] += 1
                assert r["Exchange Rate"] != ""
            else:
                assert r["Exchange Rate"] == ""
    assert all(seen.values())
    by_ref = {p.external_ref: p for p in planned if p.rate is not None}
    for p in list(by_ref.values())[:50]:
        day = p.event.event_date_vn
        assert p.rate == (vcb[day] * Decimal("0.99")).quantize(Decimal("0.0001"))


def test_only_billed_fee_matches_plan_for_unfaulted_lines(built):
    planned, files, _ = built
    rows = {}
    for s in files.specs:
        if s.kind == "normal":
            for r in _good(_rows(s)):
                rows.setdefault((r["Type"], r["Modification Reference"]), r)
    broken = {(b.event_type, b.external_ref) for b in files.breaks}
    checked = 0
    for p in planned:
        if p.event_type != "settled" or ("settled", p.external_ref) in broken:
            continue
        r = rows.get(("Settled", p.external_ref))
        if r is None:
            continue
        fee = int(r["Interchange (NC)"]) + int(r["Scheme Fees (NC)"]) + int(r["Markup (NC)"])
        assert fee == p.fee.total
        checked += 1
    assert checked > 100


def test_fee_downgrade_only_when_capture_over_48h_after_authorize(built):
    planned, files, _ = built
    expect = {
        p.external_ref
        for p in planned
        if p.event_type == "settled" and p.event.event_at_utc - p.event.authorized_at_utc > timedelta(hours=48)
    }
    got = {b.external_ref for b in files.breaks if b.break_type == "fee_downgrade"}
    assert expect and got == expect
    for p in planned:
        assert p.downgrade == (p.external_ref in expect)
        if p.downgrade:
            assert p.billed.interchange > p.fee.interchange and p.billed.total > p.fee.total


def test_reserve_hold_ten_percent_release_after_90_days(built):
    planned, files, _ = built
    rows = files.reserve_rows
    holds = {(m, d): a for m, e, d, _, a in rows if e == "hold"}
    releases = {(m, d): a for m, e, d, _, a in rows if e == "release"}
    assert holds and releases and {m for m, _ in holds} == {NEW_MERCHANT}
    assert all(a < 0 for a in holds.values())
    for (m, day), amount in holds.items():
        assert reserve_applies(ONBOARDED[m], day)
        gross = sum(
            convert(p.gross_minor, p.rate)
            for p in planned
            if p.event_type == "settled" and p.event.merchant_id == m and p.due_date == day
        )
        assert amount == -int((Decimal(gross) / 10).quantize(Decimal(1), rounding="ROUND_HALF_UP"))
    for (m, day), amount in releases.items():
        assert amount > 0 and is_business_day(day)
        assert any(h < day and release_date(h) == day for (mm, h) in holds if mm == m)
    # no reserve after 180 days of onboarding
    assert max(d for _, d in holds) < ONBOARDED[NEW_MERCHANT] + timedelta(days=180)


def test_d4_has_150_doubled_rows_on_the_two_days(built):
    planned, files, _ = built
    assert len(files.d4) == 150
    assert all(planned[i].due_date in D4_DATES and planned[i].event_type == "settled" for i in files.d4)
    d4_refs = {planned[i].external_ref for i in files.d4}
    d4_breaks = [b for b in files.breaks if b.external_ref in d4_refs]
    assert len(d4_breaks) == 150
    assert all(b.break_type == "fee_diff" and b.file_fee_minor == 2 * b.expected_fee_minor for b in d4_breaks)
    # D4 lines carry no other planted fault
    assert not [b for b in files.breaks if b.external_ref in d4_refs and b.break_type != "fee_diff"]


def test_file_faults_truncation_only_on_unsplit_and_fx_only_on_usd(built):
    planned, files, _ = built
    kinds = [s.kind for s in files.specs]
    assert kinds.count("late") >= 1 and kinds.count("resend") == 2 and kinds.count("truncated") == 1
    assert kinds.count("full_after_truncated") == 1
    assert len(files.split_dates) == 1
    trunc = next(s for s in files.specs if s.kind == "truncated")
    assert trunc.settlement_date not in files.split_dates
    assert not [r for r in _rows(trunc) if r["Type"] == "MerchantPayout"]
    full = next(s for s in files.specs if s.kind == "full_after_truncated")
    assert [r for r in _rows(full) if r["Type"] == "MerchantPayout"]
    assert {fe.kind for fe in files.file_events} >= {"truncated", "late", "resend", "correction", "malformed"}
    assert sum(fe.quarantined_rows for fe in files.file_events if fe.kind == "malformed") == 17
    usd_refs = {p.external_ref for p in planned if p.currency == "USD"}
    fx = [b for b in files.breaks if b.break_type == "fx_diff"]
    assert fx and all(b.external_ref in usd_refs for b in fx)
    split_names = {files.file_name(d, 1) for d in files.split_dates}
    assert all("_part" in n for n in split_names)


def test_same_seed_same_bytes_and_answers_written(built, tmp_path):
    planned, files, vcb = built
    events, _ = _ledger()
    again = build_kestrel_files(plan_kestrel(events, vcb, ONBOARDED), ONBOARDED, np.random.default_rng(7))
    key = lambda f: [(s.settlement_date, s.part, s.kind, s.delivered_at, render_sdr(s.lines, truncate_after=s.truncate_after)) for s in f.specs]  # noqa: E731
    assert key(again) == key(files)
    out = write_kestrel_answers(tmp_path, planned, files)
    assert (out / "reserve_expected.csv").is_file()
    scen = list(csv.DictReader(open(out / "scenarios.csv")))
    assert len(scen) == 150 and {r["scenario"] for r in scen} == {"D4"}
    expected = list(csv.DictReader(open(out / "recon_breaks.csv")))
    assert {r["connector"] for r in expected} == {"kestrel"}


def test_kestrel_fee_expected_tx_currency_cost_and_vnd_file_currency(tmp_path):
    """Kestrel USD rows keep expected_cost_minor/revenue/margin in USD cents while file_cost_currency='VND'."""
    from decimal import ROUND_HALF_UP

    from tohaku_sim.settle.plan import event_cost, region_of
    from tohaku_sim.world.merchant_ref import MerchantPricingRow, MerchantProfileRow

    day = date(2026, 6, 10)
    at = datetime(2026, 6, 10, 4, 0, tzinfo=UTC)
    d4_day = date(2026, 6, 17)
    d4_at = datetime(2026, 6, 17, 4, 0, tzinfo=UTC)
    events = [
        # Clean USD row (non-D4 date)
        LedgerEvent("settled", "kestrel", "k_usd_1", "kp_1", "m_1", "Visa", 10_000, "USD", at, "credit", "US", at - timedelta(hours=1)),
        # Downgraded VND row (>48h capture)
        LedgerEvent("settled", "kestrel", "k_vnd_dg", "kp_2", "m_1", "Visa", 1_000_000, "VND", at, "credit", "VN", at - timedelta(hours=60)),
        # D4 date row (due_date 2026-06-18 in D4_DATES -> 2x fee in file_cost_minor)
        LedgerEvent("settled", "kestrel", "k_vnd_d4", "kp_4", "m_1", "Visa", 1_000_000, "VND", d4_at, "credit", "VN", d4_at - timedelta(hours=1)),
        # Test merchant row (excluded)
        LedgerEvent("settled", "kestrel", "k_test", "kp_3", "m_test", "Visa", 500_000, "VND", at, "credit", "VN", at - timedelta(hours=1)),
    ]
    vcb = {day: Decimal("25000"), d4_day: Decimal("25000")}
    planned = plan_kestrel(events, vcb, {"m_1": date(2025, 9, 1), "m_test": date(2025, 9, 1)})
    files = build_kestrel_files(planned, {"m_1": date(2025, 9, 1), "m_test": date(2025, 9, 1)}, np.random.default_rng(7))
    profiles = [
        MerchantProfileRow("m_1", "M1", "5399", "large", date(2025, 9, 1), False, date(2025, 9, 30), None),
        MerchantProfileRow("m_test", "MT", "5399", "small", date(2025, 9, 1), True, date(2025, 9, 30), None),
    ]
    pricing = [
        MerchantPricingRow("m_1", "Visa", "INTERNATIONAL", None, "BLENDED", Decimal("3.05"), 30, "USD", Decimal("1.00"), 0, False, date(2025, 9, 30), None),
        MerchantPricingRow("m_1", "Visa", "DOMESTIC", None, "BLENDED", Decimal("2.25"), 1500, "VND", Decimal("1.00"), 0, False, date(2025, 9, 30), None),
    ]
    out = write_kestrel_answers(tmp_path, planned, files, pricing_rows=pricing, profile_rows=profiles)
    with open(out / "fee_expected.csv", encoding="utf-8") as f:
        rows = {
            (r["date_vn"], r["merchant_id"], r["card_network"], r["currency"]): r
            for r in csv.DictReader(f)
        }

    assert set(rows) == {
        (day.isoformat(), "m_1", "Visa", "USD"),
        (day.isoformat(), "m_1", "Visa", "VND"),
        (d4_day.isoformat(), "m_1", "Visa", "VND"),
    }

    usd = rows[(day.isoformat(), "m_1", "Visa", "USD")]
    assert usd["connector"] == "kestrel"
    assert usd["file_cost_currency"] == "VND"
    assert usd["gmv_minor"] == "10000"
    # Kestrel Visa INTERNATIONAL credit USD: interchange 1.55 + scheme (0.12+0.85) + markup 0.30 + fx_fee 0.50 = 3.32%
    # 10000 * 3.32% + 10 = 342 USD cents (NOT the VND-converted ~84,645!)
    usd_cost = event_cost(events[0])
    assert usd_cost.fx_fee_pct == Decimal("0.50")
    exp_usd_cost = int((Decimal(10_000) * (usd_cost.expected_fee_pct + usd_cost.fx_fee_pct) / 100).quantize(Decimal(1), rounding=ROUND_HALF_UP)) + usd_cost.expected_fixed_fee_minor
    assert exp_usd_cost == 342
    assert usd["expected_cost_minor"] == "342"
    assert int(usd["file_cost_minor"]) == planned[0].billed.total
    # Revenue: 10000 * (3.05 + 1.00)% + 30 = 405 + 30 = 435 USD cents; margin = 435 - 342 = 93
    assert usd["expected_revenue_minor"] == "435"
    assert usd["expected_margin_minor"] == "93"

    vnd = rows[(day.isoformat(), "m_1", "Visa", "VND")]
    assert vnd["file_cost_currency"] == "VND"
    assert region_of(events[1].issuer_country) == "DOMESTIC"
    # Tariff cost = 20,200; file_cost reflects downgrade billed total (27,950)
    assert vnd["expected_cost_minor"] == "20200"
    assert vnd["file_cost_minor"] == "27950"
    # Revenue = 2.25% * 1_000_000 + 1500 = 24,000; margin = 24,000 - 20,200 = 3,800
    assert vnd["expected_revenue_minor"] == "24000"
    assert vnd["expected_margin_minor"] == "3800"

    d4_row = rows[(d4_day.isoformat(), "m_1", "Visa", "VND")]
    assert d4_row["expected_cost_minor"] == "20200"
    assert d4_row["file_cost_minor"] == "40400"  # 2 * 20,200 from D4 doubled fee break
