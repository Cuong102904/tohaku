"""The independent recon answers (tests/support/recon_expected.py) on a hand-made answer folder."""

from __future__ import annotations

import csv
import gzip
import json
from datetime import date
from decimal import Decimal

import pytest
from support.recon_expected import (
    age_band,
    expected_events,
    expected_file_lines,
    expected_kpis,
    last_delivery_vn,
    load_rates,
    rollback_settled_refs,
    to_vnd,
)

AS_OF = date(2026, 4, 10)
_EXP = [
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
_BRK = [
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


def _ev(ref, event_day, due, gross, *, file="", settled="", contract="", ccy="VND", net="visa"):
    return [
        "2",
        "settled",
        ref,
        ref,
        ref,
        event_day,
        due,
        str(gross),
        "0",
        ccy,
        file,
        "2026-04-01T02:00:00Z" if file else "",
        net,
        settled,
        contract or due,
    ]


def _brk(
    kind,
    ref,
    *,
    file="",
    settled="",
    exp_gross="",
    file_gross="",
    exp_fee="",
    file_fee="",
    ccy="",
    at="",
):
    return [
        "2",
        "ibis",
        kind,
        "settled",
        ref,
        ref,
        ref,
        file,
        settled,
        exp_gross,
        file_gross,
        exp_fee,
        file_fee,
        ccy,
        at,
    ]


@pytest.fixture
def settle_dir(tmp_path):
    d = tmp_path / "settle" / "ibis"
    d.mkdir(parents=True)
    events = [
        _ev("A", "2026-03-31", "2026-04-02", 100_000, file="F1", settled="2026-04-01"),
        _ev("B", "2026-03-31", "2026-04-02", 100_000, file="F1", settled="2026-04-01"),
        _ev("C", "2026-04-01", "2026-04-03", 200_000),
        _ev("D", "2026-04-18", "2026-04-20", 300_000),
        # D3: delivered late, after the contract due date; matched with the contract due date.
        _ev(
            "E",
            "2026-04-01",
            "2026-04-09",
            400_000,
            file="F2",
            settled="2026-04-09",
            contract="2026-04-03",
        ),
        _ev("U", "2026-04-01", "2026-04-03", 12_345, file="F1", settled="2026-04-01", ccy="USD"),
    ]
    with gzip.open(d / "settlement_expected.csv.gz", "wt", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(_EXP)
        w.writerows(events)
    breaks = [
        _brk(
            "amount_diff",
            "B",
            file="F1",
            settled="2026-04-01",
            exp_gross="100000",
            file_gross="101000",
            exp_fee="1000",
            file_fee="1000",
            ccy="VND",
            at="2026-04-01T02:00:00Z",
        ),
        _brk("missing_in_file", "C", exp_gross="200000", exp_fee="2000"),
        _brk(
            "missing_internal",
            "X",
            file="F1",
            settled="2026-04-01",
            file_gross="50000",
            ccy="VND",
            at="2026-04-01T18:00:00Z",
        ),  # 2026-04-02 VN
        _brk(
            "duplicate_in_file",
            "A",
            file="F3",
            settled="2026-04-05",
            file_gross="30000",
            ccy="VND",
            at="2026-04-05T01:00:00Z",
        ),
        _brk(
            "duplicate_across_files",
            "A",
            file="F9",
            settled="2026-04-11",
            file_gross="30000",
            ccy="VND",
            at="2026-04-11T01:00:00Z",
        ),  # after as_of: recon has not seen it
    ]
    with open(d / "recon_breaks.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(_BRK)
        w.writerows(breaks)
    return tmp_path / "settle"


RATES = {(date(2026, 4, 1), "USD"): Decimal("25000")}


def _by_ref(events):
    return {e.external_ref: e for e in events}


def test_statuses_follow_the_file_and_the_due_date(settle_dir):
    ev = _by_ref(expected_events(settle_dir, AS_OF, RATES))
    assert ev["A"].status == "matched"
    assert (ev["B"].status, ev["B"].diff_type, ev["B"].amount_diff_abs_vnd) == (
        "matched_with_diff",
        "amount",
        1000,
    )
    assert ev["C"].status == "missing_in_file"
    assert ev["D"].status == "pending"
    assert (ev["E"].status, ev["E"].due_date) == ("matched", date(2026, 4, 3))


def test_usd_converts_with_the_rate_of_the_event_date(settle_dir):
    assert _by_ref(expected_events(settle_dir, AS_OF, RATES))["U"].gross_vnd == 3_086_250


def test_missing_rate_raises(settle_dir):
    with pytest.raises(KeyError):
        expected_events(settle_dir, AS_OF, {})


def test_file_lines_after_as_of_are_left_out(settle_dir):
    lines = expected_file_lines(settle_dir, AS_OF, RATES)
    assert sorted((ln.status, ln.external_ref, ln.delivered_date_vn) for ln in lines) == [
        ("duplicate", "A", date(2026, 4, 5)),
        ("missing_internal", "X", date(2026, 4, 2)),
    ]


def test_kpis(settle_dir):
    events = expected_events(settle_dir, AS_OF, RATES)
    k = expected_kpis(events, expected_file_lines(settle_dir, AS_OF, RATES), AS_OF)
    assert k["recon_01"][(date(2026, 4, 2), "ibis", "settled")] == (1, 2, 100_000, 200_000)
    # C missing, E matched, U matched: due 04-03
    assert k["recon_01"][(date(2026, 4, 3), "ibis", "settled")] == (
        2,
        3,
        400_000 + 3_086_250,
        200_000 + 400_000 + 3_086_250,
    )
    assert all(key[0] < AS_OF for key in k["recon_01"])
    assert k["recon_02"] == {
        ("ibis", "missing_in_file"): 200_000,
        ("ibis", "amount"): 1000,
        ("ibis", "fee"): 0,
        ("ibis", "missing_internal"): 50_000,
        ("ibis", "duplicate"): 30_000,
    }
    # B: due 04-02, age 8; C: due 04-03, age 7; X: delivered 04-02, age 8; duplicate: 04-05, age 5
    assert k["recon_03"] == {
        ("ibis", "8-30"): (2, 1000 + 50_000),
        ("ibis", "3-7"): (2, 200_000 + 30_000),
    }
    assert k["recon_04"][(date(2026, 4, 3), "ibis", "missing_in_file")] == (1, 200_000)
    assert k["recon_04"][(date(2026, 4, 2), "ibis", "amount")] == (1, 1000)
    n, avg, days, commit, late = k["recon_05"][(date(2026, 3, 1), "ibis", "visa")]
    assert (n, avg, commit, late) == (1, 1.0, 2.0, 0.0)  # A only; B is not matched
    n, avg, _, commit, late = k["recon_05"][(date(2026, 4, 1), "ibis", "visa")]
    assert (n, late) == (2, 0.5)  # E settled 04-09 after its contract due 04-03; U on time


@pytest.mark.parametrize(
    ("days", "band"),
    [(0, "0-2"), (2, "0-2"), (3, "3-7"), (7, "3-7"), (8, "8-30"), (30, "8-30"), (31, ">30")],
)
def test_age_band_edges(days, band):
    assert age_band(days) == band


def test_to_vnd_rounds_half_up():
    rates = {(date(2026, 4, 1), "USD"): Decimal("25000.5")}
    assert to_vnd(1, "USD", date(2026, 4, 1), rates) == 250  # 250.005
    assert (
        to_vnd(2, "USD", date(2026, 4, 1), {(date(2026, 4, 1), "USD"): Decimal("25")}) == 1
    )  # 0.5 -> 1
    assert to_vnd(7, "VND", date(2026, 4, 1), {}) == 7


def test_load_rates_later_stamp_wins(tmp_path):
    d = tmp_path / "reference" / "fx_rate"
    d.mkdir(parents=True)
    head = "rate_date,base_currency,quote_currency,rate,source,data_origin\n"
    (d / "fx_rate_20260401.csv").write_text(head + "2026-04-01,USD,VND,25000,vcb,real\n")
    (d / "fx_rate_20260402.csv").write_text(head + "2026-04-01,USD,VND,25100,vcb,real\n")
    assert load_rates(tmp_path) == {(date(2026, 4, 1), "USD"): Decimal("25100")}


def test_load_rates_needs_a_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_rates(tmp_path)


def test_last_delivery_vn(tmp_path):
    (tmp_path / "settle").mkdir()
    (tmp_path / "settle" / "recon_meta.json").write_text(
        json.dumps({"schema_version": 1, "last_delivery_vn": "2026-04-10"})
    )
    assert last_delivery_vn(tmp_path) == AS_OF


def test_rollback_settled_refs_keeps_only_rollback_payments(tmp_path):
    with gzip.open(tmp_path / "orders_index.csv.gz", "wt", newline="") as fh:
        fh.write(
            "payment_id,hour_index,k,path\npay_rb,1,0,status_rollback\npay_ok,1,1,auto_success\n"
        )
    (tmp_path / "money_events").mkdir()
    head = "event_type,connector,external_ref,payment_id\n"
    rows = "settled,heron,ch_rb,pay_rb\nrefund,heron,re_rb,pay_rb\nsettled,heron,ch_ok,pay_ok\n"
    with gzip.open(tmp_path / "money_events" / "2026-04-06.csv.gz", "wt", newline="") as fh:
        fh.write(head + rows)
    assert rollback_settled_refs(tmp_path) == {("heron", "settled", "ch_rb")}
