"""Answer columns the recon marts are checked with (spec 2026-12-13-recon-analytics §6)."""
from __future__ import annotations

import csv
import gzip
import json
from datetime import UTC, date, datetime

import numpy as np
import pytest

from tests.unit.test_settle_faults import _make_planned
from tohaku_sim.settle.faults import apply_d3, build_files
from tohaku_sim.writers.answers import write_recon_meta, write_settle_answers
from tohaku_sim.writers.ibis_stl import stl_file_name


def _write(tmp_path):
    planned = _make_planned(2000)
    specs, breaks, file_events = build_files(planned, np.random.default_rng(42))
    write_settle_answers(tmp_path, breaks, file_events, specs, planned)
    return planned, specs, breaks


def _expected_rows(tmp_path) -> list[dict[str, str]]:
    with gzip.open(tmp_path / "settle" / "ibis" / "settlement_expected.csv.gz", "rt", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_settlement_expected_has_settlement_date_and_card_network(tmp_path) -> None:
    planned, specs, _ = _write(tmp_path)
    rows = _expected_rows(tmp_path)
    date_of_file = {stl_file_name(s.settlement_date, s.part): s.settlement_date.isoformat() for s in specs}
    by_key = {(p.event_type, p.external_ref): p for p in planned}
    with_file = [r for r in rows if r["file_name"]]
    without_file = [r for r in rows if not r["file_name"]]
    assert with_file and without_file
    for r in with_file:
        assert r["settlement_date"] == date_of_file[r["file_name"]]
    assert all(r["settlement_date"] == "" for r in without_file)
    for r in rows:
        assert r["card_network"] == (by_key[(r["event_type"], r["external_ref"])].event.card_network or "")
        # No D3 here: the contract due date is the due date.
        assert r["contract_due_date"] == r["due_date"]


def test_recon_breaks_have_currency_and_delivered_at(tmp_path) -> None:
    planned, _, _ = _write(tmp_path)
    currency_of = {p.external_ref: p.currency for p in planned}
    with open(tmp_path / "settle" / "ibis" / "recon_breaks.csv", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    kinds = {r["break_type"] for r in rows}
    assert {"missing_in_file", "duplicate_in_file", "missing_internal"} <= kinds
    for r in rows:
        if r["break_type"] == "missing_in_file":
            assert r["currency"] == "" and r["delivered_at_utc"] == ""
        else:
            # missing_internal refs are not in planned; their file lines are VND or USD.
            assert r["currency"] == currency_of.get(r["external_ref"], r["currency"]) and r["currency"] in {"VND", "USD"}, r
            assert r["delivered_at_utc"].endswith("Z"), r


def test_d3_keeps_the_contract_due_date() -> None:
    planned = _make_planned(2000, start_day=date(2026, 8, 3))
    moved, late = apply_d3(planned, np.random.default_rng(7))
    assert late
    for i in late:
        assert moved[i].contract_due_date == planned[i].due_date
        assert moved[i].due_date > planned[i].due_date
    assert all(moved[i].contract_due_date is None for i in range(len(moved)) if i not in late)


def test_d3_rows_write_the_contract_due_date(tmp_path) -> None:
    planned = _make_planned(2000, start_day=date(2026, 8, 3))
    moved, late = apply_d3(planned, np.random.default_rng(7))
    specs, breaks, file_events = build_files(moved, np.random.default_rng(42))
    write_settle_answers(tmp_path, breaks, file_events, specs, moved, d3_late=sorted(late))
    rows = {(r["event_type"], r["external_ref"]): r for r in _expected_rows(tmp_path)}
    for i in late:
        r = rows[(moved[i].event_type, moved[i].external_ref)]
        assert r["contract_due_date"] == planned[i].due_date.isoformat()
        assert r["due_date"] == moved[i].due_date.isoformat()


def test_recon_meta_is_the_last_delivery_vn_date(tmp_path) -> None:
    out = write_recon_meta(
        tmp_path, [datetime(2026, 4, 2, 3, tzinfo=UTC), datetime(2026, 4, 9, 18, 30, tzinfo=UTC)]
    )
    assert json.loads(out.read_text()) == {"schema_version": 1, "last_delivery_vn": "2026-04-10"}


def test_recon_meta_needs_a_delivery(tmp_path) -> None:
    with pytest.raises(ValueError):
        write_recon_meta(tmp_path, [])
