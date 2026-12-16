from __future__ import annotations

import csv
from dataclasses import replace
from datetime import UTC, date, datetime
from types import SimpleNamespace

import numpy as np

from tests.conftest import SEED
from tohaku_sim.behavior.post_capture import schedule_dispute_events
from tohaku_sim.clock import vn_datetime
from tohaku_sim.ledger.events import Event
from tohaku_sim.settle.faults import FileSpec
from tohaku_sim.settle.heron import HeronFileSpec, write_heron_answers
from tohaku_sim.settle.kestrel import KestrelFiles, write_kestrel_answers
from tohaku_sim.writers.disp_answers import (
    DispCounter,
    append_chargeback_fees,
    chargeback_fees,
)
from tohaku_sim.writers.heron_itemized import HeronLine
from tohaku_sim.writers.ibis_stl import StlLine
from tohaku_sim.writers.kestrel_sdr import KestrelLine

T0 = datetime(2026, 1, 5, 3, tzinfo=UTC)
DAY = date(2026, 1, 7)


def _rows(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_refund_versions_merge_updates(tmp_path):
    key = {"merchant_id": "m1", "refund_id": "ref_1"}
    c = DispCounter()
    c.add(
        Event(
            T0,
            "insert",
            "refund",
            key,
            {
                "payment_id": "pay_1",
                "attempt_id": "att_1",
                "connector": "ibis",
                "merchant_connector_id": "mca_1",
                "currency": "VND",
                "refund_amount": 500,
                "refund_status": "pending",
                "refund_reason": "duplicate",
            },
        )
    )
    c.add(Event(T0.replace(hour=5), "update", "refund", key, {"refund_status": "success"}))
    c.write(tmp_path)
    rows = _rows(tmp_path / "disp_refund_versions.csv")
    assert [r["refund_status"] for r in rows] == ["pending", "success"]
    assert rows[1]["refund_amount"] == rows[0]["refund_amount"] == "500"
    assert rows[1]["at_utc"] == "2026-01-05T05:00:00Z"


def test_ignores_other_tables(tmp_path):
    c = DispCounter()
    c.add(
        Event(
            T0,
            "insert",
            "payment_attempt",
            {"attempt_id": "a", "merchant_id": "m"},
            {"status": "charged"},
        )
    )
    c.write(tmp_path)
    assert _rows(tmp_path / "disp_refund_versions.csv") == []
    assert _rows(tmp_path / "disp_dispute_versions.csv") == []


def test_dispute_pre_dispute_resets_challenge(cfg, merchants, tmp_path):
    dcfg = cfg.disputes.model_copy(
        update={"pre_dispute_share": 1.0, "pre_dispute_escalate_share": 1.0}
    )
    cfg = cfg.model_copy(update={"disputes": dcfg})
    merchant = merchants[0]
    events, _ = schedule_dispute_events(
        cfg,
        np.random.default_rng(SEED),
        merchant=merchant,
        payment_id="pay_1",
        attempt_id="att_1",
        connector="ibis",
        mca_id="mca_1",
        currency="VND",
        dispute_amount=1000,
        captured_at=vn_datetime(date(2026, 1, 5), 12),
        card=SimpleNamespace(fingerprint_id="fp_1"),
    )
    c = DispCounter()
    for ev in events:
        c.add(ev)
    c.write(tmp_path)
    rows = _rows(tmp_path / "disp_dispute_versions.csv")
    assert rows[0]["dispute_stage"] == "pre_dispute"
    assert rows[0]["challenge_required_by_utc"] == ""
    disputed = [r for r in rows if r["dispute_stage"] == "dispute"]
    assert disputed and disputed[0]["challenge_required_by_utc"] not in (
        "",
        rows[0]["challenge_required_by_utc"],
    )


def _kept_ids(answers_dir):
    return {
        r["connector_dispute_id"]: r
        for r in _rows(answers_dir / "settle" / "disp_chargeback_fee_expected.csv")
    }


def _stl(ref, fee):
    return StlLine(ref, "chargeback_fee", T0, T0, "DR", 0, "VND", fee)


def _kes(ref, fee):
    return KestrelLine("chargeback_fee", ref, T0, "DR", 0, "VND", -fee, fee_markup=fee)


def _her(ref, fee):
    return HeronLine(f"txn_{ref}", "po", ref, "ch", "fee", 0, fee, "VND", T0, DAY)


def test_fee_answer_skips_dropped_line_ibis(tmp_path):
    # the fault dropped cdsp_2 from the delivered file: only cdsp_1 remains
    specs = [FileSpec(DAY, 1, [_stl("cdsp_1", 150)], T0)]
    append_chargeback_fees(tmp_path, "ibis", chargeback_fees("ibis", specs))
    got = _kept_ids(tmp_path)
    assert set(got) == {"cdsp_1"} and got["cdsp_1"]["fee_minor"] == "150"
    assert got["cdsp_1"]["settlement_date"] == "2026-01-07"


def test_fee_answer_skips_dropped_line_kestrel(tmp_path):
    files = KestrelFiles([FileSpec(DAY, 1, [_kes("cdsp_1", 90)], T0)], [], [], frozenset(), [], [])
    write_kestrel_answers(tmp_path, [], files)
    got = _kept_ids(tmp_path)
    assert set(got) == {"cdsp_1"} and got["cdsp_1"]["fee_minor"] == "90"


def test_fee_answer_skips_dropped_line_heron(tmp_path):
    from tohaku_sim.settle.heron import HeronFileSpec

    specs = [HeronFileSpec(DAY, 1, 1, [_her("cdsp_1", 70)], T0)]
    write_heron_answers(tmp_path, [], specs, [], [])
    got = _kept_ids(tmp_path)
    assert set(got) == {"cdsp_1"} and got["cdsp_1"]["fee_minor"] == "70"


def test_fee_rerun_of_one_connector_is_idempotent(tmp_path):
    append_chargeback_fees(tmp_path, "ibis", [("cdsp_1", 1, "VND", DAY, T0, "a|1|5")])
    append_chargeback_fees(tmp_path, "heron", [("cdsp_2", 2, "VND", DAY, T0, "txn_2")])
    append_chargeback_fees(tmp_path, "ibis", [("cdsp_1", 1, "VND", DAY, T0, "a|1|5")])
    path = tmp_path / "settle" / "disp_chargeback_fee_expected.csv"
    assert [(r["connector_dispute_id"], r["line_id"]) for r in _rows(path)] == [
        ("cdsp_2", "txn_2"),
        ("cdsp_1", "a|1|5"),
    ]


def test_fee_answer_keeps_every_delivery_with_line_identity(tmp_path):
    # a resend of the same Ibis file: both deliveries kept, same line identity, distinct delivery times
    later = datetime(2026, 1, 8, 3, tzinfo=UTC)
    lines = [_stl("x", 0), _stl("cdsp_1", 150)]
    specs = [FileSpec(DAY, 1, lines, T0), FileSpec(DAY, 1, lines, later, kind="resend")]
    append_chargeback_fees(tmp_path, "ibis", chargeback_fees("ibis", specs))
    got = [
        (r["line_id"], r["delivered_at_utc"])
        for r in _rows(tmp_path / "settle" / "disp_chargeback_fee_expected.csv")
        if r["connector_dispute_id"] == "cdsp_1"
    ]
    assert got == [
        ("20260107|1|6", "2026-01-05T03:00:00Z"),
        ("20260107|1|6", "2026-01-08T03:00:00Z"),
    ]
    kes = chargeback_fees(
        "kestrel", [FileSpec(DAY, 2, [replace(_kes("cdsp_1", 9), batch_number=4)], T0)]
    )
    assert kes[0][5] == "4|2|2"
    her = chargeback_fees("heron", [HeronFileSpec(DAY, 1, 1, [_her("cdsp_1", 7)], T0)])
    assert her[0][5] == "txn_cdsp_1"


def test_fee_answer_ignores_lines_past_truncate_after(tmp_path):
    spec = FileSpec(
        DAY, 1, [_stl("cdsp_1", 1), _stl("cdsp_2", 2), _stl("cdsp_3", 3)], T0, truncate_after=2
    )
    assert [f[0] for f in chargeback_fees("ibis", [spec])] == ["cdsp_1", "cdsp_2"]
    spec = FileSpec(DAY, 1, [_kes("cdsp_1", 1), _kes("cdsp_2", 2)], T0, truncate_after=1)
    assert [f[0] for f in chargeback_fees("kestrel", [spec])] == ["cdsp_1"]


def test_fee_answer_matches_rendered_files_through_real_faults():
    """Real fault injection (drops, truncation, resends): the answer is exactly what the files carry."""
    from tests.unit.test_settle_faults import _make_planned
    from tohaku_sim.settle.faults import build_files
    from tohaku_sim.writers.ibis_stl import render_stl

    planned = _make_planned(4000)
    all_fees = {p.external_ref for p in planned if p.event_type == "chargeback_fee"}
    missing_somewhere = False
    for seed in range(5):
        specs, _, _ = build_files(planned, np.random.default_rng(seed))
        in_files = set()
        for s in specs:
            text = render_stl(s.settlement_date, s.part, s.lines, truncate_after=s.truncate_after)
            for row in csv.reader(text.decode().splitlines()):
                if len(row) > 5 and row[0] == "SB" and row[5] == "I0004":
                    in_files.add(row[1])
        got = {f[0] for f in chargeback_fees("ibis", specs)}
        assert got == in_files
        missing_somewhere |= got != all_fees
    assert missing_somewhere
