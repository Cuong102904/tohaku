"""Minimal fraud ground truth and fraud report files (spec 2026-12-10 Lát A §3.5)."""
from __future__ import annotations

import csv
import io
from datetime import UTC, date, datetime, timedelta

import numpy as np

from tohaku_sim.config import FraudCfg, load_config
from tohaku_sim.settle.fraud import (
    BAD_ROW_COUNT,
    HEADER,
    Payment,
    build_fraud_files,
    collect_payments,
    fraud_file_events,
    label_all,
    label_payment,
    render_file,
    report_without_dispute_share,
)
from tohaku_sim.writers.answers import write_fraud_answers
from tohaku_sim.writers.fraud_report import write_fraud_files

SEED = 42
CFG = FraudCfg()


def _row(event_type: str, pid: str, at: datetime, *, fraud: bool = False, amount: int = 100_000) -> dict:
    return {
        "event_type": event_type, "payment_id": pid, "merchant_id": "mer_1", "connector": "ibis",
        "parent_ref": f"ctx_{pid}", "card_network": "Visa", "currency": "VND", "amount_minor": str(amount),
        "event_at_utc": at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "is_fraud_reason": "true" if fraud else "false",
    }


def _payment(pid: str, *, opened: date | None = None, fraud: bool = False, capture: date = date(2026, 3, 1)) -> Payment:
    return Payment(pid, "mer_1", "ibis", f"ctx_{pid}", "Visa", "VND", 100_000, capture, opened, fraud)


def test_collect_payments_sums_captures_and_keeps_first_dispute() -> None:
    t = datetime(2026, 3, 1, 3, tzinfo=UTC)
    rows = [
        _row("settled", "p1", t), _row("settled", "p1", t + timedelta(days=1), amount=50_000),
        _row("dispute_opened", "p1", t + timedelta(days=40)),
        _row("dispute_opened", "p1", t + timedelta(days=30), fraud=True),
        _row("dispute_opened", "p_unsettled", t, fraud=True),
    ]
    (p,) = collect_payments(rows)
    assert (p.payment_id, p.amount_minor, p.capture_date) == ("p1", 150_000, date(2026, 3, 1))
    assert p.dispute_open_date == date(2026, 3, 31) and p.fraud_dispute


def test_fraud_set_is_fraud_disputes_plus_undisputed_sample() -> None:
    cfg = FraudCfg(p_nd=1.0, disputed_report_share=1.0)
    assert label_payment(_payment("a", opened=date(2026, 5, 1), fraud=True), cfg, SEED) is not None
    assert label_payment(_payment("b", opened=date(2026, 5, 1), fraud=False), cfg, SEED) is None  # non-fraud dispute
    assert label_payment(_payment("c"), cfg, SEED) is not None  # F_nd with p_nd = 1
    assert label_payment(_payment("c"), FraudCfg(p_nd=0.0), SEED) is None


def test_label_is_keyed_by_payment_not_by_window() -> None:
    pays = [_payment(f"pay_{i}") for i in range(3000)]
    cfg = FraudCfg(p_nd=0.05)
    full = {lab.payment.payment_id: lab for lab in label_all(pays, cfg, SEED)}
    half = {lab.payment.payment_id: lab for lab in label_all(pays[1000:2000], cfg, SEED)}
    assert half and all(full[pid] == lab for pid, lab in half.items())
    assert {p for p in full if 1000 <= int(p[4:]) < 2000} == set(half)


def test_report_date_window_and_before_dispute() -> None:
    cfg = FraudCfg(p_nd=1.0, disputed_report_share=1.0)
    for i in range(500):
        lab = label_payment(_payment(f"n{i}"), cfg, SEED)
        assert 5 <= (lab.report_date - lab.payment.capture_date).days <= 60
        opened = date(2026, 3, 1) + timedelta(days=15 + i % 40)
        lab = label_payment(_payment(f"d{i}", opened=opened, fraud=True), cfg, SEED)
        assert 5 <= (lab.report_date - lab.payment.capture_date).days and lab.report_date < opened
    lab = label_payment(_payment("early", opened=date(2026, 3, 5), fraud=True), cfg, SEED)
    assert not lab.has_report and lab.note == "dispute_before_report_window"


def test_share_of_reports_without_dispute_on_six_months() -> None:
    """Population drawn with the dispute rates of the default config (about 6 months of Ibis volume)."""
    cfg = load_config()
    rng = np.random.default_rng(7)
    n = 550_000
    r_d = cfg.disputes.rate
    r_fd = r_d * (1 - cfg.disputes.double_charge_dispute_share) * 0.35
    u = rng.random(n)
    pays = [
        _payment(f"pay_{i}", opened=date(2026, 6, 1) if u[i] < r_d else None, fraud=bool(u[i] < r_fd))
        for i in range(n)
    ]
    labels = label_all(pays, cfg.fraud, SEED)
    share = report_without_dispute_share(labels)
    assert 0.25 <= share <= 0.35, share


def test_files_faults_and_answers(tmp_path) -> None:
    labels = label_all([_payment(f"pay_{i}", capture=date(2026, 3, 1) + timedelta(days=i % 30)) for i in range(400)],
                       FraudCfg(p_nd=0.25), SEED)
    files = build_fraud_files(labels, SEED)
    kinds = [f.kind for f in files]
    assert kinds.count("resend") == 1 and kinds.count("late") == 1
    assert sum(f.bad_rows for f in files if f.kind != "resend") == BAD_ROW_COUNT
    resend = next(f for f in files if f.kind == "resend")
    original = next(f for f in files if f.file_name == resend.file_name and f.kind != "resend")
    assert render_file(resend) == render_file(original)
    late = next(f for f in files if f.kind == "late")
    assert late.delivered_at.date() == late.report_date + timedelta(days=2)
    days = sorted({f.report_date for f in files})
    assert days == [days[0] + timedelta(days=i) for i in range(len(days))]  # one file per calendar day

    events = fraud_file_events(files)
    assert ("duplicate" in {e[2] for e in events}) and sum(e[3] for e in events) == BAD_ROW_COUNT

    write_fraud_files(tmp_path / "landing", files, all_deliveries=True)
    on_disk = sorted((tmp_path / "landing" / "fraud_reports").rglob("*.csv"))
    assert len(on_disk) == len(files)
    header = next(csv.reader(io.StringIO(on_disk[0].read_text())))
    assert tuple(header) == HEADER

    out = write_fraud_answers(tmp_path / "answers", labels, files)
    with open(out / "fraud_reports_expected.csv", newline="") as f:
        expected = list(csv.DictReader(f))
    assert len(expected) == sum(lab.has_report for lab in labels)
    assert not any(r["report_id"].startswith("frr_bad") for r in expected)
    with open(out / "file_events.csv", newline="") as f:
        assert {r["kind"] for r in csv.DictReader(f)} >= {"normal", "resend", "late"}


def test_same_seed_same_files() -> None:
    pays = [_payment(f"pay_{i}") for i in range(300)]
    a = build_fraud_files(label_all(pays, FraudCfg(p_nd=0.2), SEED), SEED)
    b = build_fraud_files(label_all(pays, FraudCfg(p_nd=0.2), SEED), SEED)
    assert [render_file(f) for f in a] == [render_file(f) for f in b]
