"""Money event ledger rules (spec 2026-12-10 Lát A §3.1)."""
from __future__ import annotations

import gzip
from datetime import date, datetime, timedelta

import pytest

from tohaku_sim.clock import VN_TZ
from tohaku_sim.ledger.events import Event
from tohaku_sim.ledger.money_events import (
    COLUMNS,
    LedgerInvariantError,
    LedgerVersionError,
    LedgerWriter,
    MoneyLedger,
    read_days,
    render_day,
)

T0 = datetime(2026, 3, 2, 10, 0, tzinfo=VN_TZ)
M = "mer_1"
SANDBOX_MCA = "mca_sandbox_ibis_01"


def _attempt(aid: str, *, capture_method: str = "automatic", mca: str = "mca_1", connector: str = "ibis",
             amount: int = 100_000, currency: str = "VND", pid: str = "pay_1", at: datetime = T0) -> Event:
    return Event(at, "insert", "payment_attempt", {"attempt_id": aid, "merchant_id": M}, {
        "payment_id": pid, "status": "started", "amount": amount, "currency": currency,
        "connector": connector, "merchant_connector_id": mca, "payment_method_type": "credit",
        "card_network": "Visa", "capture_method": capture_method,
        "payment_method_data": {"card": {"card_issuing_country_code": "VN", "last4": "4242"}},
    })


def _set(aid: str, at: datetime, status: str, **extra) -> Event:
    return Event(at, "update", "payment_attempt", {"attempt_id": aid, "merchant_id": M},
                 {"status": status, **extra, "modified_at": at})


def _run(events: list[Event], sandbox: tuple[str, ...] = (SANDBOX_MCA,)):
    ledger = MoneyLedger(sandbox)
    for ev in events:
        ledger.add(ev)
    return ledger.take_all()


def test_automatic_attempt_settles_once_at_first_charged():
    t1, t2, t3 = (T0 + timedelta(minutes=m) for m in (1, 5, 9))
    rows = _run([
        _attempt("a1"),
        _set("a1", t1, "charged", connector_transaction_id="txn_1"),
        _set("a1", t2, "authorized"),          # heron-style status regression
        _set("a1", t3, "charged"),
    ])
    assert [(r.event_type, r.external_ref, r.parent_ref, r.amount_minor, r.event_at) for r in rows] == [
        ("settled", "txn_1", "txn_1", 100_000, t1)
    ]
    assert rows[0].authorized_at == t1
    assert rows[0].issuer_country == "VN"


def test_manual_multiple_settles_per_capture_keyed_by_capture_id():
    t = [T0 + timedelta(minutes=m) for m in range(10)]
    events = [_attempt("a1", capture_method="manual_multiple"),
              _set("a1", t[1], "authorized", connector_transaction_id="txn_1")]
    for seq, amt in enumerate((30_000, 30_000, 40_000), start=1):
        key = {"capture_id": f"cap_{seq}"}
        events.append(Event(t[1 + seq], "insert", "captures", key, {
            "merchant_id": M, "authorized_attempt_id": "a1", "amount": amt, "currency": "VND",
            "status": "started"}))
        events.append(Event(t[1 + seq], "update", "captures", key,
                            {"status": "charged", "connector_capture_id": f"txn_1_c{seq}"}))
    events.append(_set("a1", t[5], "charged"))
    rows = _run(events)
    assert [(r.event_type, r.external_ref, r.parent_ref, r.amount_minor) for r in rows] == [
        ("settled", "txn_1_c1", "txn_1", 30_000),
        ("settled", "txn_1_c2", "txn_1", 30_000),
        ("settled", "txn_1_c3", "txn_1", 40_000),
    ]
    assert all(r.authorized_at == t[1] for r in rows)


def test_manual_multiple_charged_without_captures_is_an_invariant_error():
    with pytest.raises(LedgerInvariantError):
        _run([_attempt("a1", capture_method="manual_multiple"),
              _set("a1", T0, "authorized", connector_transaction_id="txn_1"),
              _set("a1", T0 + timedelta(minutes=1), "charged")])


def _refund(rid: str, at: datetime, amount: int) -> Event:
    return Event(at, "insert", "refund", {"merchant_id": M, "refund_id": rid},
                 {"attempt_id": "a1", "refund_amount": amount, "currency": "VND", "refund_status": "pending"})


def _refund_set(rid: str, at: datetime, status: str, **extra) -> Event:
    return Event(at, "update", "refund", {"merchant_id": M, "refund_id": rid}, {"refund_status": status, **extra})


def test_failed_refund_is_skipped_and_successful_refund_is_negative():
    d = [T0 + timedelta(days=n) for n in range(8)]
    rows = _run([
        _attempt("a1"), _set("a1", T0, "charged", connector_transaction_id="txn_1"),
        _refund("r1", d[1], 20_000), _refund_set("r1", d[3], "failure"),
        _refund("r2", d[4], 15_000), _refund_set("r2", d[6], "success", connector_refund_id="txn_1_r000002"),
    ])
    assert [(r.event_type, r.external_ref, r.parent_ref, r.amount_minor, r.event_at) for r in rows[1:]] == [
        ("refund", "txn_1_r000002", "txn_1", -15_000, d[6])
    ]


def _dispute(at: datetime, stage: str, reason: str = "IB_FRAUD_01") -> Event:
    return Event(at, "insert", "dispute", {"dispute_id": "dsp_1"}, {
        "attempt_id": "a1", "merchant_id": M, "dispute_amount": 100_000, "currency": "VND",
        "dispute_stage": stage, "dispute_status": "dispute_opened", "connector": "ibis",
        "connector_reason_code": reason, "connector_dispute_id": "cdsp_dsp_1"})


def _dispute_set(at: datetime, **values) -> Event:
    return Event(at, "update", "dispute", {"dispute_id": "dsp_1"}, values)


def test_dispute_lifecycle_emits_each_money_event_once():
    d = [T0 + timedelta(days=n) for n in range(40)]
    rows = _run([
        _attempt("a1"), _set("a1", T0, "charged", connector_transaction_id="txn_1"),
        _dispute(d[10], "pre_dispute"),
        _dispute_set(d[15], dispute_stage="dispute"),
        _dispute_set(d[16], dispute_stage="dispute", connector_updated_at=d[16]),   # repeated version
        _dispute_set(d[20], dispute_status="dispute_challenged"),
        _dispute_set(d[30], dispute_status="dispute_won"),
        _dispute_set(d[31], dispute_status="dispute_won"),
    ])
    got = [(r.event_type, r.external_ref, r.amount_minor, r.event_at, r.is_fraud_reason) for r in rows[1:]]
    assert got == [
        ("dispute_opened", "cdsp_dsp_1", 0, d[10], True),
        ("chargeback", "cdsp_dsp_1", -100_000, d[15], True),
        ("chargeback_fee", "cdsp_dsp_1", 0, d[15], True),
        ("chargeback_reversal", "cdsp_dsp_1", 100_000, d[30], True),
    ]


def test_dispute_opened_directly_at_stage_dispute_charges_back_on_insert():
    rows = _run([_attempt("a1"), _set("a1", T0, "charged", connector_transaction_id="txn_1"),
                 _dispute(T0 + timedelta(days=5), "dispute", reason="IB_NR_02")])
    assert [(r.event_type, r.is_fraud_reason) for r in rows[1:]] == [
        ("dispute_opened", False), ("chargeback", False), ("chargeback_fee", False)]


def test_sandbox_attempts_produce_no_rows():
    rows = _run([
        _attempt("a1", mca=SANDBOX_MCA), _set("a1", T0, "charged", connector_transaction_id="txn_1"),
        _refund("r1", T0 + timedelta(days=1), 1), _refund_set("r1", T0 + timedelta(days=2), "success",
                                                              connector_refund_id="txn_1_r1"),
        _dispute(T0 + timedelta(days=3), "dispute"),
    ])
    assert rows == []


def test_writer_writes_one_deterministic_file_per_vn_day(tmp_path):
    day = T0.date()
    writer = LedgerWriter(tmp_path, ())
    for ev in (_attempt("a1"), _set("a1", T0, "charged", connector_transaction_id="txn_1")):
        writer.on_event(ev)
    writer.on_day_done(day)
    path = tmp_path / "money_events" / f"{day}.csv.gz"
    first = path.read_bytes()
    assert gzip.decompress(first).decode().splitlines()[0] == ",".join(COLUMNS)
    rows = list(read_days(tmp_path))
    assert [(r["event_type"], r["external_ref"], r["event_at_utc"]) for r in rows] == [
        ("settled", "txn_1", "2026-03-02T03:00:00.000000Z")]
    again = LedgerWriter(tmp_path, ())
    for ev in (_attempt("a1"), _set("a1", T0, "charged", connector_transaction_id="txn_1")):
        again.on_event(ev)
    again.on_day_done(day)
    assert path.read_bytes() == first


def test_reader_fails_fast_on_another_schema_version(tmp_path):
    folder = tmp_path / "money_events"
    folder.mkdir()
    data = gzip.decompress(render_day([])).decode() + "1," + ",".join([""] * (len(COLUMNS) - 1)) + "\n"
    (folder / "2026-03-02.csv.gz").write_bytes(gzip.compress(data.encode()))
    with pytest.raises(LedgerVersionError, match="schema_version '1'"):
        list(read_days(tmp_path))


def test_reader_filters_by_day(tmp_path):
    for n in range(3):
        LedgerWriter(tmp_path, ()).on_day_done(date(2026, 3, 1 + n))
    assert sorted(p.name for p in (tmp_path / "money_events").iterdir()) == [
        "2026-03-01.csv.gz", "2026-03-02.csv.gz", "2026-03-03.csv.gz"]
    assert list(read_days(tmp_path, date(2026, 3, 2), date(2026, 3, 3))) == []
