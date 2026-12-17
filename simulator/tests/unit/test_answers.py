import csv
import gzip
import json
from datetime import date

import pytest

from tests.conftest import SEED
from tohaku_sim.clock import vn_datetime
from tohaku_sim.engine import RunStats, run_backfill
from tohaku_sim.ledger.events import Event
from tohaku_sim.writers.answers import (
    EventCounter,
    OrdersIndex,
    count_events,
    read_run_identity,
    write_answers,
    write_run_identity,
)


class _NullSink:
    def write(self, event):
        pass

    def flush(self):
        pass


def test_write_answers(tmp_path, cfg, card_world):
    stats = RunStats(
        expected_orders=2990.5,
        orders=3001,
        captures=12,
        refunds=45,
        disputes=5,
        double_charges=2,
        blocklist_added=3,
        approve_p_sum={"kestrel": 8.6},
        approve_n={"kestrel": 10},
        paths={"zombie_auth": 2, "success_3ds": 5},
        demo={
            "zombie_auth": {"payment_id": "pay_z", "created_at": "2025-10-14T08:00:00+07:00", "merchant_id": "m_01"},
            "success_3ds": {"payment_id": "pay_s", "created_at": "2025-10-14T07:00:00+07:00", "merchant_id": "m_02"},
        },
    )
    write_answers(tmp_path, cfg, SEED, date(2025, 10, 14), date(2025, 10, 15), stats, card_world)

    with open(tmp_path / "run_info.csv", encoding="utf-8") as f:
        (row,) = list(csv.DictReader(f))
    assert row["seed"] == "42"
    assert row["config_hash"] == cfg.config_hash()
    assert row["generator_version"] == "0.1.0"
    assert (row["run_from"], row["run_to_exclusive"]) == ("2025-10-14", "2025-10-15")

    expected = json.loads((tmp_path / "expected_stats.json").read_text(encoding="utf-8"))
    assert expected["orders"] == 3001
    assert expected["captures"] == 12
    assert expected["refunds"] == 45
    assert expected["disputes"] == 5
    assert expected["double_charges"] == 2
    assert expected["blocklist_added"] == 3
    assert expected["expected_approve_rate"]["kestrel"] == pytest.approx(0.86)
    assert expected["paths"] == {"zombie_auth": 2, "success_3ds": 5}

    with open(tmp_path / "bins.csv", encoding="utf-8") as f:
        assert {r["bin"] for r in csv.DictReader(f)} == {b.bin for b in card_world.bins}

    with open(tmp_path / "demo_orders.csv", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert [(r["path"], r["payment_id"]) for r in rows] == [("success_3ds", "pay_s"), ("zombie_auth", "pay_z")]


def test_orders_index_lists_every_order(tmp_path, cfg):
    with OrdersIndex(tmp_path) as index:
        stats = run_backfill(cfg, SEED, date(2025, 10, 14), date(2025, 10, 15), _NullSink(), on_order=index.add)
    with gzip.open(tmp_path / OrdersIndex.FILE, "rt", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == stats.orders
    assert len({r["payment_id"] for r in rows}) == stats.orders
    assert set(rows[0]) == {"payment_id", "hour_index", "k", "path"}


def test_event_counts_roundtrip(tmp_path):
    c = EventCounter()
    c.add(Event(vn_datetime(date(2025, 11, 1), 1), "insert", "payment_attempt", {}, {}))
    c.add(Event(vn_datetime(date(2025, 11, 1), 2), "update", "payment_attempt", {}, {}))
    c.add(Event(vn_datetime(date(2025, 10, 31), 23), "insert", "payment_intent", {}, {}))
    c.write(tmp_path)
    assert count_events(tmp_path, date(2025, 11, 1), date(2025, 11, 2)) == {
        "public.payment_attempt": {"c": 1, "u": 1}, "public.payment_intent": {"c": 0, "u": 0}}
    assert count_events(tmp_path, date(2025, 10, 31), date(2025, 11, 2)) == {
        "public.payment_attempt": {"c": 1, "u": 1}, "public.payment_intent": {"c": 1, "u": 0}}


def test_run_identity_roundtrip(tmp_path):
    assert read_run_identity(tmp_path) is None
    write_run_identity(tmp_path, 42, "abc", date(2025, 10, 13))
    assert read_run_identity(tmp_path) == {"seed": 42, "config_hash": "abc", "run_from": "2025-10-13"}


def test_write_heron_answers_into_its_own_folder(tmp_path):
    from tests.unit.test_heron_itemized import _build
    from tohaku_sim.settle.heron import write_heron_answers

    planned, specs, breaks, events = _build()
    out = write_heron_answers(tmp_path, planned, specs, breaks, events)
    assert out == tmp_path / "settle" / "heron"
    assert {p.name for p in out.iterdir()} == {
        "recon_breaks.csv",
        "file_events.csv",
        "settlement_expected.csv.gz",
        "scenarios.csv",
        "fee_expected.csv",
    }
    assert not (tmp_path / "settle" / "heron.tmp").exists()
    with gzip.open(out / "settlement_expected.csv.gz", "rt", encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == len(planned) and {r["schema_version"] for r in rows} == {"2"}
    assert {r["event_type"] for r in rows} <= {"settled", "refund", "chargeback", "chargeback_fee", "chargeback_reversal"}
    assert any(r["file_name"].startswith("payout_reconciliation_itemized_") for r in rows)
    with open(out / "recon_breaks.csv", newline="", encoding="utf-8") as f:
        assert {r["connector"] for r in csv.DictReader(f)} == {"heron"}
