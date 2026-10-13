from datetime import date

import pytest

from tests.conftest import SEED
from tohaku_sim.clock import vn_datetime
from tohaku_sim.engine import run_backfill


class ListSink:
    def __init__(self):
        self.events = []
        self.flushed = 0

    def write(self, event):
        self.events.append(event)

    def flush(self):
        self.flushed += 1


def _run(cfg, start, end, **kwargs):
    sink = ListSink()
    stats = run_backfill(cfg, SEED, start, end, sink, **kwargs)
    return sink, stats


@pytest.fixture(scope="module")
def one_day(cfg):
    return _run(cfg, date(2025, 10, 14), date(2025, 10, 15))


def test_run_is_deterministic(cfg, one_day):
    again, _ = _run(cfg, date(2025, 10, 14), date(2025, 10, 15))
    assert again.events == one_day[0].events


def test_events_are_ordered_and_inside_the_window(one_day):
    sink, _ = one_day
    times = [e.at for e in sink.events]
    assert times == sorted(times)
    assert vn_datetime(date(2025, 10, 14)) <= times[0]
    assert times[-1] < vn_datetime(date(2025, 10, 15))
    assert sink.flushed == 1


def test_stats_count_orders(one_day):
    sink, stats = one_day
    inserts = sum(1 for e in sink.events if e.op == "insert" and e.table == "payment_intent")
    assert stats.orders == inserts
    assert stats.orders == pytest.approx(stats.expected_orders, rel=0.10)
    assert set(stats.expected_approve_rate()) == {"kestrel", "heron", "ibis"}


def test_sub_window_reproduces_the_same_orders(cfg):
    full, _ = _run(cfg, date(2025, 10, 13), date(2025, 10, 15))
    part, _ = _run(cfg, date(2025, 10, 14), date(2025, 10, 15))
    cut = vn_datetime(date(2025, 10, 14))
    owner = {e.key["attempt_id"]: e.values["payment_id"]
             for e in full.events if e.table == "payment_attempt" and e.op == "insert"}

    def pid(e):
        return e.key["payment_id"] if e.table == "payment_intent" else owner[e.key["attempt_id"]]

    pids = {e.key["payment_id"] for e in full.events
            if e.op == "insert" and e.table == "payment_intent" and e.at >= cut}
    assert [e for e in full.events if pid(e) in pids] == part.events


@pytest.mark.parametrize(
    ("start", "end"),
    [
        (date(2025, 9, 30), date(2025, 10, 2)),
        (date(2026, 9, 30), date(2026, 10, 2)),
        (date(2025, 10, 5), date(2025, 10, 5)),
    ],
)
def test_rejects_windows_outside_config(cfg, start, end):
    with pytest.raises(ValueError, match="run window"):
        run_backfill(cfg, SEED, start, end, ListSink())


def test_progress_callback_is_called_per_day(cfg):
    seen = []
    _run(cfg, date(2025, 10, 14), date(2025, 10, 15), on_day_done=seen.append)
    assert seen == [date(2025, 10, 14)]


def test_paths_and_demo_orders(cfg):
    seen = []
    stats = run_backfill(cfg, SEED, date(2025, 10, 14), date(2025, 10, 15), ListSink(),
                         on_order=lambda a, p, path: seen.append((a.created_at, p.payment_id, path)))
    assert len(seen) == stats.orders == sum(stats.paths.values())
    assert set(stats.demo) == set(stats.paths)
    for path, demo in stats.demo.items():
        first = min((t, pid) for t, pid, p in seen if p == path)
        assert demo["payment_id"] == first[1]
    assert stats.to_dict()["paths"] == stats.paths
