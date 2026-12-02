from datetime import date, timedelta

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


class MarkSink:
    """Records writes and flushes in order, to check commit boundaries."""

    def __init__(self):
        self.marks = []

    def write(self, event):
        self.marks.append(("event", event))

    def flush(self):
        self.marks.append(("flush", None))

    def batches(self):
        out, cur = [], []
        for kind, event in self.marks:
            if kind == "flush":
                if cur:
                    out.append(cur)
                cur = []
            else:
                cur.append(event)
        assert not cur, "events written after the last flush"
        return out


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
    assert sink.flushed == 24


def test_stats_count_orders(cfg, one_day):
    sink, stats = one_day
    test_ids = {m.merchant_id for m in cfg.test_merchants}
    sandbox_mcas = {s.merchant_connector_id for s in cfg.sandbox_accounts}
    sandbox_pids = {
        e.values["payment_id"]
        for e in sink.events
        if e.table == "payment_attempt" and e.op == "insert" and e.values.get("merchant_connector_id") in sandbox_mcas
    }
    prod_inserts = sum(
        1
        for e in sink.events
        if e.op == "insert"
        and e.table == "payment_intent"
        and e.key["merchant_id"] not in test_ids
        and e.key["payment_id"] not in sandbox_pids
    )
    assert stats.orders == prod_inserts - stats.double_charges
    assert stats.orders == pytest.approx(stats.expected_orders, rel=0.10)
    assert set(stats.expected_approve_rate()) == {"kestrel", "heron", "ibis"}


def test_sub_window_reproduces_the_same_orders(cfg):
    full, _ = _run(cfg, date(2025, 10, 13), date(2025, 10, 15))
    cut = vn_datetime(date(2025, 10, 14))
    resumed, _ = _run(cfg, date(2025, 10, 13), date(2025, 10, 15), write_from=cut)
    assert resumed.events == [e for e in full.events if e.at >= cut]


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


def test_flush_only_at_hour_boundaries(cfg):
    sink = MarkSink()
    run_backfill(cfg, SEED, date(2025, 10, 13), date(2025, 10, 14), sink)
    batches = sink.batches()
    assert len(batches) == 24
    for i, batch in enumerate(batches):
        lo = vn_datetime(date(2025, 10, 13), i)
        hi = lo + timedelta(hours=1)
        assert all(lo <= e.at < hi for e in batch)


def test_resume_equals_continuous(cfg):
    start, mid, end = date(2025, 10, 13), date(2025, 10, 15), date(2025, 10, 17)
    full, _ = _run(cfg, start, end)
    first, _ = _run(cfg, start, mid)
    second, _ = _run(cfg, start, end, write_from=vn_datetime(mid))
    assert first.events + second.events == full.events


def test_resume_mid_day_equals_continuous(cfg):
    start, end = date(2025, 10, 13), date(2025, 10, 15)
    cut = vn_datetime(date(2025, 10, 14), 9)
    full, _ = _run(cfg, start, end)
    second, _ = _run(cfg, start, end, write_from=cut)
    assert [e for e in full.events if e.at < cut] + second.events == full.events


def test_on_event_sees_skipped_events(cfg):
    seen = []
    sink, _ = _run(cfg, date(2025, 10, 13), date(2025, 10, 14),
                   write_from=vn_datetime(date(2025, 10, 13), 12), on_event=seen.append)
    full, _ = _run(cfg, date(2025, 10, 13), date(2025, 10, 14))
    assert seen == full.events and len(sink.events) < len(seen)
