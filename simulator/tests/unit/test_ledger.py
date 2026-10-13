from datetime import date, timedelta

from tohaku_sim.clock import vn_datetime
from tohaku_sim.ledger.events import Event
from tohaku_sim.ledger.queue import EventQueue

T0 = vn_datetime(date(2025, 10, 1), 10)


def _ev(seconds: float, n: int) -> Event:
    return Event(T0 + timedelta(seconds=seconds), "update", "payment_intent",
                 {"payment_id": f"p{n}", "merchant_id": "m"}, {"status": "processing"})


def test_pops_by_time_then_by_push_order():
    q = EventQueue()
    for ev in [_ev(5, 1), _ev(1, 2), _ev(5, 3), _ev(3, 4)]:
        q.push(ev)
    assert [e.key["payment_id"] for e in q.pop_until(T0 + timedelta(seconds=10))] == ["p2", "p4", "p1", "p3"]
    assert len(q) == 0


def test_pop_until_is_inclusive_and_pop_before_is_strict():
    q = EventQueue()
    q.push(_ev(5, 1))
    assert list(q.pop_before(T0 + timedelta(seconds=5))) == []
    assert [e.key["payment_id"] for e in q.pop_until(T0 + timedelta(seconds=5))] == ["p1"]
