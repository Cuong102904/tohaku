import csv
import json
from datetime import UTC, date, datetime, timedelta

from tohaku_sim.behavior.lifecycle import OrderPlan
from tohaku_sim.clock import vn_datetime
from tohaku_sim.ledger.events import Event
from tohaku_sim.writers.perf_answers import (
    PERF_ATTEMPT_FILE,
    PERF_META_FILE,
    PERF_ORDER_FILE,
    PerfCounter,
)

DAY = date(2026, 3, 16)
CUTOFF = vn_datetime(date(2026, 3, 17))  # 00:00 VN after the last day of the window
T0 = vn_datetime(DAY, 10)


def _intent(pid, at, merchant="m1", amount=100000, currency="VND"):
    return Event(
        at,
        "insert",
        "payment_intent",
        {"payment_id": pid, "merchant_id": merchant},
        {
            "status": "requires_payment_method",
            "amount": amount,
            "currency": currency,
            "created_at": at,
            "modified_at": at,
        },
    )


def _attempt(
    pid,
    n,
    at,
    connector="ibis",
    retry_type=None,
    three_ds=False,
    network="Visa",
    amount=100000,
    currency="VND",
    merchant="m1",
):
    return Event(
        at,
        "insert",
        "payment_attempt",
        {"attempt_id": f"{pid}_{n}", "merchant_id": merchant},
        {
            "payment_id": pid,
            "status": "started",
            "amount": amount,
            "currency": currency,
            "connector": connector,
            "card_network": network,
            "retry_type": retry_type,
            "authentication_type": "three_ds" if three_ds else "no_three_ds",
            "created_at": at,
            "modified_at": at,
        },
    )


def _set(pid, n, at, status, merchant="m1", **extra):
    return Event(
        at,
        "update",
        "payment_attempt",
        {"attempt_id": f"{pid}_{n}", "merchant_id": merchant},
        {"status": status, "modified_at": at, **extra},
    )


def _plan(pid, events):
    return OrderPlan(pid, sorted(events, key=lambda e: e.at))


def _rows(tmp_path, counter, name):
    counter.write(tmp_path)
    with open(tmp_path / name, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _five_orders():
    s = timedelta(seconds=1)
    plans = []
    # 1: approved at once
    plans.append(
        _plan("p1", [_intent("p1", T0), _attempt("p1", 1, T0), _set("p1", 1, T0 + s, "charged")])
    )
    # 2: ibis declined (do not honor, soft), auto retry on heron with 3DS, approved
    plans.append(
        _plan(
            "p2",
            [
                _intent("p2", T0),
                _attempt("p2", 1, T0),
                _set("p2", 1, T0 + s, "failure", error_code="05"),
                _attempt(
                    "p2", 2, T0 + 10 * s, connector="heron", retry_type="auto_retry", three_ds=True
                ),
                _set("p2", 2, T0 + 11 * s, "authentication_pending"),
                _set("p2", 2, T0 + 20 * s, "authentication_successful"),
                _set("p2", 2, T0 + 21 * s, "charged"),
            ],
        )
    )
    # 3: declined, insufficient funds, no retry
    plans.append(
        _plan(
            "p3",
            [
                _intent("p3", T0),
                _attempt("p3", 1, T0),
                _set("p3", 1, T0 + s, "failure", error_code="51"),
            ],
        )
    )
    # 4: blocked by the PSP before reaching a connector
    plans.append(
        _plan(
            "p4",
            [
                _intent("p4", T0),
                _attempt("p4", 1, T0, three_ds=True),
                _set("p4", 1, T0, "router_declined"),
            ],
        )
    )
    # 5: 3DS abandoned for good
    plans.append(
        _plan(
            "p5",
            [
                _intent("p5", T0),
                _attempt("p5", 1, T0, three_ds=True),
                _set("p5", 1, T0 + s, "authentication_pending"),
            ],
        )
    )
    return plans


def _counter_with(plans):
    counter = PerfCounter(CUTOFF)
    for plan in plans:
        counter.add(None, plan)
    return counter


def _agg(rows, **where):
    return sum(int(r["n_attempts"]) for r in rows if all(r[k] == v for k, v in where.items()))


def test_five_orders_example(tmp_path):
    counter = _counter_with(_five_orders())
    attempts = _rows(tmp_path, counter, PERF_ATTEMPT_FILE)
    assert _agg(attempts, status_class="approved") == 2
    assert _agg(attempts, status_class="declined") == 2
    assert _agg(attempts, status_class="blocked") == 1
    assert _agg(attempts, error_group="issuer", error_hardness="soft") == 1
    assert _agg(attempts, error_group="customer_card", error_hardness="hard") == 1
    assert _agg(attempts, error_group="psp_blocked", error_hardness="hard") == 1
    assert _agg(attempts, three_ds_outcome="passed") == 1
    assert _agg(attempts, three_ds_outcome="abandoned") == 1
    assert (
        _agg(attempts, three_ds_outcome="none") == 4
    )  # the blocked attempt has none even with 3DS
    assert _agg(attempts, retry_type="auto_retry") == 1

    orders = _rows(tmp_path, counter, PERF_ORDER_FILE)
    assert sum(int(r["n_orders"]) for r in orders) == 3  # orders 4 and 5 never reached a connector
    assert sum(int(r["n_orders"]) for r in orders if r["is_converted"] == "true") == 2
    rescued = [r for r in orders if r["is_rescued"] == "true"]
    assert len(rescued) == 1 and rescued[0]["rescue_kind"] == "auto_retry"
    assert rescued[0]["attempts_sent"] == "2" and rescued[0]["first_sent_connector"] == "ibis"
    assert rescued[0]["first_sent_class"] == "declined"
    first_declined = sum(int(r["n_orders"]) for r in orders if r["first_sent_class"] == "declined")
    assert first_declined == 2  # orders 2 and 3: the PERF-03 denominator


def test_unmapped_code_is_unclassified_unknown(tmp_path):
    plan = _plan(
        "p", [_intent("p", T0), _attempt("p", 1, T0), _set("p", 1, T0, "failure", error_code="77")]
    )
    rows = _rows(tmp_path, _counter_with([plan]), PERF_ATTEMPT_FILE)
    assert rows[0]["error_group"] == "unclassified" and rows[0]["error_hardness"] == "unknown"


def test_integrity_failure_is_anomalous_and_not_sent(tmp_path):
    plan = _plan(
        "p", [_intent("p", T0), _attempt("p", 1, T0), _set("p", 1, T0, "integrity_failure")]
    )
    counter = _counter_with([plan])
    assert _agg(_rows(tmp_path, counter, PERF_ATTEMPT_FILE), status_class="anomalous") == 1
    assert _rows(tmp_path, counter, PERF_ORDER_FILE) == []


def test_events_after_cutoff_are_ignored(tmp_path):
    late = CUTOFF + timedelta(minutes=1)
    plan = _plan(
        "p",
        [
            _intent("p", T0),
            _attempt("p", 1, T0),
            _set("p", 1, T0, "authorizing"),
            _set("p", 1, late, "charged"),
        ],
    )
    rows = _rows(tmp_path, _counter_with([plan]), PERF_ATTEMPT_FILE)
    assert rows[0]["status_class"] == "processing"  # the late charge is not in the OLTP yet


def test_hanging_attempt_resolved_late_uses_final_state(tmp_path):
    plan = _plan(
        "p",
        [
            _intent("p", T0),
            _attempt("p", 1, T0),
            _set("p", 1, T0, "pending"),
            _set("p", 1, T0 + timedelta(hours=3), "charged"),
        ],
    )
    rows = _rows(tmp_path, _counter_with([plan]), PERF_ATTEMPT_FILE)
    assert rows[0]["status_class"] == "approved"


def test_double_charge_is_separate_order(tmp_path):
    dc_at = vn_datetime(DAY, 23)
    plan = _plan(
        "p",
        [
            _intent("p", T0),
            _attempt("p", 1, T0),
            _set("p", 1, T0, "charged"),
            _intent("dc", dc_at),
            _attempt("dc", 1, dc_at),
            _set("dc", 1, dc_at, "charged"),
        ],
    )
    orders = _rows(tmp_path, _counter_with([plan]), PERF_ORDER_FILE)
    assert sum(int(r["n_orders"]) for r in orders) == 2
    assert all(r["attempts_sent"] == "1" for r in orders)


def test_same_timestamp_insert_then_update_keeps_list_order(tmp_path):
    plan = OrderPlan("p", [_intent("p", T0), _attempt("p", 1, T0), _set("p", 1, T0, "charged")])
    rows = _rows(tmp_path, _counter_with([plan]), PERF_ATTEMPT_FILE)
    assert rows[0]["status_class"] == "approved"


def test_abandoned_needs_the_timeout_to_pass_before_cutoff(tmp_path):
    late = CUTOFF - timedelta(minutes=5)  # created 5 minutes before the cut-off: still pending
    plan = _plan(
        "p",
        [
            _intent("p", late),
            _attempt("p", 1, late, three_ds=True),
            _set("p", 1, late, "authentication_pending"),
        ],
    )
    rows = _rows(tmp_path, _counter_with([plan]), PERF_ATTEMPT_FILE)
    assert rows[0]["three_ds_outcome"] == "pending"


def test_vn_day_boundary_and_meta(tmp_path):
    before = datetime(2026, 3, 15, 16, 59, 59, tzinfo=UTC)  # 23:59:59 VN on the 15th
    after = before + timedelta(seconds=1)  # 00:00:00 VN on the 16th
    plan_a = _plan(
        "a", [_intent("a", before), _attempt("a", 1, before), _set("a", 1, before, "charged")]
    )
    plan_b = _plan(
        "b", [_intent("b", after), _attempt("b", 1, after), _set("b", 1, after, "charged")]
    )
    counter = _counter_with([plan_a, plan_b])
    rows = _rows(tmp_path, counter, PERF_ATTEMPT_FILE)
    assert sorted(r["date_vn"] for r in rows) == ["2026-03-15", "2026-03-16"]
    meta = json.loads((tmp_path / PERF_META_FILE).read_text(encoding="utf-8"))
    assert meta == {"as_of": "2026-03-16", "three_ds_timeout_minutes": 15}


def test_backfill_clears_stale_perf_files():
    from tohaku_sim.cli import _STALE_ANSWER_FILES

    assert {PERF_ATTEMPT_FILE, PERF_ORDER_FILE, PERF_META_FILE} <= set(_STALE_ANSWER_FILES)


def test_three_ds_outcome_for_integrity_failure_and_processing_statuses(tmp_path):
    s = timedelta(seconds=1)
    plans = [
        _plan(
            "p_anom",
            [
                _intent("p_anom", T0),
                _attempt("p_anom", 1, T0, three_ds=True),
                _set("p_anom", 1, T0 + s, "integrity_failure"),
            ],
        ),
        _plan(
            "p_unres",
            [
                _intent("p_unres", T0),
                _attempt("p_unres", 1, T0, three_ds=True),
                _set("p_unres", 1, T0 + s, "unresolved"),
            ],
        ),
        _plan(
            "p_auth",
            [
                _intent("p_auth", T0),
                _attempt("p_auth", 1, T0, three_ds=True),
                _set("p_auth", 1, T0 + s, "authorizing"),
            ],
        ),
    ]
    rows = _rows(tmp_path, _counter_with(plans), PERF_ATTEMPT_FILE)
    assert _agg(rows, status_class="anomalous", three_ds_outcome="none") == 1
    assert _agg(rows, status_class="processing", three_ds_outcome="pending") == 1
    assert _agg(rows, status_class="processing", three_ds_outcome="passed") == 1


def test_rescued_order_with_null_retry_type_has_empty_rescue_kind(tmp_path):
    s = timedelta(seconds=1)
    null_retry = _plan(
        "p_null",
        [
            _intent("p_null", T0),
            _attempt("p_null", 1, T0),
            _set("p_null", 1, T0 + s, "failure", error_code="05"),
            _attempt("p_null", 2, T0 + 10 * s, connector="heron", retry_type=None),
            _set("p_null", 2, T0 + 11 * s, "charged"),
        ],
    )
    mixed_retry = _plan(
        "p_mixed",
        [
            _intent("p_mixed", T0),
            _attempt("p_mixed", 1, T0),
            _set("p_mixed", 1, T0 + s, "failure", error_code="05"),
            _attempt("p_mixed", 2, T0 + 10 * s, connector="heron", retry_type="auto_retry"),
            _set("p_mixed", 2, T0 + 11 * s, "failure", error_code="05"),
            _attempt("p_mixed", 3, T0 + 20 * s, connector="kestrel", retry_type="manual_retry"),
            _set("p_mixed", 3, T0 + 21 * s, "charged"),
        ],
    )
    orders = _rows(tmp_path, _counter_with([null_retry, mixed_retry]), PERF_ORDER_FILE)
    assert (
        sum(
            int(r["n_orders"])
            for r in orders
            if r["is_rescued"] == "true" and r["rescue_kind"] == ""
        )
        == 1
    )
    assert (
        sum(
            int(r["n_orders"])
            for r in orders
            if r["is_rescued"] == "true" and r["rescue_kind"] == "mixed"
        )
        == 1
    )
