from datetime import date

import pytest

from tests.conftest import SEED
from tohaku_sim.engine import build_world, run_backfill
from tohaku_sim.trace import expected_final_states, find_order, format_trace, resimulate
from tohaku_sim.writers.answers import OrdersIndex, write_answers

DAY, NEXT = date(2025, 10, 14), date(2025, 10, 15)


class _NullSink:
    def write(self, event):
        pass

    def flush(self):
        pass


@pytest.fixture(scope="module")
def run(cfg, card_world, tmp_path_factory):
    answers = tmp_path_factory.mktemp("answers")
    plans = {}

    with OrdersIndex(answers) as index:
        def on_order(arrival, plan, path):
            index.add(arrival, plan, path)
            plans[plan.payment_id] = plan

        stats = run_backfill(cfg, SEED, DAY, NEXT, _NullSink(), on_order=on_order)
    write_answers(answers, cfg, SEED, DAY, NEXT, stats, card_world)
    return answers, plans, stats


def test_resimulated_orders_equal_the_backfill(cfg, run):
    answers, plans, _ = run
    world = build_world(cfg, SEED)
    sample = list(plans)[:: max(1, len(plans) // 40)]
    for pid in sample:
        found, hidx, k, _ = find_order(answers, pid)
        assert found == pid
        _, plan, notes = resimulate(cfg, world, SEED, hidx, k, run_from=DAY)
        assert plan == plans[pid]
        assert notes


def test_demo_reference_resolves(run):
    answers, _, stats = run
    path, demo = next(iter(stats.demo.items()))
    assert find_order(answers, f"demo:{path}")[0] == demo["payment_id"]
    with pytest.raises(KeyError):
        find_order(answers, "demo:no_such_path")
    with pytest.raises(KeyError):
        find_order(answers, "pay_missing")


def test_format_marks_events_after_the_run_window(cfg, run):
    answers, plans, _ = run
    world = build_world(cfg, SEED)
    _, hidx, k, path = find_order(answers, next(iter(plans)))
    _, plan, notes = resimulate(cfg, world, SEED, hidx, k, run_from=DAY)
    inside = format_trace(plan, path, notes, NEXT, None)
    assert "why:" in inside and "not written" not in inside
    cut = format_trace(plan, path, notes, DAY, None)          # window ends before the order: nothing written
    assert "not written" in cut
    assert expected_final_states(plan, DAY) == {}


def test_format_reports_db_match(cfg, run):
    answers, plans, _ = run
    world = build_world(cfg, SEED)
    _, hidx, k, path = find_order(answers, next(iter(plans)))
    _, plan, notes = resimulate(cfg, world, SEED, hidx, k, run_from=DAY)
    states = expected_final_states(plan, NEXT)
    assert "MATCH:" in format_trace(plan, path, notes, NEXT, states)
    wrong = {**states, plan.payment_id: "failed" if states[plan.payment_id] != "failed" else "succeeded"}
    assert "MISMATCH" in format_trace(plan, path, notes, NEXT, wrong)
