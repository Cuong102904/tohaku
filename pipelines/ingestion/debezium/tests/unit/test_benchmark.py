import json

import pytest

from tohaku_cdc.benchmark import BenchmarkConfig, match_changes, nearest_rank, schedule, summarize, write_report
from tohaku_cdc.events import Event


def test_percentiles_use_the_nearest_rank_method():
    result = summarize([1, 2, 3, 4, 5], expected=5, received=5, duplicates=0)
    assert result["p50_ms"] == 3 and result["p95_ms"] == 5
    assert nearest_rank([10, 20, 30, 40], 50) == 20 and nearest_rank([10, 20, 30, 40], 95) == 40


def test_no_samples_never_report_a_fake_zero():
    result = summarize([], expected=10, received=0, duplicates=0)
    assert result["p50_ms"] is None and result["p95_ms"] is None
    assert result["complete"] is False and result["missing"] == 10


def test_negative_latencies_are_flagged_as_a_clock_problem_not_clamped():
    result = summarize([5, -2, 8], expected=3, received=3, duplicates=0)
    assert result["clock_errors"] == 1
    assert result["min_ms"] == -2, "a negative value must stay visible"


def test_missing_events_keep_the_result_incomplete():
    result = summarize([1, 2, 3, 4, 5], expected=6, received=5, duplicates=0)
    assert result["p50_ms"] == 3 and result["p95_ms"] == 5
    assert result["missing"] == 1 and result["complete"] is False


def test_duplicates_are_reported_separately_from_missing():
    result = summarize([1, 2, 3], expected=3, received=4, duplicates=1)
    assert result["duplicates"] == 1 and result["missing"] == 0 and result["complete"] is True


def test_the_load_schedule_keeps_transactions_small_and_evenly_spaced():
    offsets = schedule(rate=100, duration_s=2, tx_size=10)
    assert len(offsets) == 20
    assert offsets[0] == 0 and offsets[1] == pytest.approx(0.1) and offsets[-1] == pytest.approx(1.9)


def test_a_rate_that_is_not_a_multiple_of_the_transaction_size_still_covers_the_duration():
    assert len(schedule(rate=15, duration_s=2, tx_size=10)) == 3


def _event(attempt_id, amount, offset, source_ts_ms=1_000):
    return Event("t", 0, offset, {"attempt_id": attempt_id, "merchant_id": "m"}, "u", None,
                 {"amount": amount}, {"ts_ms": source_ts_ms}, None, 0, False)


def test_events_are_matched_to_the_exact_change_that_caused_them():
    expected = {("a1", 1001): 1_000_000_000, ("a1", 1002): 2_000_000_000, ("a2", 1001): 3_000_000_000}
    observed = {("a1", 1001): [1_500_000_000], ("a1", 1002): [2_900_000_000, 3_100_000_000]}
    matched = match_changes(expected, observed)
    assert matched["samples_ms"] == [500.0, 900.0]
    assert matched["received"] == 2 and matched["duplicates"] == 1
    assert matched["missing_keys"] == [("a2", 1001)]


def test_match_changes_only_uses_the_commit_return_time_of_the_workload():
    # Business timestamps such as created_at are deliberately not an input: they are simulated history.
    assert "created_at" not in match_changes.__code__.co_varnames


def test_the_report_is_written_as_json_and_markdown_without_secrets(tmp_path):
    result = {"mode": "stream", "config": {"rates": [10]}, "levels": [{"rate": 10, "achieved_rate": 9.8,
              "p50_ms": 12.0, "p95_ms": 30.0, "missing": 0, "duplicates": 0, "complete": True}],
              "environment": {"images": ["apache/kafka:4.1.1"], "provenance": "throwaway"}}
    write_report(result, tmp_path / "out")
    assert json.loads((tmp_path / "out" / "result.json").read_text())["levels"][0]["p95_ms"] == 30.0
    markdown = (tmp_path / "out" / "report.md").read_text()
    assert "p95" in markdown and "throwaway" in markdown and "password" not in markdown.lower()


def test_the_default_levels_and_phases_follow_the_plan():
    config = BenchmarkConfig(mode="stream")
    assert config.rates == (10, 100, 500) and config.warmup_s == 30 and config.duration_s == 120
    assert config.catchup_timeout_s == 300
