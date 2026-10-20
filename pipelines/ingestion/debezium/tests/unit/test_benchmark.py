from pathlib import Path
import json
import pytest
from tohaku_cdc.benchmark import BenchmarkConfig, match_changes, pace_schedule, source_latency_ms, summarize
from tohaku_cdc.report import write_report
from tohaku_cdc.settings import CdcError, Event


def event(attempt_id, amount, *, ts_us, observed_ns, op="u", offset=0):
    after = {"attempt_id": attempt_id, "amount": amount, "modified_at": 1_000_000, "created_at": 1_000_000}
    return Event("t.public.payment_attempt", 0, offset, {"attempt_id": attempt_id, "merchant_id": "m"},
                 op, None, after, {"ts_us": ts_us}, None, observed_ns, False)


def test_benchmark_summary_keeps_missing_events_visible():
    result = summarize([1, 2, 3, 4, 5], expected=6, received=5, duplicates=0)
    assert result['p50_ms'] == 3
    assert result['p95_ms'] == 5
    assert result['missing'] == 1
    assert result['complete'] is False


def test_nearest_rank_percentiles():
    result = summarize([1, 2, 3, 4, 5], expected=5, received=5, duplicates=0)
    assert (result["p50_ms"], result["p95_ms"], result["complete"]) == (3, 5, True)


def test_empty_samples_are_not_zero_latency():
    result = summarize([], expected=10, received=0, duplicates=0)
    assert result["p50_ms"] is None and result["p95_ms"] is None
    assert result["complete"] is False


def test_negative_latency_is_a_clock_error_not_zero():
    result = summarize([-2.0, 4.0, 6.0], expected=3, received=3, duplicates=0)
    assert result["clock_errors"] == 1
    assert result["p50_ms"] == 4.0 and result["min_ms"] == 4.0


def test_duplicates_reported_separately():
    result = summarize([1, 1], expected=1, received=1, duplicates=1)
    assert result["duplicates"] == 1 and result["complete"] is True


def test_latency_uses_source_commit_time_not_business_timestamps():
    e = event("a", 1, ts_us=2_000_000_000_000_000, observed_ns=2_000_000_000_250_000_000)
    assert source_latency_ms(e) == 250.0


def test_latency_without_source_timestamp_is_unknown():
    e = event("a", 1, ts_us=None, observed_ns=10)
    assert source_latency_ms(e) is None


def test_match_changes_counts_unique_and_duplicates_per_expected_change():
    expected = {("a", 1), ("a", 2), ("b", 1)}
    events = [event("a", 1, ts_us=0, observed_ns=1_000_000), event("a", 1, ts_us=0, observed_ns=2_000_000),
              event("b", 1, ts_us=0, observed_ns=3_000_000), event("z", 9, ts_us=0, observed_ns=0),
              event("a", 2, ts_us=0, observed_ns=0, op="r")]
    samples, received, duplicates = match_changes(events, expected)
    assert (received, duplicates) == (2, 1)
    assert samples == [1.0, 3.0]


def test_pace_schedule_spreads_transactions_of_ten_changes():
    schedule = pace_schedule(rate=100, duration_s=2, txn_size=10)
    assert len(schedule) == 20
    assert schedule[:3] == [0.0, 0.1, 0.2]


def test_config_defaults_match_plan():
    config = BenchmarkConfig(mode="stream")
    assert (config.rates, config.warmup_s, config.duration_s, config.catchup_timeout_s) == ((10, 100, 500), 30, 120, 300)
    with pytest.raises(CdcError):
        BenchmarkConfig(mode="stream", rates=(0,))


def test_report_writes_raw_json_and_summary_without_secrets(tmp_path):
    result = {"mode": "stream", "run_id": "b1", "levels": [{"target_rate": 10, "achieved_rate": 9.8,
              "summary": summarize([1, 2], 2, 2, 0)}], "environment": {"images": {"connect": "x"}}}
    write_report(result, tmp_path)
    assert json.loads((tmp_path / "result.json").read_text())["run_id"] == "b1"
    summary = (tmp_path / "summary.md").read_text()
    assert "9.8" in summary and "| 10 |" in summary
    with pytest.raises(CdcError):
        write_report({**result, "environment": {"source_password_file": "/run/secret"}}, tmp_path / "x")


def test_benchmark_wrapper_refuses_demo_project_before_docker(tmp_path):
    import subprocess
    from test_recovery import fake_stack
    wrapper, env, log = fake_stack(tmp_path)
    benchmark = wrapper.parent / "benchmark.sh"
    benchmark.write_text((Path(__file__).parents[2] / "scripts/benchmark.sh").read_text())
    env["COMPOSE_PROJECT_NAME"] = "tohaku-cdc"
    result = subprocess.run(["bash", str(benchmark)], env=env, capture_output=True, text=True)
    assert result.returncode == 2 and not log.exists()


def test_benchmark_wrapper_runs_modes_and_connect_outage_in_test_project(tmp_path):
    import subprocess
    from test_recovery import fake_stack
    wrapper, env, log = fake_stack(tmp_path)
    benchmark = wrapper.parent / "benchmark.sh"
    benchmark.write_text((Path(__file__).parents[2] / "scripts/benchmark.sh").read_text())
    env["TOHAKU_BENCH_RATES"] = "10"
    env["TOHAKU_BENCH_OUTAGE_LEAD_S"] = "0"
    env["TOHAKU_BENCH_OUTAGE_S"] = "0"
    result = subprocess.run(["bash", str(benchmark)], env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    calls = log.read_text().splitlines()
    modes = [c.split("--mode ")[1].split()[0] for c in calls if "--mode " in c]
    assert modes == ["snapshot", "stream", "recovery"]
    faults = [c.split()[-2:] for c in calls if c.split()[-2:-1] in (["stop"], ["start"])]
    assert faults == [["stop", "connect"], ["start", "connect"]]
    runs = list((tmp_path / ".data/cdc/benchmarks").iterdir())
    assert len(runs) == 1 and (runs[0] / "timeline.jsonl").exists()


def test_cli_benchmark_refuses_without_test_run_before_connecting(tmp_path, monkeypatch, capsys):
    from tohaku_cdc import benchmark, cli
    secret = tmp_path / "secret"
    secret.write_text("pw")
    for key, value in {"TOHAKU_SOURCE_HOST": "source", "TOHAKU_SOURCE_DATABASE": "payments",
                       "TOHAKU_SOURCE_USER": "cdc", "TOHAKU_SOURCE_PASSWORD_FILE": str(secret),
                       "TOHAKU_BENCH_RUN_ID": "b1"}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(benchmark, "connect_source", lambda *a, **k: pytest.fail("connected before guard"))
    assert cli.main(["benchmark", "--mode", "stream", "--output", str(tmp_path / "out")]) == 2
    monkeypatch.delenv("TOHAKU_BENCH_RUN_ID")
    assert cli.main(["benchmark", "--mode", "stream", "--output", str(tmp_path / "out")]) == 2
    assert "OWNERSHIP" in capsys.readouterr().out
