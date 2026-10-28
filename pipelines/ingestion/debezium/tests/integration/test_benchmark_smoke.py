"""A tiny benchmark run proves the measuring itself works; it says nothing about capacity."""

import pytest
from conftest import load_test_source_settings  # tests/integration/conftest.py

from support import CdcEnv, create_output_topics, delete_output_topics
from tohaku_cdc.benchmark import BenchmarkConfig, run_benchmark

pytestmark = pytest.mark.source


@pytest.fixture
def env():
    env = CdcEnv(load_test_source_settings())  # a fresh name per test: re-creating one name right away can break it
    create_output_topics(env.settings)  # the benchmark expects its topics to exist, like kafka-init makes them
    yield env
    delete_output_topics(env.settings)
    env.stop()


def test_a_short_stream_run_sees_every_change(env, tmp_path):
    config = BenchmarkConfig(mode="stream", rates=(10,), warmup_s=2, duration_s=10, catchup_timeout_s=60, stream_pairs=50)
    result = run_benchmark(env.settings, config, tmp_path / "out")
    level = result["levels"][0]
    assert level["complete"] and level["missing"] == 0 and level["expected"] == 100
    assert level["p50_ms"] is not None and level["p50_ms"] > 0 and level["clock_errors"] == 0
    assert (tmp_path / "out" / "result.json").is_file() and (tmp_path / "out" / "report.md").is_file()


def test_a_short_snapshot_run_reads_every_row(env, tmp_path):
    config = BenchmarkConfig(mode="snapshot", snapshot_pairs=200)
    result = run_benchmark(env.settings, config, tmp_path / "out")
    level = result["levels"][0]
    assert level["rows"] == 400 and level["rows_per_second"] > 0 and level["bytes_per_row"] > 0
