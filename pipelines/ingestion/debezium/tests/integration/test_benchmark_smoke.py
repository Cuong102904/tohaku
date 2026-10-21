"""Benchmark smoke on the real source: 10 changes/s for 10s must all arrive."""

import os
import uuid

import pytest
from support import validate_handoff

from tohaku_cdc.benchmark import BenchmarkConfig, run_benchmark, run_namespace
from tohaku_cdc.settings import load_settings

pytestmark = pytest.mark.source


def test_stream_smoke_receives_every_expected_change(policy, tmp_path):
    if not os.environ.get("TOHAKU_SOURCE_HANDOFF_FILE"):
        pytest.exit(
            "BLOCKED: missing source handoff; no substitute database is allowed", returncode=3
        )
    settings = run_namespace(load_settings(os.environ), "s" + uuid.uuid4().hex[:15])
    validate_handoff(settings, os.environ["TOHAKU_SOURCE_HANDOFF_FILE"])
    config = BenchmarkConfig(
        "stream", rates=(10,), warmup_s=0, duration_s=10, catchup_timeout_s=120, stream_pairs=20
    )
    result = run_benchmark(settings, config, tmp_path, policy)
    summary = result["levels"][0]["summary"]
    assert summary["expected"] == 100 and summary["missing"] == 0, summary
    assert summary["p50_ms"] is not None and summary["clock_errors"] == 0
    assert (tmp_path / "result.json").exists() and (tmp_path / "summary.md").exists()
