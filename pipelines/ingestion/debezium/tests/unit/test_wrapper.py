"""The host wrapper must refuse unsafe targets before it ever calls docker."""

import os
import stat
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "test-stack.sh"


@pytest.fixture
def run(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "docker.log"
    docker = bin_dir / "docker"
    docker.write_text(f'#!/usr/bin/env bash\necho "$@" >> "{log}"\nexit 0\n', encoding="utf-8")
    docker.chmod(docker.stat().st_mode | stat.S_IEXEC)

    def invoke(*args, **env):
        base = {"PATH": f"{bin_dir}:{os.environ['PATH']}", "HOME": str(tmp_path),
                "TOHAKU_EVIDENCE_DIR": str(tmp_path / "evidence")}
        result = subprocess.run(["bash", str(SCRIPT), *args], env={**base, **env}, capture_output=True, text=True)
        return result, (log.read_text() if log.exists() else ""), tmp_path / "evidence"

    return invoke


def test_a_missing_or_unknown_mode_is_refused(run):
    assert run()[0].returncode == 2
    assert run("nonsense", TOHAKU_COMPOSE_PROJECT="tohaku-cdc-test-x")[0].returncode == 2


@pytest.mark.parametrize("project", ["", "tohaku-cdc", "tohaku-psp", "tohaku-cdc-test-", "tohaku-cdc-test-Bad_Name"])
def test_anything_but_a_test_project_is_refused_before_docker_runs(run, project):
    result, docker_calls, _ = run("source", TOHAKU_COMPOSE_PROJECT=project)
    assert result.returncode == 2 and "tohaku-cdc-test-" in result.stderr
    assert docker_calls == ""


def test_a_missing_source_handoff_is_blocked_with_exit_3_and_evidence(run):
    result, docker_calls, evidence = run("source", TOHAKU_COMPOSE_PROJECT="tohaku-cdc-test-x", TOHAKU_TEST_RUN_ID="r1")
    assert result.returncode == 3 and "BLOCKED" in result.stderr
    assert docker_calls == ""
    assert "BLOCKED" in (evidence / "r1" / "STATUS").read_text()


def test_a_database_that_is_not_a_test_database_is_refused(run, tmp_path):
    env = {"TOHAKU_COMPOSE_PROJECT": "tohaku-cdc-test-x", "TOHAKU_TEST_RUN_ID": "r1", "TOHAKU_SOURCE_NETWORK": "n",
           "TOHAKU_SOURCE_HOST": "oltp", "TOHAKU_SOURCE_DATABASE": "psp", "TOHAKU_ADMIN_USER": "boss"}
    result, docker_calls, _ = run("source", **env)
    assert result.returncode == 2 and "_test" in result.stderr and docker_calls == ""


FULL_HANDOFF = {"TOHAKU_COMPOSE_PROJECT": "tohaku-cdc-test-x", "TOHAKU_TEST_RUN_ID": "r1", "TOHAKU_SOURCE_NETWORK": "n",
                "TOHAKU_SOURCE_HOST": "oltp", "TOHAKU_SOURCE_DATABASE": "psp_test", "TOHAKU_ADMIN_USER": "boss"}


@pytest.mark.parametrize("mode", ["recovery", "wal-loss"])
def test_fault_modes_also_refuse_a_demo_project_before_docker_runs(run, mode):
    result, docker_calls, _ = run(mode, **{**FULL_HANDOFF, "TOHAKU_COMPOSE_PROJECT": "tohaku-cdc"})
    assert result.returncode == 2 and docker_calls == ""


def test_wal_loss_without_a_dedicated_instance_is_blocked_not_passed(run):
    result, docker_calls, evidence = run("wal-loss", **FULL_HANDOFF)
    assert result.returncode == 3 and "CDC-14" in result.stderr
    assert docker_calls == ""
    assert "BLOCKED" in (evidence / "r1" / "STATUS").read_text()


def test_wal_loss_needs_both_the_flag_and_the_instance_identifier(run):
    only_flag = run("wal-loss", **FULL_HANDOFF, TOHAKU_ALLOW_WAL_FAULT="1")[0]
    only_id = run("wal-loss", **FULL_HANDOFF, TOHAKU_WAL_FAULT_INSTANCE="pg-fault-1")[0]
    assert only_flag.returncode == 3 and only_id.returncode == 3


def test_a_scenario_that_does_not_exist_is_refused_before_docker_runs(run):
    result, docker_calls, _ = run("recovery", **FULL_HANDOFF, TOHAKU_SCENARIOS="broker_outage bogus")
    assert result.returncode == 2 and "bogus" in result.stderr and docker_calls == ""


def test_scenarios_of_another_mode_are_refused(run):
    result, docker_calls, _ = run("recovery", **FULL_HANDOFF, TOHAKU_SCENARIOS="wal_loss")
    assert result.returncode == 2 and docker_calls == ""


def test_monitoring_mode_refuses_a_demo_project_before_docker_runs(run):
    result, docker_calls, _ = run("monitoring", **{**FULL_HANDOFF, "TOHAKU_COMPOSE_PROJECT": "tohaku-cdc"})
    assert result.returncode == 2 and docker_calls == ""


BENCH = Path(__file__).resolve().parents[2] / "scripts" / "benchmark.sh"


@pytest.fixture
def bench(run, tmp_path):
    def invoke(*args, **env):
        base = {"PATH": f"{tmp_path / 'bin'}:{os.environ['PATH']}", "HOME": str(tmp_path),
                "TOHAKU_EVIDENCE_DIR": str(tmp_path / "evidence")}
        result = subprocess.run(["bash", str(BENCH), *args], env={**base, **env}, capture_output=True, text=True)
        log = tmp_path / "docker.log"
        return result, (log.read_text() if log.exists() else ""), tmp_path / "evidence"

    return invoke


def test_benchmark_refuses_unknown_modes_and_non_test_projects_before_docker(bench):
    assert bench("nonsense", **FULL_HANDOFF)[0].returncode == 2
    result, docker_calls, _ = bench("stream", **{**FULL_HANDOFF, "TOHAKU_COMPOSE_PROJECT": "tohaku-cdc"})
    assert result.returncode == 2 and docker_calls == ""


def test_benchmark_without_a_handoff_is_blocked(bench):
    result, docker_calls, evidence = bench("stream", TOHAKU_COMPOSE_PROJECT="tohaku-cdc-test-x", TOHAKU_TEST_RUN_ID="r1")
    assert result.returncode == 3 and "BLOCKED" in result.stderr and docker_calls == ""
    assert "BLOCKED" in (evidence / "r1" / "STATUS").read_text()


def test_benchmark_refuses_a_database_that_is_not_a_test_database(bench):
    result, docker_calls, _ = bench("snapshot", **{**FULL_HANDOFF, "TOHAKU_SOURCE_DATABASE": "psp"})
    assert result.returncode == 2 and "_test" in result.stderr and docker_calls == ""
