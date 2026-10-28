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
