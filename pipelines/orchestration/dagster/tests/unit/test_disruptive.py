"""Disruptive fault injection is opt-in, and Connect is restarted without recreation (no stack)."""

import subprocess

import pytest
from support import disruptive
from support.sink import SinkFixture


def test_not_allowed_by_default(monkeypatch):
    monkeypatch.delenv(disruptive.ENV, raising=False)
    assert not disruptive.allowed()
    with pytest.raises(RuntimeError, match=disruptive.ENV):
        disruptive.require("kill something")


def test_kill_connect_refuses_without_opt_in(monkeypatch):
    monkeypatch.delenv(disruptive.ENV, raising=False)
    calls = []
    monkeypatch.setattr(subprocess, "run", lambda *a, **k: calls.append(a))
    sink = SinkFixture("abcdef12")
    with pytest.raises(RuntimeError, match="refusing"):
        sink.kill_connect_task()
    with pytest.raises(RuntimeError, match="refusing"):
        sink.restart_connect()
    assert calls == []


def test_kill_connect_starts_the_container_again_without_up(monkeypatch):
    monkeypatch.setenv(disruptive.ENV, "1")
    commands = []
    monkeypatch.setattr(subprocess, "run", lambda command, **k: commands.append(command))
    sink = SinkFixture("abcdef12")
    with pytest.raises(TimeoutError):  # no Connect REST here: the wait times out at once
        sink.kill_connect_task(timeout_s=0)
    assert commands[0][-4:] == ["kill", "-s", "SIGKILL", "connect"]
    assert commands[1][-2:] == ["start", "connect"]
    assert "up" not in commands[1]
    assert "infra/services/kafka-connect/lake.compose.yml" in commands[1]
