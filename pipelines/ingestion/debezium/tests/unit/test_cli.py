import pytest

from tohaku_cdc.cli import main


def test_help_lists_check_config(capsys):
    with pytest.raises(SystemExit) as exc:
        main(["--help"])
    assert exc.value.code == 0
    assert "check-config" in capsys.readouterr().out


def test_check_config_passes_on_the_shipped_manifest(capsys):
    assert main(["check-config"]) == 0
    out = capsys.readouterr().out
    assert "public.payment_intent: 82 columns" in out
    assert "public.payment_attempt: 97 columns" in out


def test_check_config_exits_2_when_the_manifest_is_unreadable(tmp_path, capsys):
    assert main(["check-config", "--policy", str(tmp_path / "absent.yaml")]) == 2
    assert "POLICY_INVALID" in capsys.readouterr().err


@pytest.fixture
def source_env(monkeypatch, valid_env):
    for name, value in valid_env.items():
        monkeypatch.setenv(name, value)


def _report(*checks):
    from tohaku_cdc.settings import CheckResult
    from tohaku_cdc.source import SourceReport

    return SourceReport(tuple(CheckResult(*c) for c in checks), 170011, "0/1", all(c[1] for c in checks))


def test_preflight_prints_each_check_and_exits_0_when_all_pass(source_env, monkeypatch, capsys):
    seen = {}
    monkeypatch.setattr("tohaku_cdc.cli.inspect_source",
                        lambda s, p, *, phase: seen.update(phase=phase) or _report(("VERSION", True, "fine")))
    assert main(["preflight", "--phase", "prepare"]) == 0
    assert seen["phase"] == "prepare"
    assert "OK" in capsys.readouterr().out


def test_preflight_exits_2_and_names_the_failing_check(source_env, monkeypatch, capsys):
    monkeypatch.setattr("tohaku_cdc.cli.inspect_source",
                        lambda s, p, *, phase: _report(("VERSION", True, "fine"), ("WAL_LEVEL", False, "wal_level is replica")))
    assert main(["preflight", "--phase", "ready"]) == 2
    assert "FAIL WAL_LEVEL: wal_level is replica" in capsys.readouterr().out


def test_preflight_requires_a_phase(source_env):
    with pytest.raises(SystemExit) as exc:
        main(["preflight"])
    assert exc.value.code == 2


def test_an_unreachable_source_exits_3(source_env, monkeypatch, capsys):
    from tohaku_cdc.settings import CdcError

    def refuse(s, p, *, phase):
        raise CdcError("SOURCE_UNREACHABLE", "Cannot connect to the source database")

    monkeypatch.setattr("tohaku_cdc.cli.inspect_source", refuse)
    assert main(["preflight", "--phase", "ready"]) == 3
    assert "SOURCE_UNREACHABLE" in capsys.readouterr().err


def test_missing_configuration_exits_2_without_a_traceback(monkeypatch, capsys):
    for name in ("TOHAKU_SOURCE_HOST", "TOHAKU_SOURCE_DATABASE", "TOHAKU_SOURCE_USER", "TOHAKU_SOURCE_PASSWORD_FILE"):
        monkeypatch.delenv(name, raising=False)
    assert main(["preflight", "--phase", "prepare"]) == 2
    err = capsys.readouterr().err
    assert "CONFIG_MISSING" in err and "Traceback" not in err


def test_bootstrap_reports_the_ready_checks(source_env, monkeypatch, capsys):
    monkeypatch.setattr("tohaku_cdc.cli.bootstrap_source",
                        lambda s, p, **kw: _report(("SLOT", True, "Slot exists")))
    assert main(["bootstrap"]) == 0
    assert "OK   SLOT" in capsys.readouterr().out


def test_bootstrap_refusals_exit_2(source_env, monkeypatch, capsys):
    from tohaku_cdc.settings import CdcError

    def refuse(s, p, **kw):
        raise CdcError("PREFLIGHT_FAILED", "Source is not ready for bootstrap; failing checks: WAL_LEVEL")

    monkeypatch.setattr("tohaku_cdc.cli.bootstrap_source", refuse)
    assert main(["bootstrap"]) == 2
    assert "PREFLIGHT_FAILED" in capsys.readouterr().err


class FakeApi:
    def __init__(self, current=None):
        self.current = current

    def get_config(self, name):
        return self.current


def _status(**overrides):
    from tohaku_cdc.status import ConnectorStatus

    base = dict(connector_state="RUNNING", task_states=("RUNNING",), snapshot_running=False,
                stream_connected=True, source_lag_ms=120.0, caught_up=True, reason=None)
    return ConnectorStatus(**{**base, **overrides})


def test_render_prints_the_config_with_only_a_password_reference(source_env, capsys):
    import json

    assert main(["render"]) == 0
    config = json.loads(capsys.readouterr().out)
    assert config["database.password"] == "${file:/run/secrets/cdc.properties:password}"
    assert config["slot.name"] == "tohaku_payments_cdc"


def test_register_does_not_touch_connect_when_preflight_fails(source_env, monkeypatch, capsys):
    monkeypatch.setattr("tohaku_cdc.cli.inspect_source", lambda s, p, *, phase: _report(("SLOT", False, "no slot")))
    monkeypatch.setattr("tohaku_cdc.cli.make_client", lambda s: pytest.fail("must not reach Connect"))
    assert main(["register"]) == 2
    assert "FAIL SLOT" in capsys.readouterr().out


def test_register_prints_the_outcome_after_a_ready_preflight(source_env, monkeypatch, capsys):
    seen = {}
    monkeypatch.setattr("tohaku_cdc.cli.inspect_source",
                        lambda s, p, *, phase: seen.update(phase=phase) or _report(("SLOT", True, "ok")))
    monkeypatch.setattr("tohaku_cdc.cli.make_client", lambda s: "api")
    monkeypatch.setattr("tohaku_cdc.cli.register", lambda s, p, api: f"created via {api}")
    assert main(["register"]) == 0
    assert seen["phase"] == "ready" and "created via api" in capsys.readouterr().out


def test_status_is_read_only_and_prints_the_state(source_env, monkeypatch, capsys):
    monkeypatch.setattr("tohaku_cdc.cli.make_client", lambda s: "api")
    monkeypatch.setattr("tohaku_cdc.cli.read_status", lambda s, api, **kw: _status(caught_up=None))
    assert main(["status"]) == 0
    out = capsys.readouterr().out
    assert "connector: RUNNING" in out and "tasks: RUNNING" in out and "snapshot_running: False" in out
    assert "caught_up: n/a" in out


def test_wait_ready_passes_the_timeout_and_exits_0_when_ready(source_env, monkeypatch, capsys):
    seen = {}
    monkeypatch.setattr("tohaku_cdc.cli.make_client", lambda s: "api")
    monkeypatch.setattr("tohaku_cdc.cli.wait_ready", lambda s, api, timeout_s: seen.update(t=timeout_s) or _status())
    assert main(["wait-ready", "--timeout", "42"]) == 0
    assert seen["t"] == 42 and "caught_up: True" in capsys.readouterr().out


@pytest.mark.parametrize(("code", "expected"), [
    ("READY_TIMEOUT", 4), ("CONNECTOR_FAILED", 4), ("CONNECT_UNREACHABLE", 3), ("CONNECT_TIMEOUT", 3),
    ("IDENTITY_CHANGED", 2),
])
def test_exit_codes_follow_the_documented_classes(source_env, monkeypatch, capsys, code, expected):
    from tohaku_cdc.settings import CdcError

    def fail(s, api, timeout_s):
        raise CdcError(code, "x")

    monkeypatch.setattr("tohaku_cdc.cli.make_client", lambda s: "api")
    monkeypatch.setattr("tohaku_cdc.cli.wait_ready", fail)
    assert main(["wait-ready"]) == expected


def test_bootstrap_lets_a_registered_connector_keep_its_active_slot(source_env, monkeypatch):
    captured = {}

    def fake_bootstrap(s, p, *, slot_owner_verified):
        captured["verify"] = slot_owner_verified
        return _report(("SLOT", True, "ok"))

    monkeypatch.setattr("tohaku_cdc.cli.bootstrap_source", fake_bootstrap)
    monkeypatch.setattr("tohaku_cdc.cli.make_client", lambda s: FakeApi({
        "slot.name": "tohaku_payments_cdc", "database.dbname": "psp", "database.hostname": "oltp"}))
    assert main(["bootstrap"]) == 0
    assert captured["verify"]() is True


def test_benchmark_passes_the_chosen_levels_and_output(source_env, monkeypatch, tmp_path, capsys):
    seen = {}

    def fake(settings, config, output):
        seen.update(config=config, output=output)
        return {"mode": config.mode, "levels": [{"rate": 10, "p50_ms": 5.0, "complete": True}]}

    monkeypatch.setattr("tohaku_cdc.cli.run_benchmark", fake)
    out = tmp_path / "bench"
    assert main(["benchmark", "--mode", "stream", "--rates", "10,50", "--warmup", "2", "--duration", "10",
                 "--output", str(out)]) == 0
    config = seen["config"]
    assert config.mode == "stream" and config.rates == (10, 50) and config.warmup_s == 2 and config.duration_s == 10
    assert seen["output"] == out
    assert "rate=10" in capsys.readouterr().out


def test_benchmark_requires_a_mode(source_env):
    with pytest.raises(SystemExit) as exc:
        main(["benchmark"])
    assert exc.value.code == 2
