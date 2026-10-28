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
                        lambda s, p: _report(("SLOT", True, "Slot exists")))
    assert main(["bootstrap"]) == 0
    assert "OK   SLOT" in capsys.readouterr().out


def test_bootstrap_refusals_exit_2(source_env, monkeypatch, capsys):
    from tohaku_cdc.settings import CdcError

    def refuse(s, p):
        raise CdcError("PREFLIGHT_FAILED", "Source is not ready for bootstrap; failing checks: WAL_LEVEL")

    monkeypatch.setattr("tohaku_cdc.cli.bootstrap_source", refuse)
    assert main(["bootstrap"]) == 2
    assert "PREFLIGHT_FAILED" in capsys.readouterr().err
