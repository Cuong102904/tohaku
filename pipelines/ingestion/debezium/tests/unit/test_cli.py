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
