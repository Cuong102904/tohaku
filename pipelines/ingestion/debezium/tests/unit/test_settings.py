from dataclasses import replace
from pathlib import Path

import pytest

from tohaku_cdc.settings import CdcError, assert_test_target, load_settings, read_password


@pytest.fixture
def env(tmp_path):
    p = tmp_path / "password"
    p.write_text(" p$a#ss \n")
    return {
        "TOHAKU_SOURCE_HOST": "source",
        "TOHAKU_SOURCE_DATABASE": "demo",
        "TOHAKU_SOURCE_USER": "cdc",
        "TOHAKU_SOURCE_PASSWORD_FILE": str(p),
    }


def test_defaults(env):
    s = load_settings(env)
    assert s.source_port == 5432
    assert read_password(s.source_password_file) == " p$a#ss "


@pytest.mark.parametrize("host", ["", "localhost", "127.0.0.1", "::1", "127.2.3.4"])
def test_bad_host(env, host):
    env["TOHAKU_SOURCE_HOST"] = host
    with pytest.raises(CdcError):
        load_settings(env)


def test_missing_host(env):
    del env["TOHAKU_SOURCE_HOST"]
    with pytest.raises(CdcError):
        load_settings(env)


@pytest.mark.parametrize("port", ["0", "65536", "abc"])
def test_bad_port(env, port):
    env["TOHAKU_SOURCE_PORT"] = port
    with pytest.raises(CdcError):
        load_settings(env)


@pytest.mark.parametrize("value", ["", "\n", "one\ntwo", "one\n\n"])
def test_bad_password(env, value):
    Path(env["TOHAKU_SOURCE_PASSWORD_FILE"]).write_text(value)
    with pytest.raises(CdcError):
        load_settings(env)


@pytest.mark.parametrize("value", ["bad-name", "UPPER", "x" * 64])
def test_bad_slot(env, value):
    env["TOHAKU_SLOT_NAME"] = value
    with pytest.raises(CdcError):
        load_settings(env)


def test_test_guard(env):
    s = load_settings(env)
    with pytest.raises(CdcError):
        assert_test_target(s, "r1")
    s = replace(
        s,
        source_database="demo_test",
        test_run_id="r1",
        connector_name="tohaku-payments-cdc-r1",
        slot_name="tohaku_payments_cdc_r1",
        publication_name="tohaku_payments_pub_r1",
        topic_prefix="tohaku.oltp.r1",
    )
    assert_test_target(s, "r1")
    with pytest.raises(CdcError):
        assert_test_target(s, "r2")


@pytest.mark.parametrize(
    "value,expected",
    [("password", "password"), ("password\r\n", "password"), ("  $:#= \n", "  $:#= ")],
)
def test_password_newlines(env, value, expected):
    p = Path(env["TOHAKU_SOURCE_PASSWORD_FILE"])
    p.write_bytes(value.encode())
    assert read_password(p) == expected


def test_each_resource_owned(env):
    s = replace(
        load_settings(env),
        source_database="demo_test",
        test_run_id="r1",
        connector_name="tohaku-payments-cdc-r1",
        slot_name="tohaku_payments_cdc_r1",
        publication_name="tohaku_payments_pub_r1",
        topic_prefix="tohaku.oltp.r1",
    )
    for field in ("connector_name", "slot_name", "publication_name", "topic_prefix"):
        with pytest.raises(CdcError):
            assert_test_target(replace(s, **{field: "foreign"}), "r1")


def test_cli_check_config(env, monkeypatch, capsys):
    from tohaku_cdc.cli import main

    for name, value in env.items():
        monkeypatch.setenv(name, value)
    assert main(["check-config"]) == 0
    assert "Configuration valid" in capsys.readouterr().out
    monkeypatch.delenv("TOHAKU_SOURCE_HOST")
    assert main(["check-config"]) == 2
    assert "p$a#ss" not in capsys.readouterr().out


def test_blank_optional_settings_are_absent(env):
    env.update(
        {"TOHAKU_ADMIN_USER": "", "TOHAKU_ADMIN_PASSWORD_FILE": "", "TOHAKU_TEST_RUN_ID": ""}
    )
    settings = load_settings(env)
    assert settings.admin_user is None
    assert settings.admin_password_file is None
    assert settings.test_run_id is None


def test_registry_url_default_and_override(env):
    s = load_settings(env)
    assert s.registry_url == "http://registry:8080"
    assert s.ccompat_url == "http://registry:8080/apis/ccompat/v7"
    env["TOHAKU_REGISTRY_URL"] = "http://r:1/"
    assert load_settings(env).ccompat_url == "http://r:1/apis/ccompat/v7"
