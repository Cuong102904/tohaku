import pytest

from tohaku_cdc.settings import CdcError, assert_test_target, load_settings, read_secret

REQUIRED = [
    "TOHAKU_SOURCE_HOST",
    "TOHAKU_SOURCE_DATABASE",
    "TOHAKU_SOURCE_USER",
    "TOHAKU_SOURCE_PASSWORD_FILE",
]


def test_load_settings_applies_documented_defaults(valid_env):
    s = load_settings(valid_env)
    assert s.source_host == "oltp"
    assert s.source_port == 5432
    assert s.source_sslmode == "disable"
    assert s.connect_url == "http://connect:8083"
    assert s.kafka_bootstrap == "kafka:9092"
    assert s.connector_name == "tohaku-payments-cdc"
    assert s.slot_name == "tohaku_payments_cdc"
    assert s.publication_name == "tohaku_payments_pub"
    assert s.topic_prefix == "tohaku.oltp"
    assert s.admin_user is None and s.admin_password_file is None
    assert s.test_run_id is None


def test_environment_overrides_defaults(valid_env):
    env = {**valid_env, "TOHAKU_SOURCE_PORT": "6543", "TOHAKU_SLOT_NAME": "other_slot"}
    s = load_settings(env)
    assert s.source_port == 6543
    assert s.slot_name == "other_slot"


@pytest.mark.parametrize("name", REQUIRED)
def test_missing_required_variable_is_rejected(valid_env, name):
    del valid_env[name]
    with pytest.raises(CdcError) as exc:
        load_settings(valid_env)
    assert exc.value.code == "CONFIG_MISSING"
    assert name in exc.value.public_message


def test_empty_value_counts_as_unset(valid_env):
    with pytest.raises(CdcError) as exc:
        load_settings({**valid_env, "TOHAKU_SOURCE_HOST": ""})
    assert exc.value.code == "CONFIG_MISSING"
    assert load_settings({**valid_env, "TOHAKU_SOURCE_PORT": ""}).source_port == 5432


@pytest.mark.parametrize("host", ["localhost", "LocalHost", "127.0.0.1", "127.0.0.2", "::1"])
def test_loopback_source_host_is_rejected(valid_env, host):
    with pytest.raises(CdcError) as exc:
        load_settings({**valid_env, "TOHAKU_SOURCE_HOST": host})
    assert exc.value.code == "CONFIG_INVALID"
    assert "loopback" in exc.value.public_message


@pytest.mark.parametrize("port", ["0", "65536", "-1", "abc"])
def test_port_outside_1_to_65535_is_rejected(valid_env, port):
    with pytest.raises(CdcError) as exc:
        load_settings({**valid_env, "TOHAKU_SOURCE_PORT": port})
    assert exc.value.code == "CONFIG_INVALID"


@pytest.mark.parametrize("name", ["bad'name", "Has-Dash", "UPPER", "x" * 64])
def test_unsafe_slot_or_publication_name_is_rejected(valid_env, name):
    for var in ("TOHAKU_SLOT_NAME", "TOHAKU_PUBLICATION_NAME"):
        with pytest.raises(CdcError) as exc:
            load_settings({**valid_env, var: name})
        assert exc.value.code == "CONFIG_INVALID"
        assert var in exc.value.public_message


def test_read_secret_strips_only_one_trailing_newline(tmp_path):
    p = tmp_path / "pw"
    p.write_text("pw\n\n", encoding="utf-8")
    assert read_secret(p) == "pw\n"


def test_read_secret_keeps_special_characters(tmp_path):
    p = tmp_path / "pw"
    p.write_text("p#:=\\w ü\n", encoding="utf-8")
    assert read_secret(p) == "p#:=\\w ü"


@pytest.mark.parametrize("content", ["", "\n"])
def test_read_secret_rejects_empty_file(tmp_path, content):
    p = tmp_path / "pw"
    p.write_text(content, encoding="utf-8")
    with pytest.raises(CdcError) as exc:
        read_secret(p)
    assert exc.value.code == "CONFIG_INVALID"


def test_read_secret_reports_missing_file(tmp_path):
    with pytest.raises(CdcError) as exc:
        read_secret(tmp_path / "absent")
    assert exc.value.code == "CONFIG_INVALID"


def _test_env(valid_env, **overrides):
    env = {
        **valid_env,
        "TOHAKU_SOURCE_DATABASE": "psp_test",
        "TOHAKU_SLOT_NAME": "tohaku_r1_cdc",
        "TOHAKU_PUBLICATION_NAME": "tohaku_r1_pub",
        "TOHAKU_CONNECTOR_NAME": "tohaku-r1-cdc",
        "TOHAKU_TOPIC_PREFIX": "tohaku.r1",
        "TOHAKU_TEST_RUN_ID": "r1",
    }
    env.update(overrides)
    return load_settings(env)


def test_assert_test_target_accepts_a_fully_namespaced_run(valid_env):
    assert_test_target(_test_env(valid_env), "r1")


@pytest.mark.parametrize(
    "override",
    [
        {"TOHAKU_SOURCE_DATABASE": "psp"},
        {"TOHAKU_SLOT_NAME": "tohaku_payments_cdc"},
        {"TOHAKU_PUBLICATION_NAME": "tohaku_payments_pub"},
        {"TOHAKU_CONNECTOR_NAME": "tohaku-payments-cdc"},
        {"TOHAKU_TOPIC_PREFIX": "tohaku.oltp"},
        {"TOHAKU_TEST_RUN_ID": "r2"},
    ],
)
def test_assert_test_target_rejects_anything_outside_the_run(valid_env, override):
    with pytest.raises(CdcError) as exc:
        assert_test_target(_test_env(valid_env, **override), "r1")
    assert exc.value.code == "UNSAFE_TARGET"


@pytest.mark.parametrize("run_id", ["", "Bad-Id", "x" * 25])
def test_assert_test_target_rejects_malformed_run_id(valid_env, run_id):
    with pytest.raises(CdcError) as exc:
        assert_test_target(_test_env(valid_env), run_id)
    assert exc.value.code == "UNSAFE_TARGET"


def test_assert_test_target_requires_the_run_id_as_a_whole_token(valid_env):
    # "a" occurs inside the default production names, but only as part of other words.
    s = _test_env(
        valid_env,
        TOHAKU_TEST_RUN_ID="a",
        TOHAKU_SLOT_NAME="tohaku_payments_cdc",
        TOHAKU_PUBLICATION_NAME="tohaku_payments_pub",
        TOHAKU_CONNECTOR_NAME="tohaku-payments-cdc",
        TOHAKU_TOPIC_PREFIX="tohaku.oltp",
    )
    with pytest.raises(CdcError) as exc:
        assert_test_target(s, "a")
    assert exc.value.code == "UNSAFE_TARGET"
