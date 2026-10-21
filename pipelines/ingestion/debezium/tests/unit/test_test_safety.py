from dataclasses import replace
from pathlib import Path

import pytest
from support import TestContext, validate_handoff

from tohaku_cdc.settings import CdcError, Settings


def settings():
    return Settings(
        "source",
        5432,
        "payments_test",
        "reader",
        Path("secret"),
        test_run_id="abc",
        connector_name="tohaku-payments-cdc-abc",
        slot_name="tohaku_payments_cdc_abc",
        publication_name="tohaku_payments_pub_abc",
        topic_prefix="tohaku.oltp.abc",
    )


def test_safe_namespace():
    TestContext(settings(), "abc").assert_safe()


@pytest.mark.parametrize(
    "field,value",
    [
        ("source_database", "dev"),
        ("test_run_id", "other"),
        ("topic_prefix", "tohaku.oltp"),
        ("slot_name", "other"),
        ("publication_name", "other"),
        ("connector_name", "other"),
    ],
)
def test_unsafe_namespace(field, value):
    with pytest.raises(CdcError):
        TestContext(replace(settings(), **{field: value}), "abc").assert_safe()


def test_long_run_rejected():
    with pytest.raises(CdcError):
        TestContext(settings(), "a" * 25).assert_safe()


def test_handoff_missing_or_mismatch(tmp_path):
    with pytest.raises(CdcError, match="handoff"):
        validate_handoff(settings(), None)
    file = tmp_path / "handoff.json"
    file.write_text(
        '{"host":"wrong","port":5432,"database":"payments_test","system_identifier":"1"}'
    )
    with pytest.raises(CdcError, match="handoff"):
        validate_handoff(settings(), file)


def test_mutation_requires_verified_handoff():
    context = TestContext(settings(), "abc")
    with pytest.raises(CdcError, match="verified"):
        context.insert_pair("abc_p", "abc_m")


def test_cleanup_deletes_only_owned_keys():
    context = TestContext(settings(), "abc")
    context.verified = True

    class DB:
        def __init__(self):
            self.calls = []

        def execute(self, query, args=None):
            self.calls.append((str(query), args))
            return self

        def fetchone(self):
            return None

    context.db = DB()
    context.owned = {("abc_p", "abc_m")}
    deleted = []
    context.delete_pair = lambda *key: deleted.append(key)
    context.cleanup()
    assert deleted == [("abc_p", "abc_m")]
    assert all(
        "TRUNCATE" not in query and "DROP DATABASE" not in query for query, _ in context.db.calls
    )


def test_wrapper_blocks_before_docker_without_handoff():
    import os
    import subprocess

    wrapper = Path(__file__).parents[2] / "scripts/test-stack.sh"
    env = {k: v for k, v in os.environ.items() if k != "TOHAKU_SOURCE_HANDOFF_FILE"}
    result = subprocess.run(
        ["bash", str(wrapper), "source"], env=env, capture_output=True, text=True
    )
    assert result.returncode == 3 and "BLOCKED" in result.stderr


def test_database_error_is_sanitized():
    import psycopg
    from support import SafeDatabase

    class Connection:
        def execute(self, *args):
            raise psycopg.DataError("SYNTHETIC_PRIVATE_ROW")

    with pytest.raises(CdcError) as error:
        SafeDatabase(Connection()).execute("SELECT 1")
    assert str(error.value) == "Test source database operation failed"
    assert error.value.__suppress_context__


def test_privacy_failure_subprocess_does_not_print_payload(tmp_path):
    import subprocess
    import sys

    privacy = Path(__file__).parents[1] / "integration/test_privacy.py"
    test = tmp_path / "test_leak.py"
    test.write_text(
        """import sys, pytest
from pathlib import Path
from types import SimpleNamespace
sys.path.insert(0,str(Path(%r).parent))
pytest.register_assert_rewrite('test_privacy')
import test_privacy as module
def test_leak():
    sentinel='PRIVATE_'+'CANARY_719'
    event=SimpleNamespace(raw_key={},raw_value={'data': 'SYNTHETIC_CANARY_'+sentinel})
    context=SimpleNamespace(run_id=sentinel,insert_pair=lambda *a:None,update_attempt=lambda *a,**k:None,events_until=lambda p:[event],decoder=None)
    module.test_excluded_canaries(context,None,SimpleNamespace(text=''))
""".replace("%r", repr(str(privacy)))
    )
    result = subprocess.run(
        [sys.executable, "-m", "pytest", str(test), "-q"], capture_output=True, text=True
    )
    output = result.stdout + result.stderr
    assert result.returncode == 1
    assert "SYNTHETIC_CANARY_PRIVATE_CANARY_719" not in output
    assert "Excluded canary leaked into Kafka" in output


def test_wrapper_pins_endpoints_and_bounds_readiness():
    wrapper = (Path(__file__).parents[2] / "scripts/test-stack.sh").read_text()
    assert (
        wrapper.count(
            '-e "TOHAKU_CONNECT_URL=$TOHAKU_CONNECT_URL" -e TOHAKU_KAFKA_BOOTSTRAP=kafka:9092'
        )
        == 2
    )
    assert "deadline = time.monotonic() + 120" in wrapper
    assert 'core["Labels"]["com.docker.compose.project"]' in wrapper
    assert "docker.sock" not in wrapper


def test_database_subprocess_diagnostics_exclude_row(tmp_path):
    import subprocess
    import sys

    support_dir = Path(__file__).parents[1]
    script = tmp_path / "database_error.py"
    script.write_text(
        """import sys, psycopg
sys.path.insert(0,%r)
from support import SafeDatabase
class DB:
    def execute(self,*args):
        message='PRIVATE_'+'ROW_927'
        raise psycopg.DataError(message)
SafeDatabase(DB()).execute('INSERT')
""".replace("%r", repr(str(support_dir)))
    )
    result = subprocess.run([sys.executable, str(script)], capture_output=True, text=True)
    output = result.stdout + result.stderr
    clean = "PRIVATE_ROW_927" not in output
    assert result.returncode == 1
    assert clean
    assert "Test source database operation failed" in output


def test_wrapper_uses_project_alias_despite_hostile_env(tmp_path):
    import os
    import shutil
    import subprocess

    repository = Path(__file__).resolve().parents[5]
    wrapper = repository / "pipelines/ingestion/debezium/scripts/test-stack.sh"
    overlay = (repository / "infra/services/kafka-connect/source-network.compose.yml").read_text()
    assert 'aliases: ["${COMPOSE_PROJECT_NAME:-tohaku-cdc}-connect"]' in overlay
    # Exercise argument construction without starting any containers or source.
    copied = tmp_path / "pipelines/ingestion/debezium/scripts/test-stack.sh"
    copied.parent.mkdir(parents=True)
    shutil.copyfile(wrapper, copied)
    (tmp_path / ".env").write_text(
        "TOHAKU_CONNECT_URL=http://demo-connect:8083\nTOHAKU_KAFKA_BOOTSTRAP=demo-kafka:9092\n"
    )
    fakebin = tmp_path / "bin"
    fakebin.mkdir()
    (fakebin / "uv").write_text("#!/bin/sh\ncat >/dev/null\n")
    (fakebin / "docker").write_text('#!/bin/sh\nprintf \'%s\\n\' "$*" >> "$TEST_DOCKER_LOG"\n')
    for file in fakebin.iterdir():
        file.chmod(0o755)
    handoff = tmp_path / "handoff.json"
    handoff.write_text("{}")
    log = tmp_path / "docker.log"
    env = dict(
        os.environ,
        PATH=str(fakebin) + os.pathsep + os.environ["PATH"],
        COMPOSE_PROJECT_NAME="tohaku-cdc-test-alias",
        TOHAKU_SOURCE_HANDOFF_FILE=str(handoff),
        TOHAKU_ADMIN_PASSWORD_FILE="secret",
        TOHAKU_SOURCE_PASSWORD_FILE="secret",
        TOHAKU_CONNECT_SECRET_FILE="secret",
        TOHAKU_SOURCE_NETWORK="shared-source",
        TOHAKU_CONNECT_URL="http://demo-connect:8083",
        TOHAKU_KAFKA_BOOTSTRAP="demo-kafka:9092",
        TEST_DOCKER_LOG=str(log),
    )
    result = subprocess.run(
        ["bash", str(copied), "source"], env=env, input="", capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    calls = log.read_text()
    assert calls.count("TOHAKU_CONNECT_URL=http://tohaku-cdc-test-alias-connect:8083") == 2
    assert "demo-connect" not in calls and "demo-kafka" not in calls
    assert "TOHAKU_CONNECT_URL=http://connect:8083" not in calls
