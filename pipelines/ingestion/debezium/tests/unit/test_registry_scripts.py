"""registry-backup.sh and registry-restore.sh with stubbed docker/uv: ordering, URL source and project guards."""

import os
import stat
import subprocess
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"


@pytest.fixture
def stubs(tmp_path):
    """Fake docker and uv on PATH that log every call into one file."""
    bin_dir, log = tmp_path / "bin", tmp_path / "calls.log"
    bin_dir.mkdir()
    (bin_dir / "docker").write_text("""#!/usr/bin/env bash
case "$*" in
  *" port registry 8080"*) echo "0.0.0.0:28081" ;;
  *pg_dump*) echo "pg_dump" >> "$STUB_LOG"; echo "-- dump" ;;
  *"select count(*)"*) echo 0 ;;
  *) echo "docker $*" >> "$STUB_LOG" ;;
esac
""")
    (bin_dir / "uv").write_text("""#!/usr/bin/env bash
echo "registry-meta url=$TOHAKU_REGISTRY_URL" >> "$STUB_LOG"
while [[ $# -gt 0 ]]; do [[ $1 == --output ]] && echo '{"max_id": 1}' > "$2"; shift; done
""")
    for f in bin_dir.iterdir():
        f.chmod(f.stat().st_mode | stat.S_IEXEC)
    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "STUB_LOG": str(log),
        "TOHAKU_BACKUP_DIR": str(tmp_path / "backups"),
        "TOHAKU_REGISTRY_URL": "http://wrong-registry:1",
    }
    return env, log, tmp_path


def run(script, env, *args):
    return subprocess.run(
        ["bash", str(SCRIPTS / script), *args], env=env, capture_output=True, text=True
    )


def test_backup_records_metadata_before_the_dump_from_the_dumped_project(stubs):
    env, log, tmp = stubs
    result = run("registry-backup.sh", env, "tohaku-cdc-test-x")
    assert result.returncode == 0, result.stderr
    calls = log.read_text().splitlines()
    # Metadata first: a schema registered during the dump can only make the backup look stale, never fresh.
    assert calls[0] == "registry-meta url=http://127.0.0.1:28081" and calls[1] == "pg_dump"
    dumps = list((tmp / "backups").glob("*.sql"))
    assert len(dumps) == 1 and (tmp / "backups" / (dumps[0].name + ".meta.json")).exists()
    assert stat.S_IMODE(dumps[0].stat().st_mode) == 0o600


def test_backup_rejects_bad_project_names(stubs):
    env, log, _ = stubs
    assert run("registry-backup.sh", env, "../etc").returncode == 2
    assert not log.exists()


def test_restore_main_override_accepts_only_the_main_project(stubs):
    env, log, tmp = stubs
    dump = tmp / "d.sql"
    dump.write_text("-- dump")
    assert run("registry-restore.sh", env, str(dump), "tohaku-cdc").returncode == 2
    assert (
        run(
            "registry-restore.sh",
            {**env, "TOHAKU_RESTORE_MAIN": "1"},
            str(dump),
            "some-other-project",
        ).returncode
        == 2
    )
    assert (
        run(
            "registry-restore.sh", {**env, "TOHAKU_RESTORE_MAIN": "1"}, str(dump), "tohaku-cdc"
        ).returncode
        == 0
    )
    assert run("registry-restore.sh", env, str(dump), "tohaku-cdc-test-x").returncode == 0
