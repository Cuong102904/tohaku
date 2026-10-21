import json
import shutil
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[5]


def _cdc_tools_volumes(tmp_path, admin_file):
    if shutil.which("docker") is None:
        pytest.skip("docker CLI not available")
    source = tmp_path / "source-password"
    source.write_text("x")
    env = tmp_path / "env"
    lines = [
        f"TOHAKU_SOURCE_PASSWORD_FILE={source}",
        f"TOHAKU_CONNECT_SECRET_FILE={source}",
        "TOHAKU_SOURCE_NETWORK=demo_net",
        "TOHAKU_SOURCE_HOST=demo",
        "TOHAKU_SOURCE_DATABASE=d_test",
    ]
    if admin_file:
        lines.append(f"TOHAKU_ADMIN_PASSWORD_FILE={admin_file}")
    env.write_text("\n".join(lines) + "\n")
    out = subprocess.run(
        [
            "docker",
            "compose",
            "--env-file",
            str(env),
            "-f",
            str(REPO / "docker-compose.yml"),
            "-f",
            str(REPO / "infra/services/kafka-connect/source-network.compose.yml"),
            "--profile",
            "tools",
            "config",
            "--format",
            "json",
            "cdc-tools",
        ],
        capture_output=True,
        text=True,
        check=True,
        cwd=tmp_path,
    ).stdout
    return {(v["source"], v["target"]) for v in json.loads(out)["services"]["cdc-tools"]["volumes"]}


def test_overlay_mounts_admin_password_for_bootstrap(tmp_path):
    admin = tmp_path / "admin-password"
    admin.write_text("x")
    assert (str(admin), str(admin)) in _cdc_tools_volumes(tmp_path, admin)


def test_overlay_without_admin_password_still_renders(tmp_path):
    targets = {t for _, t in _cdc_tools_volumes(tmp_path, None)}
    assert str(tmp_path / "source-password") in targets
