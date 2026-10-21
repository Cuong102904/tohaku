"""Exercise bootstrap against CLI output fixtures without changing Kafka topics."""

from pathlib import Path
import subprocess

import pytest


@pytest.mark.parametrize(
    "partitions,replicas,accepted", [(1, 1, True), (10, 1, False), (11, 1, False), (1, 10, False)]
)
def test_bootstrap_requires_exact_topology(tmp_path, monkeypatch, partitions, replicas, accepted):
    topics = tmp_path / "topics.sh"
    topics.write_text("""#!/bin/bash
if [[ " $* " == *" --describe "* ]]; then
  printf 'Topic: fixture\tPartitionCount: %s\tReplicationFactor: %s\tConfigs: cleanup.policy=compact\n' "$FIXTURE_PARTITIONS" "$FIXTURE_REPLICAS"
fi
""")
    configs = tmp_path / "configs.sh"
    configs.write_text("""#!/bin/bash
if [[ " $* " == *"tohaku-connect-"* ]]; then
  echo 'cleanup.policy=compact sensitive=false'
else
  echo 'cleanup.policy=delete sensitive=false retention.ms=604800000 sensitive=false'
fi
""")
    topics.chmod(0o755)
    configs.chmod(0o755)
    root = Path(__file__).resolve().parents[5]
    script = (root / "infra/services/kafka/init-topics.sh").read_text()
    script = script.replace("/opt/kafka/bin/kafka-topics.sh", str(topics))
    script = script.replace("/opt/kafka/bin/kafka-configs.sh", str(configs))
    monkeypatch.setenv("FIXTURE_PARTITIONS", str(partitions))
    monkeypatch.setenv("FIXTURE_REPLICAS", str(replicas))
    result = subprocess.run(["bash", "-c", script], capture_output=True, text=True)
    assert (result.returncode == 0) is accepted, result.stderr
    if not accepted:
        assert "Topic topology mismatch: tohaku-connect-configs" in result.stderr
