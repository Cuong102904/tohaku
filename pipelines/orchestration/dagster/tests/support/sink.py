"""Run-scoped Iceberg sink connector on the shared Kafka Connect, for integration tests.

Everything the fixture creates carries the run id (connector, control topic, consumer groups),
and ``delete`` removes only those, so concurrent runs and the production sink are untouched.
"""

import json
import os
import subprocess
import time
from pathlib import Path

import httpx

from tohaku_lake import trino
from tohaku_lake.settings import Settings

from . import disruptive
from .runid import require_run_id

REPO = Path(__file__).resolve().parents[5]
RENDER = REPO / "pipelines" / "ingestion" / "iceberg-sink" / "scripts" / "render.sh"
COMMIT_MS = 60000  # test connectors commit every minute; production uses 300000
_CONNECT_CONTAINER_SERVICE = "connect"
# The overlay mounts the sink secret; every compose call touching connect must include it.
_COMPOSE = [
    "docker",
    "compose",
    "-f",
    "docker-compose.yml",
    "-f",
    "infra/services/kafka-connect/lake.compose.yml",
]


class SinkFixture:
    def __init__(
        self,
        run_id: str,
        settings: Settings | None = None,
        commit_ms: int = COMMIT_MS,
        overrides: dict[str, str] | None = None,
    ) -> None:
        """``overrides``: connector properties set on top of the rendered template (tests only,
        e.g. smaller S3 multipart parts)."""
        self.run_id = require_run_id(run_id)
        self._settings = settings or Settings.from_env()
        self._commit_ms = commit_ms
        self._overrides = dict(overrides or {})
        self._connect = self._settings.connect_url.rstrip("/")

    # -- naming ---------------------------------------------------------------------------------

    @property
    def topic_prefix(self) -> str:
        return f"{self._settings.topic_prefix}.{self.run_id}"

    @property
    def namespace(self) -> str:
        """The run's ``raw`` namespace (same name as ``LakeFixture.raw_namespace``)."""
        return f"test_{self.run_id}_raw"

    @property
    def suffix(self) -> str:
        return f"test-{self.run_id}"

    @property
    def name(self) -> str:
        return f"tohaku-iceberg-{self.suffix}"

    @property
    def control_topic(self) -> str:
        return f"tohaku-iceberg-control-test-{self.run_id}"

    def raw_table(self, table: str) -> str:
        """Fully qualified Trino name of the raw table of a source table."""
        return f'iceberg.{self.namespace}."{table}"'

    # -- lifecycle ------------------------------------------------------------------------------

    def render(self) -> dict:
        env = {**os.environ, "COMMIT_MS": str(self._commit_ms)}
        result = subprocess.run(
            [
                "bash",
                str(RENDER),
                self.topic_prefix,
                self.namespace,
                self.suffix,
                self.control_topic,
            ],
            capture_output=True,
            text=True,
            check=True,
            env=env,
        )
        return {**json.loads(result.stdout), **self._overrides}

    def _admin(self):
        from confluent_kafka.admin import AdminClient

        return AdminClient({"bootstrap.servers": self._settings.kafka_bootstrap})

    def _create_control_topic(self) -> None:
        from confluent_kafka import KafkaException
        from confluent_kafka.admin import NewTopic

        admin = self._admin()  # keep a reference: a collected client fails pending futures
        futures = admin.create_topics(
            [
                NewTopic(
                    self.control_topic,
                    num_partitions=1,
                    replication_factor=1,
                    config={"cleanup.policy": "delete"},
                )
            ]
        )
        for future in futures.values():
            try:
                future.result(30)
            except KafkaException as error:
                if error.args[0].name() != "TOPIC_ALREADY_EXISTS":
                    raise

    def register(self, wait_running_s: float = 90) -> None:
        """Create the control topic, PUT the rendered config and wait for the task to run."""
        self._create_control_topic()
        config = self.render()
        config.pop("name")
        response = httpx.put(
            f"{self._connect}/connectors/{self.name}/config", json=config, timeout=60
        )
        response.raise_for_status()
        deadline = time.monotonic() + wait_running_s
        while time.monotonic() < deadline:
            state = self.task_states()
            if state and all(s == "RUNNING" for s in state):
                return
            if "FAILED" in state:
                raise RuntimeError(f"sink task failed: {self.task_trace()}")
            time.sleep(2)
        raise TimeoutError(f"sink {self.name} not RUNNING after {wait_running_s}s: {state}")

    def delete(self) -> None:
        """Remove this run's connector, control topic and consumer groups; all best-effort."""
        try:
            httpx.delete(f"{self._connect}/connectors/{self.name}", timeout=60)
        except httpx.HTTPError:
            pass
        admin = self._admin()
        for future in admin.delete_topics([self.control_topic]).values():
            try:
                future.result(30)
            except Exception:  # already gone is fine
                pass
        groups = [f"connect-{self.name}", f"cg-control-{self.name}"]
        for future in admin.delete_consumer_groups(groups).values():
            try:
                future.result(30)
            except Exception:  # group may not exist or may still be rebalancing
                pass

    # -- state ----------------------------------------------------------------------------------

    def status(self) -> dict | None:
        response = httpx.get(f"{self._connect}/connectors/{self.name}/status", timeout=30)
        return None if response.status_code == 404 else response.json()

    def task_states(self) -> list[str]:
        status = self.status()
        return [] if not status else [task["state"] for task in status.get("tasks", [])]

    def task_trace(self) -> str:
        status = self.status() or {}
        return "\n".join(task.get("trace", "") for task in status.get("tasks", []))[:2000]

    def wait_commit(self, table: str, min_rows: int, timeout_s: float = 420) -> int:
        """Poll Trino until ``table`` (raw table name, e.g. ``payment_attempt``) has at
        least ``min_rows`` rows; the sink commits every commit interval. Returns the row count.
        """
        qualified = f'iceberg.{self.namespace}."{table}"'
        deadline = time.monotonic() + timeout_s
        count = 0
        while time.monotonic() < deadline:
            if "FAILED" in self.task_states():
                raise RuntimeError(f"sink task failed: {self.task_trace()}")
            try:
                count = int(trino.query(f"SELECT count(*) FROM {qualified}")[0][0])
            except Exception:  # table not created yet (first commit pending)
                count = 0
            if count >= min_rows:
                return count
            time.sleep(5)
        raise TimeoutError(f"{qualified}: {count} rows after {timeout_s}s, wanted {min_rows}")

    # -- fault injection (used by later slices) -------------------------------------------------

    def restart_connector(self, name: str | None = None) -> None:
        """Graceful stop and start of the connector and its tasks through the Connect REST API.

        No in-flight commit is interrupted; use ``kill_connect_task`` to test crash recovery.
        """
        response = httpx.post(
            f"{self._connect}/connectors/{name or self.name}/restart",
            params={"includeTasks": "true", "onlyFailed": "false"},
            timeout=60,
        )
        response.raise_for_status()

    def kill_connect_task(self, name: str | None = None, timeout_s: float = 240) -> None:
        """SIGKILL the whole Connect worker, restart it and wait until ``name`` runs again.

        A real crash: in-flight commits are cut off, uncommitted offsets and control-topic
        state must be recovered. It kills every connector on the worker, not only ``name``
        (production Debezium and sink included), so it needs ``TOHAKU_ALLOW_DISRUPTIVE_TESTS=1``.
        The container is started again as it was (``start``, never ``up``): ``up`` could
        recreate it from a different set of compose files (e.g. without the source overlay).
        """
        disruptive.require("SIGKILL the shared Connect worker")
        name = name or self.name
        subprocess.run(
            [*_COMPOSE, "kill", "-s", "SIGKILL", _CONNECT_CONTAINER_SERVICE],
            cwd=REPO,
            check=True,
            capture_output=True,
        )
        subprocess.run(
            [*_COMPOSE, "start", _CONNECT_CONTAINER_SERVICE],
            cwd=REPO,
            check=True,
            capture_output=True,
        )
        deadline = time.monotonic() + timeout_s
        states: list[str] = []
        while time.monotonic() < deadline:
            try:
                response = httpx.get(f"{self._connect}/connectors/{name}/status", timeout=5)
                if response.status_code == 200:
                    status = response.json()
                    states = [status["connector"]["state"]] + [
                        task["state"] for task in status.get("tasks", [])
                    ]
                    if len(states) > 1 and all(s == "RUNNING" for s in states):
                        return
            except httpx.HTTPError:
                pass  # REST not up yet
            time.sleep(3)
        raise TimeoutError(f"{name} not RUNNING {timeout_s}s after SIGKILL: {states}")

    def restart_connect(self, timeout_s: float = 180) -> None:
        """Restart the whole Connect worker (container) and wait for its REST API. Disruptive:
        needs ``TOHAKU_ALLOW_DISRUPTIVE_TESTS=1``."""
        disruptive.require("restart the shared Connect worker")
        subprocess.run(
            [*_COMPOSE, "restart", _CONNECT_CONTAINER_SERVICE],
            cwd=REPO,
            check=True,
            capture_output=True,
        )
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            try:
                if httpx.get(f"{self._connect}/connectors", timeout=5).status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(3)
        raise TimeoutError("Connect REST API did not come back")
