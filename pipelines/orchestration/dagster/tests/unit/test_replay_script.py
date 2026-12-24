"""Unit tests for pipelines/ingestion/iceberg-sink/scripts/replay.sh against a stub Connect API."""

import json
import os
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

REPO = Path(__file__).resolve().parents[5]
REPLAY_SCRIPT = REPO / "pipelines" / "ingestion" / "iceberg-sink" / "scripts" / "replay.sh"


def _run_with_stub_connect(status_sequence: list[tuple[str, str]]):
    """Run replay.sh against a local Connect REST stub returning ``status_sequence`` on GET /status."""
    requests_seen: list[tuple[str, str, dict | None]] = []
    status_iter = iter(status_sequence)
    lock = threading.Lock()
    current_offset = 10

    class Handler(BaseHTTPRequestHandler):
        def _send_json(self, code: int, payload: dict) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802
            with lock:
                requests_seen.append(("GET", self.path, None))
                if self.path.endswith("/offsets"):
                    self._send_json(
                        200,
                        {
                            "offsets": [
                                {
                                    "partition": {
                                        "kafka_topic": "cdc.public.payment_intent",
                                        "kafka_partition": 0,
                                    },
                                    "offset": {"kafka_offset": current_offset},
                                }
                            ]
                        },
                    )
                    return
                if self.path.endswith("/status"):
                    conn_state, task_state = next(status_iter, status_sequence[-1])
                    self._send_json(
                        200,
                        {
                            "connector": {"state": conn_state},
                            "tasks": [{"id": 0, "state": task_state}],
                        },
                    )
                    return
            self._send_json(404, {"error": "not found"})

        def do_PUT(self) -> None:  # noqa: N802
            with lock:
                requests_seen.append(("PUT", self.path, None))
            self._send_json(202, {})

        def do_PATCH(self) -> None:  # noqa: N802
            nonlocal current_offset
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            payload = json.loads(raw.decode("utf-8")) if raw else None
            with lock:
                requests_seen.append(("PATCH", self.path, payload))
                if payload and payload.get("offsets"):
                    current_offset = payload["offsets"][0]["offset"]["kafka_offset"]
            self._send_json(200, payload or {})

        def log_message(self, format: str, *args: object) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        env = {
            **os.environ,
            "CONNECT_URL": f"http://127.0.0.1:{server.server_port}",
            "REPLAY_TIMEOUT_S": "15",
        }
        result = subprocess.run(
            [
                "bash",
                str(REPLAY_SCRIPT),
                "tohaku-iceberg-cdc",
                "cdc.public.payment_intent",
                "0",
                "5",
            ],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    return result, requests_seen


def test_replay_waits_past_running_failed_until_stopped_then_resumes():
    result, requests_seen = _run_with_stub_connect(
        [
            ("RUNNING", "FAILED"),
            ("STOPPED", "FAILED"),
            ("RUNNING", "RUNNING"),
        ]
    )
    assert result.returncode == 0, result.stderr
    assert [(m, p) for m, p, _ in requests_seen] == [
        ("GET", "/connectors/tohaku-iceberg-cdc/offsets"),
        ("PUT", "/connectors/tohaku-iceberg-cdc/stop"),
        ("GET", "/connectors/tohaku-iceberg-cdc/status"),
        ("GET", "/connectors/tohaku-iceberg-cdc/status"),
        ("PATCH", "/connectors/tohaku-iceberg-cdc/offsets"),
        ("PUT", "/connectors/tohaku-iceberg-cdc/resume"),
        ("GET", "/connectors/tohaku-iceberg-cdc/status"),
        ("GET", "/connectors/tohaku-iceberg-cdc/offsets"),
    ]
    patch_req = next(payload for m, _, payload in requests_seen if m == "PATCH")
    assert patch_req == {
        "offsets": [
            {
                "partition": {"kafka_topic": "cdc.public.payment_intent", "kafka_partition": 0},
                "offset": {"kafka_offset": 5},
            }
        ]
    }


def test_replay_fails_when_task_is_failed_during_wait_for_running():
    result, requests_seen = _run_with_stub_connect(
        [
            ("STOPPED", "FAILED"),
            ("RUNNING", "FAILED"),
        ]
    )
    assert result.returncode == 1
    assert "FAILED" in result.stderr
    assert any(m == "PATCH" for m, _, _ in requests_seen)
