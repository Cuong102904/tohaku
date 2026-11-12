"""HEAD an object on RustFS from the host with the sink's key (SigV4 through curl; the credential
goes through curl's stdin, never the command line)."""

import os
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[5]
SINK_SECRET = REPO / ".secrets" / "iceberg-sink.properties"


def _sink_keys() -> tuple[str, str]:
    values = dict(
        line.split("=", 1) for line in SINK_SECRET.read_text().splitlines() if "=" in line
    )
    return values["access-key"].strip(), values["secret-key"].strip()


def head(file_path: str) -> subprocess.CompletedProcess:
    """HEAD ``s3://bucket/key``; the result's stdout holds the status line and headers."""
    bucket_key = file_path.removeprefix("s3://")
    access, secret = _sink_keys()
    port = os.environ.get("TOHAKU_RUSTFS_PORT", "19000")
    return subprocess.run(
        [
            "curl",
            "-sS",
            "-I",
            "--aws-sigv4",
            "aws:amz:us-east-1:s3",
            "-K",
            "-",
            f"http://127.0.0.1:{port}/{bucket_key}",
        ],
        input=f'user = "{access}:{secret}"\n',
        capture_output=True,
        text=True,
        check=True,
    )


def exists(file_path: str) -> bool:
    status = head(file_path).stdout.splitlines()[:1]
    return bool(status) and " 200" in status[0]


def etag(file_path: str) -> str:
    result = head(file_path)
    for line in result.stdout.splitlines():
        if line.lower().startswith("etag:"):
            return line.split(":", 1)[1].strip().strip('"')
    raise AssertionError(f"no ETag in HEAD answer: {result.stdout.splitlines()[:1]}")
