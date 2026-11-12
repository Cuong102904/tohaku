"""Quarantine copy of a record the sink cannot read, kept before replay.sh skips it (spec
2026-11-12 section 5.1 item 5)."""

import base64
import json
from pathlib import Path

from tohaku_lake.quarantine import record_paths, save


class FakeMessage:
    def topic(self):
        return "tohaku.oltp.public.payment_attempt"

    def partition(self):
        return 0

    def offset(self):
        return 42

    def key(self):
        return b"\x00\x00\x00\x00\x01key"

    def value(self):
        return b"\x00\x00\x00\x00\x02\xffbroken"

    def timestamp(self):
        return (1, 1_762_934_400_000)

    def headers(self):
        return [("h1", b"\x01\x02")]


def test_record_paths(tmp_path: Path):
    key, value, meta = record_paths(tmp_path, "t.x", 3, 17)
    assert key == tmp_path / "t.x" / "3-17.key.bin"
    assert value == tmp_path / "t.x" / "3-17.value.bin"
    assert meta == tmp_path / "t.x" / "3-17.json"


def test_save_writes_three_files(tmp_path: Path):
    meta_path = save(FakeMessage(), tmp_path)
    key, value, meta = record_paths(tmp_path, "tohaku.oltp.public.payment_attempt", 0, 42)
    assert meta_path == meta
    assert key.read_bytes() == b"\x00\x00\x00\x00\x01key"
    assert value.read_bytes() == b"\x00\x00\x00\x00\x02\xffbroken"
    document = json.loads(meta.read_text())
    assert document["topic"] == "tohaku.oltp.public.payment_attempt"
    assert (document["partition"], document["offset"]) == (0, 42)
    assert document["timestamp_ms"] == 1_762_934_400_000
    assert document["headers"] == [
        {"key": "h1", "value_b64": base64.b64encode(b"\x01\x02").decode()}
    ]


def test_save_is_atomic(tmp_path: Path):
    save(FakeMessage(), tmp_path)
    assert not list(tmp_path.rglob("*.tmp"))
