"""Quarantine copy of a record the sink cannot read, kept before replay.sh skips it (spec
2026-11-12 section 5.1 item 5)."""

import base64
import json
from pathlib import Path

import pytest

from tohaku_lake.quarantine import QuarantineError, _ranges, copy_range, main, record_paths, save


class FakeMessage:
    def __init__(self, offset: int = 42, error=None):
        self._offset = offset
        self._error = error

    def error(self):
        return self._error

    def topic(self):
        return "tohaku.oltp.public.payment_attempt"

    def partition(self):
        return 0

    def offset(self):
        return self._offset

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


def _saved(root: Path) -> list[int]:
    return sorted(int(p.stem.split("-")[1]) for p in root.rglob("*.json"))


def test_copy_range_copies_every_record(tmp_path: Path):
    copied, gaps = copy_range((FakeMessage(o) for o in range(10, 15)), 10, 15, tmp_path)
    assert (copied, gaps) == (5, [])
    assert _saved(tmp_path) == [10, 11, 12, 13, 14]


def test_copy_range_reports_transaction_marker_gaps(tmp_path: Path):
    # read_committed never returns offsets 12 (commit marker) and 13-14 (aborted batch).
    stream = (FakeMessage(o) for o in [10, 11, 15, 16])
    copied, gaps = copy_range(stream, 10, 17, tmp_path)
    assert (copied, gaps) == (4, [12, 13, 14])
    assert _saved(tmp_path) == [10, 11, 15, 16]


def test_copy_range_gap_at_the_end_stops_at_the_next_record(tmp_path: Path):
    copied, gaps = copy_range((FakeMessage(o) for o in [10, 13]), 10, 12, tmp_path)
    assert (copied, gaps) == (1, [11])
    assert _saved(tmp_path) == [10]  # 13 is past the range: not copied


def test_copy_range_fails_when_a_record_cannot_be_read(tmp_path: Path):
    with pytest.raises(QuarantineError):
        copy_range(iter([FakeMessage(10), None]), 10, 12, tmp_path)
    with pytest.raises(QuarantineError):
        copy_range(iter([FakeMessage(10, error="broker down")]), 10, 12, tmp_path)
    with pytest.raises(QuarantineError):
        copy_range(iter([FakeMessage(10)]), 10, 12, tmp_path)


def test_copy_range_ignores_records_before_the_start(tmp_path: Path):
    copied, gaps = copy_range((FakeMessage(o) for o in [9, 10]), 10, 11, tmp_path)
    assert (copied, gaps) == (1, [])


def test_ranges():
    assert _ranges([3, 4, 5, 9, 11, 12]) == "3-5,9,11-12"


def test_main_fails_without_kafka(tmp_path: Path, capsys, monkeypatch):
    monkeypatch.setattr("tohaku_lake.quarantine.READ_TIMEOUT_S", 1.0)
    code = main(["t.x", "0", "5", "--root", str(tmp_path), "--bootstrap", "127.0.0.1:1"])
    assert code == 1
    assert "quarantine: t.x[0]" in capsys.readouterr().err
    assert not list(tmp_path.rglob("*"))
