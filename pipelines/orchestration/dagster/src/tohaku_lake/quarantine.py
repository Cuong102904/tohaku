"""Copy Kafka records, byte for byte, to a quarantine directory before replay.sh moves the
Iceberg sink past them (spec 2026-11-12 section 5.1 item 5).

    python -m tohaku_lake.quarantine <topic> <partition> <start> [--end END] [--root DIR] [--bootstrap HOST:PORT]

Copies every record with ``start <= offset < end`` (``end`` defaults to ``start + 1``; ``start``
may be ``earliest``, the partition's low watermark) in one consumer session. For each record it
writes <root>/<topic>/<partition>-<offset>.key.bin, .value.bin and .json (topic, partition,
offset, timestamp, headers). The consumer is read_committed, so offsets held by transaction
markers or aborted records are never returned: they hold no committed data, are reported on
stderr as gaps and need no copy. Exit 1 when a record of the range cannot be read: replay.sh then
refuses to skip anything. The local root (.data/lake/quarantine) is a local-only location;
production keeps the quarantine in a separate bucket (infra/README.md, "Yêu cầu môi trường thật").
"""

import argparse
import base64
import json
import os
import sys
import uuid
from collections.abc import Iterable, Iterator
from pathlib import Path

from .settings import Settings

READ_TIMEOUT_S = 30.0


def record_paths(root: Path, topic: str, partition: int, offset: int) -> tuple[Path, Path, Path]:
    base = root / topic / f"{partition}-{offset}"
    return (
        base.with_name(base.name + ".key.bin"),
        base.with_name(base.name + ".value.bin"),
        base.with_name(base.name + ".json"),
    )


def _write_atomic(path: Path, data: bytes) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def save(message, root: Path) -> Path:
    """Write the three files of ``message`` (a confluent_kafka Message); return the .json path.
    The .json is written last, so its presence means the copy is complete."""
    key_path, value_path, meta_path = record_paths(
        root, message.topic(), message.partition(), message.offset()
    )
    meta_path.parent.mkdir(parents=True, exist_ok=True)
    _write_atomic(key_path, message.key() or b"")
    _write_atomic(value_path, message.value() or b"")
    _, timestamp_ms = message.timestamp()
    document = {
        "topic": message.topic(),
        "partition": message.partition(),
        "offset": message.offset(),
        "timestamp_ms": timestamp_ms,
        "headers": [
            {"key": key, "value_b64": base64.b64encode(value or b"").decode()}
            for key, value in (message.headers() or [])
        ],
    }
    _write_atomic(meta_path, json.dumps(document, indent=2).encode())
    return meta_path


class QuarantineError(RuntimeError):
    """A record of the requested range could not be read."""


def copy_range(messages: Iterable, start: int, end: int, root: Path) -> tuple[int, list[int]]:
    """Save the messages of ``[start, end)`` from ``messages`` (consumed in offset order, ``None``
    for a poll that timed out). Return (records copied, gap offsets). Raise QuarantineError on a
    consumer error or when the stream stops before ``end``."""
    copied, gaps, expected = 0, [], start
    for message in messages:
        if message is None:
            raise QuarantineError(f"no record at offset {expected} within {READ_TIMEOUT_S:.0f}s")
        if message.error():
            raise QuarantineError(f"consumer error at offset {expected}: {message.error()}")
        offset = message.offset()
        if offset < expected:  # replayed by the client after a reconnect: already saved
            continue
        gaps.extend(range(expected, min(offset, end)))
        if offset >= end:
            return copied, gaps
        save(message, root)
        copied += 1
        expected = offset + 1
        if expected >= end:
            return copied, gaps
    raise QuarantineError(f"stream ended before offset {expected}")


def _poll_forever(consumer) -> Iterator:
    while True:
        yield consumer.poll(READ_TIMEOUT_S)


def _quarantine(
    bootstrap: str, topic: str, partition: int, start: int | None, end: int | None, root: Path
) -> tuple[int, int, int, list[int]]:
    """Return (start, end, copied, gaps) once ``[start, end)`` is in the quarantine."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"tohaku-quarantine-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
            # A start below the low watermark (records already removed by retention) reads from
            # the first record still kept; the missing offsets are reported as gaps.
            "auto.offset.reset": "earliest",
        }
    )
    try:
        if start is None:
            start, _high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition), timeout=READ_TIMEOUT_S
            )
        end = start + 1 if end is None else end
        if end <= start:
            return start, end, 0, []
        consumer.assign([TopicPartition(topic, partition, start)])
        copied, gaps = copy_range(_poll_forever(consumer), start, end, root)
        return start, end, copied, gaps
    finally:
        consumer.close()


def _start(value: str) -> int | None:
    if value == "earliest":
        return None
    offset = int(value)
    if offset < 0:
        raise argparse.ArgumentTypeError("offset must be >= 0")
    return offset


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tohaku_lake.quarantine")
    parser.add_argument("topic")
    parser.add_argument("partition", type=int)
    parser.add_argument("start", type=_start, help="first offset, or 'earliest'")
    parser.add_argument("--end", type=int, default=None, help="exclusive; default start + 1")
    parser.add_argument("--root", type=Path, default=Path(".data/lake/quarantine"))
    parser.add_argument("--bootstrap", default=Settings.from_env().kafka_bootstrap)
    args = parser.parse_args(argv)
    try:
        start, end, copied, gaps = _quarantine(
            args.bootstrap, args.topic, args.partition, args.start, args.end, args.root
        )
    except Exception as error:  # noqa: BLE001 - any failure means "do not skip"
        print(f"quarantine: {args.topic}[{args.partition}]: {error}", file=sys.stderr)
        return 1
    if gaps:
        print(
            f"quarantine: {len(gaps)} offsets hold no committed record (transaction markers, "
            f"aborted records or removed by retention), nothing to copy: {_ranges(gaps)}",
            file=sys.stderr,
        )
    print(f"{start} {end} {copied}")
    return 0


def _ranges(offsets: list[int]) -> str:
    parts, first = [], None
    for i, offset in enumerate(offsets):
        first = offset if first is None else first
        if i + 1 == len(offsets) or offsets[i + 1] != offset + 1:
            parts.append(str(first) if first == offset else f"{first}-{offset}")
            first = None
    return ",".join(parts)


if __name__ == "__main__":
    sys.exit(main())
