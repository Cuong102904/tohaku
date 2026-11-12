"""Copy one Kafka record, byte for byte, to a quarantine directory before replay.sh moves the
Iceberg sink past it (spec 2026-11-12 section 5.1 item 5).

    python -m tohaku_lake.quarantine <topic> <partition> <offset> [--root DIR] [--bootstrap HOST:PORT]

Writes <root>/<topic>/<partition>-<offset>.key.bin, .value.bin and .json (topic, partition,
offset, timestamp, headers). Exit 1 when the record cannot be read: replay.sh then refuses to
skip it. The local root (.data/lake/quarantine) is a local-only location; production keeps the
quarantine in a separate bucket (infra/README.md, "Yêu cầu môi trường thật").
"""

import argparse
import base64
import json
import os
import sys
import uuid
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


def _read_one(bootstrap: str, topic: str, partition: int, offset: int):
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"tohaku-quarantine-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
        }
    )
    try:
        consumer.assign([TopicPartition(topic, partition, offset)])
        message = consumer.poll(READ_TIMEOUT_S)
        if message is None or message.error() or message.offset() != offset:
            return None
        return message
    finally:
        consumer.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tohaku_lake.quarantine")
    parser.add_argument("topic")
    parser.add_argument("partition", type=int)
    parser.add_argument("offset", type=int)
    parser.add_argument("--root", type=Path, default=Path(".data/lake/quarantine"))
    parser.add_argument("--bootstrap", default=Settings.from_env().kafka_bootstrap)
    args = parser.parse_args(argv)
    message = _read_one(args.bootstrap, args.topic, args.partition, args.offset)
    if message is None:
        print(
            f"quarantine: cannot read {args.topic}[{args.partition}]@{args.offset}",
            file=sys.stderr,
        )
        return 1
    print(save(message, args.root))
    return 0


if __name__ == "__main__":
    sys.exit(main())
