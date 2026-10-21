"""Run evidence shared across fault phases and pure recovery checks.

Evidence holds only run metadata and synthetic keys/amounts, never payloads or secrets.
"""

import json
import re
from pathlib import Path

from tohaku_cdc.settings import CdcError


def _run_file(root: Path, run_id: str, name: str) -> Path:
    if not re.fullmatch(r"[a-z0-9_]{1,24}", run_id) or not re.fullmatch(r"[a-z0-9_-]{1,40}", name):
        raise CdcError("OWNERSHIP", "Invalid evidence run ID or name")
    return Path(root) / run_id / (name + ".json")


def write_evidence(root: Path, run_id: str, name: str, data: dict) -> Path:
    path = _run_file(root, run_id, name)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, sort_keys=True))
    return path


def read_evidence(root: Path, run_id: str, name: str) -> dict:
    path = _run_file(root, run_id, name)
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        raise CdcError("DEPENDENCY", f"Missing or invalid run evidence: {name}") from None


def read_timeline(root: Path, run_id: str) -> list[dict]:
    """Fault timestamps appended by test-stack.sh; absent means no fault was injected."""
    path = _run_file(root, run_id, "timeline").with_suffix(".jsonl")
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def check_fault(timeline: list[dict], service: str, min_down_s: float) -> tuple[int, int]:
    """Return (stop_ns, start_ns) proving the wrapper really stopped the service."""
    stops = [t["ns"] for t in timeline if t["service"] == service and t["action"] == "stop"]
    starts = [t["ns"] for t in timeline if t["service"] == service and t["action"] == "start"]
    assert stops and starts and starts[-1] > stops[0], f"Fault on {service} was not injected"
    assert starts[-1] - stops[0] >= min_down_s * 10**9, (
        f"Fault on {service} was shorter than {min_down_s}s"
    )
    return stops[0], starts[-1]


def recovery_report(events, key: dict, expected_amounts: list[int], checkpoint_offset: int) -> dict:
    """Summarize one key's records after the checkpoint; duplicates are reported, not removed."""
    records = [e for e in events if e.key == key and e.offset > checkpoint_offset]
    amounts = [e.after["amount"] for e in records if e.op == "u" and e.after]
    first_seen = [
        a for i, a in enumerate(amounts) if a in expected_amounts and a not in amounts[:i]
    ]
    return {
        "missing": [a for a in expected_amounts if a not in amounts],
        "duplicates": len(amounts) - len(set(amounts)),
        "ordered": first_seen == [a for a in expected_amounts if a in first_seen],
        "reads": sum(e.op == "r" for e in records),
        "received": len(records),
    }


def phase_plan(phase: str) -> dict:
    """What a fault phase needs: a new namespace, a Kafka consumer, and whether to keep it."""
    return {
        "fresh": phase == "prepare",
        "consume": phase != "write",
        "keep_namespace": phase != "assert-recovered",
    }


def run_failed(node) -> bool:
    """Pytest resumes yield fixtures normally after a failed test; read the stored reports."""
    reports = [getattr(node, name, None) for name in ("rep_setup", "rep_call")]
    if reports[-1] is None:
        return True
    return any(report is not None and report.failed for report in reports)


def snapshot_reads(events, merchant_id: str) -> tuple[set[str], int]:
    """READs of this run's attempts only; other rows of the shared _test database are ignored."""
    mine = [
        e
        for e in events
        if e.topic.endswith(".payment_attempt")
        and e.op == "r"
        and e.key.get("merchant_id") == merchant_id
    ]
    return {e.key["attempt_id"] for e in mine}, len(mine)
