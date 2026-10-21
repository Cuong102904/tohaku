"""Benchmark evidence: raw JSON plus a short Markdown summary, never secrets."""

import json
from pathlib import Path

from .settings import CdcError

_FORBIDDEN = ("password", "secret", "dsn")


def _check_no_secrets(value, path="result"):
    if isinstance(value, dict):
        for key, item in value.items():
            if any(word in str(key).lower() for word in _FORBIDDEN):
                raise CdcError("CONFIG", f"Benchmark report must not contain {path}.{key}")
            _check_no_secrets(item, f"{path}.{key}")
    elif isinstance(value, (list, tuple)):
        for item in value:
            _check_no_secrets(item, path)


def _fmt(value):
    if value is None:
        return "n/a"
    return f"{value:.1f}" if isinstance(value, float) else str(value)


def write_report(result: dict, output: Path) -> None:
    _check_no_secrets(result)
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    (output / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True))
    lines = [f"# CDC benchmark {result.get('run_id', '')} ({result.get('mode')})", ""]
    if "snapshot" in result:
        s = result["snapshot"]
        lines += [
            "| Rows | Expected | Bytes | Duration s | Rows/s | Complete |",
            "|---|---|---|---|---|---|",
            f"| {s['rows']} | {s['rows_expected']} | {s['bytes']} | {_fmt(s['duration_s'])} | "
            f"{_fmt(s['rows_per_second'])} | {s['complete']} |",
        ]
    if result.get("levels"):
        lines += [
            "| Target rate | Achieved rate | Expected | Received | Missing | Duplicates | Clock errors | p50 ms | p95 ms | Catch-up s |",
            "|---|---|---|---|---|---|---|---|---|---|",
        ]
        for level in result["levels"]:
            s = level["summary"]
            lines.append(
                f"| {level['target_rate']} | {_fmt(level['achieved_rate'])} | {s['expected']} | {s['received']} | "
                f"{s['missing']} | {s['duplicates']} | {s['clock_errors']} | {_fmt(s['p50_ms'])} | "
                f"{_fmt(s['p95_ms'])} | {_fmt(level.get('catchup_s'))} |"
            )
    lines += [
        "",
        "Latency = Debezium source commit timestamp → consumer observation (includes consumer read time; "
        "host clock uncertainty applies). Raw data: result.json.",
    ]
    (output / "summary.md").write_text("\n".join(lines) + "\n")
