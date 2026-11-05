"""Run ids isolate one test run's topics, namespaces and connectors on the shared stack."""

import re
import secrets

_PATTERN = re.compile(r"[a-z0-9]{6,16}")


def new_run_id() -> str:
    """Fresh id: a letter plus 10 hex digits (never starts with a digit)."""
    return "t" + secrets.token_hex(5)


def require_run_id(value: object) -> str:
    """Return the run id or raise ValueError; every cleanup path calls this first."""
    if not isinstance(value, str) or not _PATTERN.fullmatch(value):
        raise ValueError("run id must match ^[a-z0-9]{6,16}$")
    return value
