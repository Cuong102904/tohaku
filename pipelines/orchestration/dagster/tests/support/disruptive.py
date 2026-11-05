"""Opt-in for tests that kill or restart a shared service of the running stack.

The integration tests run against the one local stack, production sink and Dagster included.
Killing the Connect worker stops every connector on it (Debezium too); restarting Lakekeeper
fails every catalog commit meanwhile. Such tests only run with
``TOHAKU_ALLOW_DISRUPTIVE_TESTS=1``; the fault-injection helpers refuse otherwise.
"""

import os

import pytest

ENV = "TOHAKU_ALLOW_DISRUPTIVE_TESTS"
REASON = (
    f"kills or restarts a shared service of the running stack; set {ENV}=1 to run it "
    "(only on a stack where interrupting Connect/Lakekeeper is acceptable)"
)


def allowed() -> bool:
    return os.environ.get(ENV, "").strip() == "1"


def require(action: str) -> None:
    """Raise unless disruptive tests are allowed: a guard inside the helpers themselves."""
    if not allowed():
        raise RuntimeError(f"refusing to {action}: {REASON}")


requires_disruptive = pytest.mark.skipif(not allowed(), reason=REASON)
