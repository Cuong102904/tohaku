import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from dataclasses import replace
from pathlib import Path

import pytest

from tohaku_cdc.policy import load_policy


@pytest.fixture
def policy():
    return load_policy(Path(__file__).parents[1] / "connectors/column-policy.yaml")


@pytest.fixture
def changed_schema(policy):
    actual = dict(policy.tables)
    actual["public.payment_intent"] = tuple(
        replace(c, pg_type="DOUBLE PRECISION") if c.name == "amount" else c
        for c in actual["public.payment_intent"]
    )
    return actual


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    # Expose phase outcomes so fixtures can release namespaces of failed tests.
    outcome = yield
    report = outcome.get_result()
    setattr(item, "rep_" + report.when, report)
