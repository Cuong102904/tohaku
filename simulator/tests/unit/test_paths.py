from datetime import date, timedelta

import numpy as np
import pytest

from tests.conftest import SEED
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.lifecycle import simulate_order
from tohaku_sim.behavior.paths import PATHS, classify
from tohaku_sim.clock import vn_datetime

T0 = vn_datetime(date(2025, 10, 14), 20)


@pytest.fixture(scope="module")
def plans(cfg, merchants, card_world):
    return [
        simulate_order(cfg, card_world, Arrival(0, i, T0 + timedelta(seconds=i), merchants[i % len(merchants)]),
                       np.random.default_rng([SEED, i]))
        for i in range(3000)
    ]


def test_there_are_thirteen_paths():
    assert len(PATHS) == len(set(PATHS)) == 13


def test_every_plan_gets_a_known_path(plans):
    assert all(classify(p) in PATHS for p in plans)


def test_common_paths_appear(plans):
    seen = {classify(p) for p in plans}
    assert {
        "success_no_3ds", "success_3ds", "auto_retry_rescued", "manual_retry_rescued", "declined_gave_up",
        "three_ds_failed", "three_ds_abandoned", "manual_capture", "voided", "zombie_auth",
    } <= seen


def test_path_matches_the_final_attempt(plans):
    for plan in plans:
        last_attempt = [e for e in plan.events if e.table == "payment_attempt"][-1].key["attempt_id"]
        final = [e.values["status"] for e in plan.events
                 if e.table == "payment_attempt" and e.key["attempt_id"] == last_attempt][-1]
        path = classify(plan)
        if path == "zombie_auth":
            assert final == "authorized"
        if path.endswith("_rescued"):
            assert final == "charged" and last_attempt.endswith(("_2", "_3"))
        if path in ("success_no_3ds", "success_3ds", "manual_capture"):
            assert final == "charged" and last_attempt.endswith("_1")
