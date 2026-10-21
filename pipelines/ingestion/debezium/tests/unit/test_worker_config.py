from pathlib import Path

WORKER = Path(__file__).resolve().parents[5] / "infra/services/kafka-connect/worker.properties"


def _props():
    pairs = (
        line.split("=", 1)
        for line in WORKER.read_text().splitlines()
        if "=" in line and not line.startswith("#")
    )
    return {k.strip(): v.strip() for k, v in pairs}


def test_single_worker_reclaims_its_tasks_quickly_after_a_broker_outage():
    # A broker outage over ~3s makes the worker leave the group; its connector and task are then
    # "lost" and held back for scheduled.rebalance.max.delay.ms (default 5 minutes) before reassignment.
    assert int(_props()["scheduled.rebalance.max.delay.ms"]) <= 15000
