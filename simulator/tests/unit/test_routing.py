import numpy as np
import pytest

from tests.helpers import make_card
from tohaku_sim.behavior.routing import (
    auto_retry_connector,
    first_connector,
    first_routing_approach,
    manual_retry_connector,
)


def _three_connector_merchant(merchants):
    return next(m for m in merchants if len(m.connectors) == 3)


def test_first_connector_follows_weights(merchants):
    m = _three_connector_merchant(merchants)
    rng = np.random.default_rng(7)
    picks = [first_connector(rng, m) for _ in range(20000)]
    assert picks.count("kestrel") / len(picks) == pytest.approx(0.44, abs=0.015)


def test_auto_retry_picks_best_untried(cfg, merchants):
    m = _three_connector_merchant(merchants)
    card = make_card("visa")
    assert auto_retry_connector(m, {"kestrel"}, card, cfg.approval) == "heron"
    assert auto_retry_connector(m, {"kestrel", "heron"}, card, cfg.approval) == "ibis"
    assert auto_retry_connector(m, {"kestrel", "heron", "ibis"}, card, cfg.approval) is None


def test_manual_retry_keeps_connector_about_half(cfg, merchants):
    m = _three_connector_merchant(merchants)
    rng = np.random.default_rng(8)
    picks = [manual_retry_connector(rng, m, "heron", cfg.lifecycle) for _ in range(20000)]
    assert picks.count("heron") / len(picks) == pytest.approx(0.5, abs=0.015)
    assert set(picks) <= set(m.connectors)


def test_first_routing_approach_share(cfg):
    rng = np.random.default_rng(9)
    picks = [first_routing_approach(rng, cfg.lifecycle) for _ in range(20000)]
    assert set(picks) == {"rule_based_routing", "volume_based_routing"}
    assert picks.count("volume_based_routing") / len(picks) == pytest.approx(0.2, abs=0.01)
