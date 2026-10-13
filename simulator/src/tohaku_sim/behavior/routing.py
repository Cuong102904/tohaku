"""Which connector an attempt goes to (docs/05 §4.3)."""
from __future__ import annotations

import numpy as np

from tohaku_sim.config import ApprovalCfg, LifecycleCfg
from tohaku_sim.world.cards import Card
from tohaku_sim.world.connectors import CONNECTORS
from tohaku_sim.world.merchants import Merchant


def _weighted(rng: np.random.Generator, weights: dict[str, float]) -> str:
    names = sorted(weights)
    w = np.array([weights[n] for n in names])
    return names[rng.choice(len(names), p=w / w.sum())]


def first_connector(rng: np.random.Generator, merchant: Merchant) -> str:
    return _weighted(rng, merchant.connectors)


def first_routing_approach(rng: np.random.Generator, lc: LifecycleCfg) -> str:
    return "volume_based_routing" if rng.random() < lc.volume_routing_share else "rule_based_routing"


def auto_retry_connector(merchant: Merchant, tried: set[str], card: Card, approval: ApprovalCfg) -> str | None:
    """PSP auto retry: an untried connector with the best approve rate for the card network."""
    candidates = [c for c in CONNECTORS if c in merchant.connectors and c not in tried]
    if not candidates:
        return None
    return max(candidates, key=lambda c: approval.base[c] + approval.network_adj[card.network])


def manual_retry_connector(rng: np.random.Generator, merchant: Merchant, last: str, lc: LifecycleCfg) -> str:
    if rng.random() < lc.manual_retry_same_connector_share:
        return last
    others = {c: w for c, w in merchant.connectors.items() if c != last}
    return _weighted(rng, others)
