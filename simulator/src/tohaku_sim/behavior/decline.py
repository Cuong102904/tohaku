"""Pick why a declined attempt was declined (docs/05 §4.5)."""
from __future__ import annotations

import numpy as np

from tohaku_sim.config import DeclinesCfg
from tohaku_sim.world.decline_codes import DeclineCode, codes_for


def pick_decline(rng: np.random.Generator, cfg: DeclinesCfg, connector: str) -> DeclineCode:
    groups = sorted(cfg.group_weights)
    w = np.array([cfg.group_weights[g] for g in groups])
    group = groups[rng.choice(len(groups), p=w / w.sum())]
    codes = codes_for(connector, group)
    if group == "issuer":
        soft = bool(rng.random() < cfg.issuer_soft_share)
        codes = tuple(c for c in codes if c.soft == soft)
    return codes[rng.integers(len(codes))]


def pick_authentication_failure(rng: np.random.Generator, connector: str) -> DeclineCode:
    codes = codes_for(connector, "authentication")
    return codes[rng.integers(len(codes))]


def declined_status(rng: np.random.Generator, cfg: DeclinesCfg) -> str:
    return "authorization_failed" if rng.random() < cfg.authorization_failed_share else "failure"
