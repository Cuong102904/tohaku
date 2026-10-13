"""Order amounts: log-normal by industry, in minor units (docs/05 §4.2)."""
from __future__ import annotations

import numpy as np

from tohaku_sim.config import AmountCfg


def sample_amount(rng: np.random.Generator, cfg: AmountCfg, currency: str) -> int:
    factor = float(np.exp(cfg.sigma * rng.standard_normal()))
    if currency == "VND":
        return max(10_000, int(round(cfg.median_vnd * factor / 1000.0)) * 1000)
    if currency == "USD":
        return max(100, int(round(cfg.median_usd * factor * 100)))
    raise ValueError(f"unsupported currency {currency!r}")
