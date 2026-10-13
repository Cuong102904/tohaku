"""When orders arrive and for which merchant (docs/05 §4.1).

Expected orders of a merchant in one hour = daily mean / 24 × hour × day × growth
× merchant share × onboarding ramp × industry boost. The realized count is Poisson
around that, with ±noise.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

import numpy as np

from tohaku_sim.behavior.seasonality import day_factor, growth_factor, industry_factor
from tohaku_sim.clock import hour_index
from tohaku_sim.config import SimConfig
from tohaku_sim.rng import Domain, rng_for
from tohaku_sim.world.merchants import Merchant, onboarding_ramp


@dataclass(frozen=True)
class Arrival:
    hour_index: int        # hours since the config window start; part of the order's rng key
    k: int                 # position inside the hour; part of the order's rng key
    created_at: datetime   # Vietnam time, timezone-aware
    merchant: Merchant


def merchant_lambdas(
    cfg: SimConfig, merchants: list[Merchant], hour_start: datetime, hour_factors: list[float]
) -> np.ndarray:
    d = hour_start.date()
    s = cfg.seasonality
    common = (
        cfg.daily_orders / 24.0
        * hour_factors[hour_start.hour]
        * day_factor(s, d)
        * growth_factor(s, cfg.window_start, d)
    )
    return np.array(
        [
            common
            * m.base_share
            * onboarding_ramp(m, d, cfg.onboarding_ramp_days)
            * industry_factor(s, m.industry, d)
            for m in merchants
        ]
    )


def sample_hour(
    cfg: SimConfig,
    merchants: list[Merchant],
    hour_factors: list[float],
    seed: int,
    hour_start: datetime,
) -> tuple[list[Arrival], float]:
    lam = merchant_lambdas(cfg, merchants, hour_start, hour_factors)
    expected = float(lam.sum())
    if expected == 0.0:
        return [], 0.0
    hidx = hour_index(cfg.window_start, hour_start)
    rng = rng_for(seed, Domain.ARRIVALS, hidx)
    noise = cfg.seasonality.noise
    n = int(rng.poisson(expected * rng.uniform(1.0 - noise, 1.0 + noise)))
    picks = rng.choice(len(merchants), size=n, p=lam / expected)
    offsets = np.sort(rng.uniform(0.0, 3600.0, size=n))
    arrivals = [
        Arrival(hidx, k, hour_start + timedelta(seconds=round(float(o), 6)), merchants[int(i)])
        for k, (i, o) in enumerate(zip(picks, offsets, strict=True))
    ]
    return arrivals, expected
