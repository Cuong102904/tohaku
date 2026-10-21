"""Merchants and their connector accounts (docs/05 §3.1, §3.2)."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from tohaku_sim.config import SimConfig
from tohaku_sim.rng import Domain, hyperswitch_id, rng_for

WORLD_MERCHANT = 1  # sub-stream of Domain.WORLD


@dataclass(frozen=True)
class Merchant:
    merchant_id: str
    segment: str
    industry: str
    mcc: str
    usd_share: float
    onboarded_on: date | None
    connectors: dict[str, float]
    base_share: float           # share of orders before seasonality and onboarding ramp
    profile_id: str
    mca_ids: dict[str, str]     # connector -> merchant_connector_id


def segment_rank_weights(n: int, ratio: float) -> list[float]:
    """Geometric weights where rank 1 is `ratio` times rank n."""
    if n == 1:
        return [1.0]
    step = ratio ** (-1.0 / (n - 1))
    raw = [step**i for i in range(n)]
    total = sum(raw)
    return [w / total for w in raw]


def build_merchants(cfg: SimConfig, seed: int) -> list[Merchant]:
    out = []
    for i, m in enumerate(cfg.merchants):
        peers = sum(1 for other in cfg.merchants if other.segment == m.segment)
        weight = segment_rank_weights(peers, cfg.rank_ratio)[m.rank - 1]
        rng = rng_for(seed, Domain.WORLD, WORLD_MERCHANT, i)
        profile_id = hyperswitch_id(rng, "pro")
        mca_ids = {c: hyperswitch_id(rng, "mca") for c in sorted(m.connectors)}
        out.append(
            Merchant(
                merchant_id=m.merchant_id,
                segment=m.segment,
                industry=m.industry,
                mcc=m.mcc,
                usd_share=m.usd_share,
                onboarded_on=m.onboarded_on,
                connectors=dict(m.connectors),
                base_share=cfg.segment_shares[m.segment] * weight,
                profile_id=profile_id,
                mca_ids=mca_ids,
            )
        )
    return out


def onboarding_ramp(merchant: Merchant, d: date, ramp_days: int) -> float:
    if merchant.onboarded_on is None:
        return 1.0
    if d < merchant.onboarded_on:
        return 0.0
    return min(1.0, ((d - merchant.onboarded_on).days + 1) / ramp_days)
