"""Probability that an attempt sent to a connector is approved (docs/05 §4.4)."""
from __future__ import annotations

from dataclasses import dataclass

from tohaku_sim.config import ApprovalCfg
from tohaku_sim.world.cards import Card


@dataclass(frozen=True)
class AttemptContext:
    connector: str
    card: Card
    amount_vnd: int
    hour_vn: int
    after_hard_decline: bool = False


def amount_in_vnd(cfg: ApprovalCfg, amount_minor: int, currency: str) -> int:
    if currency == "VND":
        return amount_minor
    return amount_minor * cfg.usd_to_vnd // 100


def approve_probability(cfg: ApprovalCfg, ctx: AttemptContext) -> float:
    p = cfg.base[ctx.connector] + cfg.network_adj[ctx.card.network]
    if not ctx.card.domestic:
        p += cfg.international_adj
    if ctx.amount_vnd > cfg.large_amount_threshold_vnd:
        p += cfg.large_amount_adj
    if ctx.hour_vn in cfg.night_hours:
        p += cfg.night_adj
    if ctx.card.issuer.good_connector == ctx.connector:
        p += cfg.affinity_adj
    elif ctx.card.issuer.bad_connector == ctx.connector:
        p -= cfg.affinity_adj
    if ctx.after_hard_decline:
        p *= cfg.hard_retry_multiplier
    return min(cfg.max_p, max(cfg.min_p, p))
