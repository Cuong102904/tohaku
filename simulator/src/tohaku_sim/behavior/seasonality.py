"""Order-volume multipliers by hour, day and industry (docs/05 §4.1)."""
from __future__ import annotations

from datetime import date

from tohaku_sim.config import SeasonalityCfg

TET_PRE = range(-7, -2)    # the week before Tet, up to 3 days before
TET_LOW = range(-2, 4)     # 2 days before Tet to the 4th day of Tet
TET_POST = range(4, 18)    # the two weeks after the 4th day
DAYS_PER_MONTH = 30.4375


def normalized_hour_factors(raw: list[float]) -> list[float]:
    mean = sum(raw) / len(raw)
    return [f / mean for f in raw]


def day_factor(cfg: SeasonalityCfg, d: date) -> float:
    factor = cfg.weekday_factors[d.weekday()]
    if d.day >= cfg.payday_from_day or d.day <= cfg.payday_to_day:
        factor *= cfg.payday_factor
    factor *= cfg.special_days.get(d, 1.0)
    offset = (d - cfg.tet_day).days
    if offset in TET_PRE:
        factor *= cfg.tet_pre_factor
    elif offset in TET_LOW:
        factor *= cfg.tet_low_factor
    elif offset in TET_POST:
        factor *= cfg.tet_post_factor
    return factor


def industry_factor(cfg: SeasonalityCfg, industry: str, d: date) -> float:
    factor = 1.0
    for boost in cfg.industry_boosts:
        if industry in boost.industries and d.month in boost.months:
            factor *= boost.factor
    return factor


def growth_factor(cfg: SeasonalityCfg, window_start: date, d: date) -> float:
    return (1.0 + cfg.monthly_growth) ** ((d - window_start).days / DAYS_PER_MONTH)
