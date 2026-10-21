from datetime import date

import pytest

from tohaku_sim.behavior.seasonality import (
    day_factor,
    growth_factor,
    industry_factor,
    normalized_hour_factors,
)


def test_hour_factors_average_to_one(cfg):
    hf = normalized_hour_factors(cfg.seasonality.hour_factors)
    assert sum(hf) / 24 == pytest.approx(1.0)
    assert hf[19] > hf[11] > hf[14] > hf[3]


@pytest.mark.parametrize(
    ("day", "expected"),
    [
        (date(2025, 10, 13), 0.95),          # Monday, plain day
        (date(2025, 10, 18), 1.15),          # Saturday
        (date(2025, 10, 27), 0.95 * 1.15),   # Monday in the payday window
        (date(2025, 11, 11), 0.95 * 3.0),    # Tuesday, big sale
        (date(2026, 2, 12), 0.95 * 1.3),     # Thursday, week before Tet
        (date(2026, 2, 17), 0.95 * 0.4),     # Tuesday, first day of Tet
        (date(2026, 2, 24), 0.95 * 1.1),     # Tuesday, two weeks after Tet
        (date(2026, 3, 7), 1.15),            # Saturday, after the post-Tet window
    ],
)
def test_day_factor(cfg, day, expected):
    assert day_factor(cfg.seasonality, day) == pytest.approx(expected)


def test_industry_factor(cfg):
    assert industry_factor(cfg.seasonality, "travel", date(2026, 7, 1)) == pytest.approx(1.5)
    assert industry_factor(cfg.seasonality, "education", date(2026, 9, 1)) == pytest.approx(1.4)
    assert industry_factor(cfg.seasonality, "fashion", date(2026, 7, 1)) == pytest.approx(1.0)


def test_growth_factor(cfg):
    start = cfg.window_start
    assert growth_factor(cfg.seasonality, start, start) == pytest.approx(1.0)
    assert growth_factor(cfg.seasonality, start, date(2026, 10, 1)) == pytest.approx(1.01 ** (365 / 30.4375))
