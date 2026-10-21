from datetime import date, timedelta

import pytest

from tests.conftest import SEED
from tohaku_sim.behavior.arrivals import merchant_lambdas, sample_hour
from tohaku_sim.behavior.seasonality import growth_factor, normalized_hour_factors
from tohaku_sim.clock import days, vn_datetime


def test_expected_orders_for_a_plain_day(cfg, merchants):
    d = date(2025, 10, 14)  # Tuesday, no payday, no special day, no industry boost
    hf = normalized_hour_factors(cfg.seasonality.hour_factors)
    total = sum(merchant_lambdas(cfg, merchants, vn_datetime(d, h), hf).sum() for h in range(24))
    live_share = sum(m.base_share for m in merchants if m.onboarded_on is None)
    expected = 3000 * 0.95 * growth_factor(cfg.seasonality, cfg.window_start, d) * live_share
    assert total == pytest.approx(expected)


def test_new_merchant_gets_nothing_before_onboarding(cfg, merchants):
    hf = normalized_hour_factors(cfg.seasonality.hour_factors)
    i = next(i for i, m in enumerate(merchants) if m.onboarded_on == date(2025, 12, 1))
    assert merchant_lambdas(cfg, merchants, vn_datetime(date(2025, 11, 30), 20), hf)[i] == 0.0
    assert merchant_lambdas(cfg, merchants, vn_datetime(date(2025, 12, 1), 20), hf)[i] > 0.0


def test_sample_hour_is_sorted_inside_the_hour_and_deterministic(cfg, merchants):
    hf = normalized_hour_factors(cfg.seasonality.hour_factors)
    start = vn_datetime(date(2025, 10, 14), 20)
    a1, expected = sample_hour(cfg, merchants, hf, SEED, start)
    a2, _ = sample_hour(cfg, merchants, hf, SEED, start)
    assert a1 == a2
    assert expected > 100 and len(a1) > 0
    times = [a.created_at for a in a1]
    assert times == sorted(times)
    assert all(start <= t < start + timedelta(hours=1) for t in times)
    assert [a.k for a in a1] == list(range(len(a1)))
    assert {a.hour_index for a in a1} == {(14 - 1) * 24 + 20}


def test_counts_track_expectation_over_a_week(cfg, merchants):
    hf = normalized_hour_factors(cfg.seasonality.hour_factors)
    n, expected = 0, 0.0
    for d in days(date(2025, 10, 13), date(2025, 10, 20)):
        for h in range(24):
            arrivals, e = sample_hour(cfg, merchants, hf, SEED, vn_datetime(d, h))
            n += len(arrivals)
            expected += e
    assert n == pytest.approx(expected, rel=0.03)
