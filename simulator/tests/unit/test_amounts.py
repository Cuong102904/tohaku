import numpy as np
import pytest

from tohaku_sim.behavior.amounts import sample_amount


def test_vnd_amounts_are_rounded_to_1000(cfg):
    rng = np.random.default_rng(5)
    values = [sample_amount(rng, cfg.amounts["electronics"], "VND") for _ in range(5000)]
    assert all(isinstance(v, int) and v % 1000 == 0 and v >= 10_000 for v in values)
    assert float(np.median(values)) == pytest.approx(3_500_000, rel=0.08)


def test_usd_amounts_are_cents(cfg):
    rng = np.random.default_rng(6)
    values = [sample_amount(rng, cfg.amounts["hotel"], "USD") for _ in range(5000)]
    assert all(isinstance(v, int) and v >= 100 for v in values)
    assert float(np.median(values)) == pytest.approx(18_000, rel=0.10)
