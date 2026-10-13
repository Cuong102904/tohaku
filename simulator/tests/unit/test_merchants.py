import re
from datetime import date

import pytest

from tests.conftest import SEED
from tohaku_sim.rng import Domain, rng_for
from tohaku_sim.world.connectors import CONNECTORS, connector_transaction_id
from tohaku_sim.world.merchants import build_merchants, onboarding_ramp, segment_rank_weights


def test_rank_weights_first_is_ratio_times_last():
    w = segment_rank_weights(10, 3.0)
    assert sum(w) == pytest.approx(1.0)
    assert w[0] / w[-1] == pytest.approx(3.0)
    assert segment_rank_weights(1, 3.0) == [1.0]


def test_base_shares_follow_segments(merchants):
    assert sum(m.base_share for m in merchants) == pytest.approx(1.0)
    assert sum(m.base_share for m in merchants if m.segment == "large") == pytest.approx(0.5)


def test_first_attempt_connector_share_matches_docs(merchants):
    share = {c: sum(m.base_share * m.connectors.get(c, 0.0) for m in merchants) for c in CONNECTORS}
    assert share["kestrel"] == pytest.approx(0.45, abs=0.01)
    assert share["heron"] == pytest.approx(0.35, abs=0.01)
    assert share["ibis"] == pytest.approx(0.20, abs=0.01)


def test_usd_share_is_ten_percent(merchants):
    assert sum(m.base_share * m.usd_share for m in merchants) == pytest.approx(0.10, abs=0.005)


def test_ids_are_deterministic_unique_and_well_formed(cfg, merchants):
    assert build_merchants(cfg, SEED) == merchants
    assert build_merchants(cfg, SEED + 1)[0].profile_id != merchants[0].profile_id
    profile_ids = [m.profile_id for m in merchants]
    assert len(set(profile_ids)) == len(profile_ids)
    for m in merchants:
        assert re.fullmatch(r"pro_[0-9A-Za-z]{20}", m.profile_id)
        assert set(m.mca_ids) == set(m.connectors)
        assert all(re.fullmatch(r"mca_[0-9A-Za-z]{20}", v) for v in m.mca_ids.values())


def test_onboarding_ramp(merchants, cfg):
    new = next(m for m in merchants if m.onboarded_on == date(2025, 12, 1))
    ramp = cfg.onboarding_ramp_days
    assert onboarding_ramp(new, date(2025, 11, 30), ramp) == 0.0
    assert onboarding_ramp(new, date(2025, 12, 1), ramp) == pytest.approx(1 / 60)
    assert onboarding_ramp(new, date(2026, 1, 29), ramp) == pytest.approx(1.0)
    assert onboarding_ramp(new, date(2026, 3, 1), ramp) == 1.0
    assert onboarding_ramp(merchants[0], date(2025, 10, 1), ramp) == 1.0


@pytest.mark.parametrize(
    ("connector", "pattern"),
    [("kestrel", r"[0-9A-Z]{16}"), ("heron", r"ch_[0-9A-Za-z]{24}"), ("ibis", r"[0-9A-Z]{17}")],
)
def test_connector_transaction_id_format(connector, pattern):
    assert re.fullmatch(pattern, connector_transaction_id(rng_for(1, Domain.WORLD, 0), connector))
