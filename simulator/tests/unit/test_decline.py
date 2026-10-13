import numpy as np
import pytest

from tohaku_sim.behavior.decline import declined_status, pick_authentication_failure, pick_decline


def test_decline_group_mix(cfg):
    rng = np.random.default_rng(3)
    codes = [pick_decline(rng, cfg.declines, "kestrel") for _ in range(40000)]
    assert all(c.connector == "kestrel" and c.group != "authentication" for c in codes)
    share = lambda g: sum(c.group == g for c in codes) / len(codes)  # noqa: E731
    assert share("unmapped") == pytest.approx(0.005 / 0.805, abs=0.002)
    assert share("customer_card") == pytest.approx(0.35 / 0.805, abs=0.01)
    issuer = [c for c in codes if c.group == "issuer"]
    assert sum(c.soft for c in issuer) / len(issuer) == pytest.approx(0.6, abs=0.02)


def test_declined_status_share(cfg):
    rng = np.random.default_rng(4)
    statuses = [declined_status(rng, cfg.declines) for _ in range(20000)]
    assert set(statuses) == {"failure", "authorization_failed"}
    assert statuses.count("authorization_failed") / len(statuses) == pytest.approx(0.15, abs=0.01)


def test_authentication_failure_code():
    code = pick_authentication_failure(np.random.default_rng(5), "heron")
    assert code.connector == "heron" and code.group == "authentication"
