import pytest

from tests.helpers import make_card
from tohaku_sim.behavior.approval import AttemptContext, amount_in_vnd, approve_probability


def test_base_rate_for_a_plain_domestic_visa(cfg):
    ctx = AttemptContext("kestrel", make_card("visa", "VN", good="heron", bad="ibis"), 500_000, 12)
    assert approve_probability(cfg.approval, ctx) == pytest.approx(0.88)


def test_adjustments_add_up(cfg):
    card = make_card("jcb", "JP", good="kestrel", bad="ibis")
    ctx = AttemptContext("kestrel", card, 12_000_000, 3)
    # 0.88 - 0.03 (jcb) - 0.10 (international) - 0.05 (>10M) - 0.03 (night) + 0.04 (good issuer)
    assert approve_probability(cfg.approval, ctx) == pytest.approx(0.71)


def test_bad_issuer_connector_pair(cfg):
    ctx = AttemptContext("ibis", make_card("napas", "VN", good="heron", bad="ibis", card_type="debit"), 100_000, 12)
    assert approve_probability(cfg.approval, ctx) == pytest.approx(0.82 + 0.03 - 0.04)


def test_hard_decline_retry_and_clamp(cfg):
    ctx = AttemptContext("kestrel", make_card(good="heron", bad="ibis"), 500_000, 12, after_hard_decline=True)
    assert approve_probability(cfg.approval, ctx) == pytest.approx(0.88 * 0.2)
    tiny = cfg.approval.model_copy(update={"hard_retry_multiplier": 0.01})
    assert approve_probability(tiny, ctx) == pytest.approx(0.05)


def test_amount_in_vnd(cfg):
    assert amount_in_vnd(cfg.approval, 1250, "USD") == 325_000
    assert amount_in_vnd(cfg.approval, 500_000, "VND") == 500_000
