import json
import re

import numpy as np
import pytest

from tests.conftest import SEED
from tohaku_sim.world.cards import build_card_world, card_payment_method_data, new_card

BIN_PATTERNS = {
    "visa": r"4\d{5}",
    "mastercard": r"5[1-5]\d{4}",
    "jcb": r"35(2[89]|[3-8]\d)\d{2}",
    "napas": r"9704\d{2}",
}


def test_issuers_are_fictional_and_have_2_to_6_bins(card_world):
    assert sum(i.domestic for i in card_world.issuers) == 12
    assert sum(not i.domestic for i in card_world.issuers) == 10
    for issuer in card_world.issuers:
        n = sum(b.issuer == issuer for b in card_world.bins)
        assert 2 <= n <= 6, issuer
        assert issuer.good_connector != issuer.bad_connector


def test_bins_follow_network_prefixes_and_are_unique(card_world):
    assert len({b.bin for b in card_world.bins}) == len(card_world.bins)
    for b in card_world.bins:
        assert re.fullmatch(BIN_PATTERNS[b.network], b.bin), b


def test_napas_bins_are_domestic_only(card_world):
    assert all(b.issuer.domestic for b in card_world.bins if b.network == "napas")
    assert (False, "napas") not in card_world.index


def test_card_world_is_deterministic(card_world):
    assert build_card_world(SEED) == card_world


def test_new_card_mix_for_vnd(cfg, card_world):
    rng = np.random.default_rng(1)
    cards = [new_card(card_world, cfg.cards, rng, "VND") for _ in range(20000)]
    intl = sum(not c.domestic for c in cards) / len(cards)
    assert intl == pytest.approx(0.15, abs=0.01)
    domestic = [c for c in cards if c.domestic]
    assert sum(c.network == "napas" for c in domestic) / len(domestic) == pytest.approx(0.1875, abs=0.015)
    assert all(c.card_type == "debit" for c in cards if c.network == "napas")


def test_card_never_holds_a_full_number(cfg, card_world):
    card = new_card(card_world, cfg.cards, np.random.default_rng(2), "USD")
    assert re.fullmatch(r"\d{6}", card.bin.bin) and re.fullmatch(r"\d{4}", card.last4)
    data = card_payment_method_data(card)
    assert "card_holder_name" not in data["card"]
    assert not re.search(r"\d{12,}", json.dumps(data))
    assert data["card"]["card_isin"] == card.bin.bin
