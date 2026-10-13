"""Fictional issuers, fake BINs and cards (docs/05 §3.4).

No full card number is ever produced: a card is a fake 6-digit BIN plus 4 last digits.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from tohaku_sim.config import CardsCfg
from tohaku_sim.rng import Domain, rng_for
from tohaku_sim.world.connectors import CONNECTORS

WORLD_CARDS = 2  # sub-stream of Domain.WORLD

VN_ISSUERS = (
    "Hong Ha Bank", "Truong Son Bank", "Cuu Long Bank", "Lac Long Bank", "Ban Mai Bank", "Phu Sa Bank",
    "Tay Nguyen Bank", "Song Huong Bank", "Bach Dang Bank", "Hai Van Bank", "Ngoc Lan Bank", "Thien Ly Bank",
)
FOREIGN_ISSUERS = (
    ("KR", "Seoul Maple Bank"), ("JP", "Kyoto Pine Bank"), ("US", "Lakeshore Prairie Bank"),
    ("SG", "Merlion Harbor Bank"), ("CN", "Jade River Bank"), ("AU", "Wattle Coast Bank"),
    ("TH", "Lotus Delta Bank"), ("FR", "Banque Lavande"), ("GB", "Thistle and Oak Bank"),
    ("DE", "Lindenhof Bank"),
)
COUNTRY_NAMES = {
    "VN": "VIETNAM", "KR": "KOREA, REPUBLIC OF", "JP": "JAPAN", "US": "UNITED STATES", "SG": "SINGAPORE",
    "CN": "CHINA", "AU": "AUSTRALIA", "TH": "THAILAND", "FR": "FRANCE", "GB": "UNITED KINGDOM", "DE": "GERMANY",
}
# Hyperswitch CardNetwork has no NAPAS; card_network is VARCHAR so "Napas" is still valid in the DB.
NETWORK_LABELS = {"visa": "Visa", "mastercard": "Mastercard", "jcb": "JCB", "napas": "Napas"}


@dataclass(frozen=True)
class Issuer:
    issuer_id: str
    name: str
    country: str
    good_connector: str   # approve +affinity on this connector (docs/05 §4.4)
    bad_connector: str    # approve -affinity on this connector

    @property
    def domestic(self) -> bool:
        return self.country == "VN"


@dataclass(frozen=True)
class Bin:
    bin: str
    issuer: Issuer
    network: str


@dataclass(frozen=True)
class Card:
    bin: Bin
    last4: str
    exp_month: str
    exp_year: str
    card_type: str        # credit | debit
    fingerprint_id: str

    @property
    def network(self) -> str:
        return self.bin.network

    @property
    def issuer(self) -> Issuer:
        return self.bin.issuer

    @property
    def domestic(self) -> bool:
        return self.bin.issuer.domestic


@dataclass(frozen=True)
class CardWorld:
    issuers: tuple[Issuer, ...]
    bins: tuple[Bin, ...]
    index: dict[tuple[bool, str], tuple[Bin, ...]]   # (domestic, network) -> bins


def _bin_number(rng: np.random.Generator, network: str) -> str:
    if network == "visa":
        return "4" + f"{rng.integers(0, 100_000):05d}"
    if network == "mastercard":
        return str(rng.integers(51, 56)) + f"{rng.integers(0, 10_000):04d}"
    if network == "jcb":
        return str(rng.integers(3528, 3590)) + f"{rng.integers(0, 100):02d}"
    if network == "napas":
        return "9704" + f"{rng.integers(0, 100):02d}"
    raise ValueError(f"unknown network {network!r}")


def build_card_world(seed: int) -> CardWorld:
    rng = rng_for(seed, Domain.WORLD, WORLD_CARDS)
    specs = [("VN", name) for name in VN_ISSUERS] + list(FOREIGN_ISSUERS)
    issuers, bins, used = [], [], set()
    for i, (country, name) in enumerate(specs):
        perm = rng.permutation(len(CONNECTORS))
        issuer = Issuer(f"iss_{i:02d}", name, country, CONNECTORS[perm[0]], CONNECTORS[perm[1]])
        issuers.append(issuer)
        if issuer.domestic:
            networks = ["napas", "visa", "mastercard"]
            if i < 6:
                networks.append("jcb")
        else:
            networks = ["visa", "mastercard"]
            if country in ("JP", "KR"):
                networks.append("jcb")
        if rng.random() < 0.5:
            networks.append("visa")
        for network in networks:
            number = _bin_number(rng, network)
            while number in used:
                number = _bin_number(rng, network)
            used.add(number)
            bins.append(Bin(number, issuer, network))
    index: dict[tuple[bool, str], list[Bin]] = {}
    for b in bins:
        index.setdefault((b.issuer.domestic, b.network), []).append(b)
    return CardWorld(tuple(issuers), tuple(bins), {k: tuple(v) for k, v in index.items()})


def _pick(rng: np.random.Generator, weights: dict[str, float]) -> str:
    names = sorted(weights)
    p = np.array([weights[n] for n in names])
    return names[rng.choice(len(names), p=p / p.sum())]


def new_card(world: CardWorld, cfg: CardsCfg, rng: np.random.Generator, currency: str) -> Card:
    international = rng.random() < cfg.international_share[currency]
    network = _pick(rng, cfg.international_networks if international else cfg.domestic_networks)
    candidates = world.index[(not international, network)]
    b = candidates[rng.integers(len(candidates))]
    if network == "napas":
        card_type = "debit"
    else:
        credit = cfg.credit_share_international if international else cfg.credit_share_domestic
        card_type = "credit" if rng.random() < credit else "debit"
    return Card(
        bin=b,
        last4=f"{rng.integers(0, 10_000):04d}",
        exp_month=f"{rng.integers(1, 13):02d}",
        exp_year=str(rng.integers(2026, 2032)),
        card_type=card_type,
        fingerprint_id=rng.bytes(16).hex(),
    )


def card_payment_method_data(card: Card) -> dict:
    """Shape of Hyperswitch AdditionalPaymentData::Card (api_models payments.rs at 1592793). No holder name."""
    return {
        "card": {
            "card_issuer": card.issuer.name,
            "card_network": NETWORK_LABELS[card.network],
            "card_type": card.card_type.upper(),
            "card_issuing_country": COUNTRY_NAMES[card.issuer.country],
            "card_issuing_country_code": card.issuer.country,
            "last4": card.last4,
            "card_isin": card.bin.bin,
            "card_exp_month": card.exp_month,
            "card_exp_year": card.exp_year,
        }
    }
