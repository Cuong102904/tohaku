"""Deterministic random streams keyed by (seed, domain, *index).

Each entity draws from its own stream, so turning one rule on or off only changes
the entities that rule touches, and a sub-window reproduces the same orders.
"""
from __future__ import annotations

from enum import IntEnum

import numpy as np

ALPHANUMERIC = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
UPPER_ALNUM = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"


class Domain(IntEnum):
    WORLD = 1
    ARRIVALS = 2
    ORDER = 3


def rng_for(seed: int, domain: Domain, *index: int) -> np.random.Generator:
    return np.random.Generator(np.random.PCG64(np.random.SeedSequence([seed, int(domain), *index])))


def random_string(rng: np.random.Generator, length: int, alphabet: str = ALPHANUMERIC) -> str:
    return "".join(alphabet[i] for i in rng.integers(0, len(alphabet), size=length))


def hyperswitch_id(rng: np.random.Generator, prefix: str) -> str:
    """Hyperswitch v1 default id: '<prefix>_' + 20 chars of [0-9a-zA-Z] (common_utils consts.rs)."""
    return f"{prefix}_{random_string(rng, 20)}"
