"""The three fictional connectors and their transaction-id formats (docs/05 §7.2)."""
from __future__ import annotations

import numpy as np

from tohaku_sim.rng import ALPHANUMERIC, UPPER_ALNUM, random_string

CONNECTORS = ("kestrel", "heron", "ibis")


def connector_transaction_id(rng: np.random.Generator, connector: str) -> str:
    if connector == "kestrel":
        return random_string(rng, 16, UPPER_ALNUM)
    if connector == "heron":
        return "ch_" + random_string(rng, 24, ALPHANUMERIC)
    if connector == "ibis":
        return random_string(rng, 17, UPPER_ALNUM)
    raise ValueError(f"unknown connector {connector!r}")
