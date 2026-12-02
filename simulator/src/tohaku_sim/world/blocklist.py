"""Initial static blocklist entries and lookup keys (docs/05 §3.6)."""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from tohaku_sim.config import SimConfig
from tohaku_sim.ledger.events import Event
from tohaku_sim.rng import Domain, rng_for
from tohaku_sim.world.cards import Card, CardWorld, new_card
from tohaku_sim.world.merchants import Merchant

WORLD_BLOCKLIST = 4  # sub-stream of Domain.WORLD


@dataclass(frozen=True)
class BlockedEntry:
    merchant_id: str
    profile_id: str | None
    card: Card


def build_initial_blocklist(
    cfg: SimConfig,
    seed: int,
    merchants: Sequence[Merchant],
    card_world: CardWorld,
) -> list[BlockedEntry]:
    """Deterministically generate `cfg.initial_blocklist_count` distinct blocked cards."""
    if cfg.initial_blocklist_count == 0 or not merchants:
        return []
    rng = rng_for(seed, Domain.WORLD, WORLD_BLOCKLIST)
    entries: list[BlockedEntry] = []
    seen: set[tuple[str, str, str | None]] = set()
    n = len(merchants)
    for i in range(cfg.initial_blocklist_count):
        merchant = merchants[i % n]
        while True:
            card = new_card(card_world, cfg.cards, rng, "VND")
            key = (merchant.merchant_id, card.fingerprint_id, merchant.profile_id)
            if key not in seen:
                seen.add(key)
                entries.append(BlockedEntry(merchant.merchant_id, merchant.profile_id, card))
                break
    return entries


def initial_blocked_keys(entries: Sequence[BlockedEntry]) -> set[tuple[str, str, str | None]]:
    return {(e.merchant_id, e.card.fingerprint_id, e.profile_id) for e in entries}


def build_blocklist_init_events(entries: Sequence[BlockedEntry], init_at: datetime) -> list[Event]:
    return [
        Event(
            at=init_at,
            op="insert",
            table="blocklist",
            key={},
            values={
                "merchant_id": e.merchant_id,
                "fingerprint_id": e.card.fingerprint_id,
                "data_kind": "payment_method",
                "created_at": init_at,
                "processor_merchant_id": e.merchant_id,
                "profile_id": e.profile_id,
            },
        )
        for e in entries
    ]
