"""In-memory per-merchant customer and address generator (docs/05 §3.3, zero DB queries)."""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime

import numpy as np

from tohaku_sim.config import CardsCfg
from tohaku_sim.ledger.events import Event
from tohaku_sim.rng import hyperswitch_id
from tohaku_sim.world.cards import Card, CardWorld, new_card
from tohaku_sim.world.merchants import Merchant

_FOREIGN_COUNTRIES = ("US", "SG", "JP", "KR", "AU", "TH", "GB")


@dataclass
class CustomerRecord:
    customer_id: str
    address_id: str
    country: str
    cards: list[Card] = field(default_factory=list)


def _sample_country(merchant: Merchant, rng: np.random.Generator) -> str:
    # Domestic merchants ~95% VN; cross-border (usd_share > 0) ~85% VN.
    vn_share = 0.85 if merchant.usd_share > 0 else 0.95
    if rng.random() < vn_share:
        return "VN"
    return _FOREIGN_COUNTRIES[int(rng.integers(0, len(_FOREIGN_COUNTRIES)))]


def _address_event(
    at: datetime,
    address_id: str,
    merchant: Merchant,
    customer_id: str | None,
    payment_id: str | None,
    country: str,
    rng: np.random.Generator,
) -> Event:
    # Populate synthetic encrypted PII bytes on a share of rows to verify CDC BYTEA filtering.
    has_pii = rng.random() < 0.70
    values: dict[str, object] = {
        "merchant_id": merchant.merchant_id,
        "customer_id": customer_id,
        "payment_id": payment_id,
        "country": country,
        "created_at": at,
        "modified_at": at,
        "updated_by": "tohaku_sim",
    }
    if has_pii:
        values.update(
            {
                "line1": b"synthetic_address_line1",
                "zip": b"synthetic_zip",
                "first_name": b"synthetic_first",
                "last_name": b"synthetic_last",
                "phone_number": b"synthetic_phone",
            }
        )
    return Event(at=at, op="insert", table="address", key={"address_id": address_id}, values=values)


def _customer_event(
    at: datetime,
    customer_id: str,
    address_id: str,
    merchant: Merchant,
    rng: np.random.Generator,
) -> Event:
    has_pii = rng.random() < 0.70
    values: dict[str, object] = {
        "address_id": address_id,
        "created_at": at,
        "modified_at": at,
        "updated_by": "tohaku_sim",
        "version": "v1",
    }
    if has_pii:
        values.update(
            {
                "name": b"synthetic_customer_name",
                "email": b"synthetic_customer_email",
                "phone": b"synthetic_customer_phone",
            }
        )
    return Event(
        at=at,
        op="insert",
        table="customers",
        key={"customer_id": customer_id, "merchant_id": merchant.merchant_id},
        values=values,
    )


class CustomerBook:
    """In-memory deterministic state of registered customers per merchant."""

    def __init__(self) -> None:
        self._by_merchant: dict[str, list[CustomerRecord]] = {}

    def resolve(
        self,
        merchant: Merchant,
        card_world: CardWorld,
        cards_cfg: CardsCfg,
        rng: np.random.Generator,
        at: datetime,
        payment_id: str,
        currency: str,
        *,
        blocked_pool: Sequence[Card] = (),
        blocked_attempt_rate: float = 0.0,
    ) -> tuple[str | None, str, str | None, Card, list[Event]]:
        """Return (customer_id, billing_address_id, shipping_address_id, card, init_events)."""
        country = _sample_country(merchant, rng)
        use_blocked = bool(blocked_pool) and rng.random() < blocked_attempt_rate
        forced_card = (
            blocked_pool[int(rng.integers(0, len(blocked_pool)))] if use_blocked else None
        )

        # 20% guest checkouts (customer_id=NULL, order-level address row).
        if rng.random() < 0.20:
            address_id = hyperswitch_id(rng, "adr")
            card = forced_card or new_card(card_world, cards_cfg, rng, currency)
            ev = _address_event(at, address_id, merchant, None, payment_id, country, rng)
            return None, address_id, address_id, card, [ev]

        pool = self._by_merchant.setdefault(merchant.merchant_id, [])
        # Among non-guest checkouts (80%), 75% return once a customer pool exists (~60% of total).
        if pool and rng.random() < 0.75:
            idx = min(len(pool) - 1, int(len(pool) * (rng.random() ** 2.2)))
            cust = pool[idx]
            if forced_card is not None:
                card = forced_card
            elif rng.random() < 0.80:
                card = cust.cards[0]
            else:
                card = new_card(card_world, cards_cfg, rng, currency)
                cust.cards.append(card)
            return cust.customer_id, cust.address_id, cust.address_id, card, []

        # New registered customer: create both address and customers rows at order arrival time.
        address_id = hyperswitch_id(rng, "adr")
        customer_id = hyperswitch_id(rng, "cus")
        card = forced_card or new_card(card_world, cards_cfg, rng, currency)
        pool.append(CustomerRecord(customer_id, address_id, country, [card]))
        events = [
            _address_event(at, address_id, merchant, customer_id, None, country, rng),
            _customer_event(at, customer_id, address_id, merchant, rng),
        ]
        return customer_id, address_id, address_id, card, events
