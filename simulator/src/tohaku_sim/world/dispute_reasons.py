"""Per-connector dispute reason codes and fraud flags (docs/05 §6)."""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np


@dataclass(frozen=True)
class DisputeReason:
    connector: str
    code: str
    category: str
    is_fraud: bool


CATALOG: tuple[DisputeReason, ...] = (
    DisputeReason("kestrel", "KST_FRAUD", "fraud", True),
    DisputeReason("kestrel", "KST_NOT_RECEIVED", "product_not_received", False),
    DisputeReason("kestrel", "KST_UNACCEPTABLE", "product_unacceptable", False),
    DisputeReason("kestrel", "KST_DUPLICATE", "duplicate", False),
    DisputeReason("kestrel", "KST_CREDIT_NOT_PROCESSED", "credit_not_processed", False),
    DisputeReason("kestrel", "KST_SUBSCRIPTION_CANCELLED", "subscription_canceled", False),
    DisputeReason("heron", "heron/fraudulent", "fraud", True),
    DisputeReason("heron", "heron/product_not_received", "product_not_received", False),
    DisputeReason("heron", "heron/product_unacceptable", "product_unacceptable", False),
    DisputeReason("heron", "heron/duplicate", "duplicate", False),
    DisputeReason("heron", "heron/credit_not_processed", "credit_not_processed", False),
    DisputeReason("heron", "heron/subscription_canceled", "subscription_canceled", False),
    DisputeReason("ibis", "IB_FRAUD_01", "fraud", True),
    DisputeReason("ibis", "IB_NR_02", "product_not_received", False),
    DisputeReason("ibis", "IB_UNACC_03", "product_unacceptable", False),
    DisputeReason("ibis", "IB_DUP_04", "duplicate", False),
    DisputeReason("ibis", "IB_CNP_05", "credit_not_processed", False),
    DisputeReason("ibis", "IB_SUB_06", "subscription_canceled", False),
)

_BY_CONNECTOR: dict[str, tuple[DisputeReason, ...]] = {
    conn: tuple(r for r in CATALOG if r.connector == conn)
    for conn in ("kestrel", "heron", "ibis")
}


def sample_dispute_reason(
    connector: str,
    rng: np.random.Generator,
    *,
    duplicate_only: bool = False,
) -> DisputeReason:
    pool = _BY_CONNECTOR[connector]
    if duplicate_only:
        return next(r for r in pool if r.category == "duplicate")
    # Weight fraud ~35% of disputes, remaining split across the 5 non-fraud categories.
    weights = np.array([0.35 if r.is_fraud else 0.13 for r in pool])
    return pool[int(rng.choice(len(pool), p=weights / weights.sum()))]
