"""Kestrel rolling reserve (docs/05 §7.1): 10% of gross held for 180 days after onboarding, released 90 days later."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal

from tohaku_sim.world.calendar import is_business_day

RESERVE_RATE = Decimal("0.10")
RESERVE_WINDOW_DAYS = 180  # merchants hold a reserve for this long from onboarded_on
RELEASE_AFTER_DAYS = 90


@dataclass(frozen=True)
class Reserve:
    """One hold and its later release, both in VND minor units."""

    merchant_id: str
    hold_date: date  # settlement day of the held lines
    release_date: date  # first business day on or after hold_date + 90 days
    amount_minor: int  # held amount, positive

    @property
    def hold_ref(self) -> str:
        return f"RSV-{self.merchant_id}-{self.hold_date.isoformat()}"

    @property
    def release_ref(self) -> str:
        return self.hold_ref + "-REL"


def reserve_applies(onboarded_on: date | None, settlement_date: date) -> bool:
    return onboarded_on is not None and onboarded_on <= settlement_date < onboarded_on + timedelta(days=RESERVE_WINDOW_DAYS)


def release_date(hold_date: date) -> date:
    d = hold_date + timedelta(days=RELEASE_AFTER_DAYS)
    while not is_business_day(d):
        d += timedelta(days=1)
    return d


def plan_reserves(
    gross_vnd_by_merchant_day: Mapping[tuple[str, date], int], onboarded_on: Mapping[str, date]
) -> list[Reserve]:
    """One hold per (merchant, settlement day) of a merchant inside its reserve window, sorted."""
    out: list[Reserve] = []
    for (merchant, day), gross in sorted(gross_vnd_by_merchant_day.items()):
        if gross <= 0 or not reserve_applies(onboarded_on.get(merchant), day):
            continue
        hold = int((Decimal(gross) * RESERVE_RATE).quantize(Decimal(1), rounding=ROUND_HALF_UP))
        if hold > 0:
            out.append(Reserve(merchant, day, release_date(day), hold))
    return out
