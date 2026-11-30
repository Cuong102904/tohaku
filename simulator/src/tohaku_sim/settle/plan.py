"""Plan expected Ibis settlement rows deterministically from OLTP captures."""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING

from tohaku_sim.clock import VN_TZ
from tohaku_sim.world.calendar import add_business_days
from tohaku_sim.world.connector_cost import cost_for, fee_minor

if TYPE_CHECKING:
    import psycopg

_READ_IBIS_CAPTURES_SQL = (
    "SELECT attempt_id, connector_transaction_id, merchant_id, amount, "
    "currency::text, card_network, modified_at "
    "FROM payment_attempt "
    "WHERE connector = 'ibis' AND status = 'charged' "
    "ORDER BY modified_at, attempt_id"
)


@dataclass(frozen=True)
class Capture:
    """One charged Ibis payment attempt read from OLTP (naive UTC `captured_at_utc`)."""

    attempt_id: str
    connector_transaction_id: str
    merchant_id: str
    amount_minor: int
    currency: str
    card_network: str
    captured_at_utc: datetime


@dataclass(frozen=True)
class Planned:
    """Expected settlement line for one capture, before injecting faults."""

    capture: Capture
    due_date: date
    gross_minor: int
    fee_minor: int


def vn_date(ts_utc: datetime) -> date:
    """Return the Vietnam calendar date for an OLTP timestamp.

    OLTP stores naive UTC timestamps (see `clock.to_db_timestamp`): naive inputs are
    treated as UTC, and timezone-aware inputs are converted to `VN_TZ`.
    """
    aware = ts_utc.replace(tzinfo=timezone.utc) if ts_utc.tzinfo is None else ts_utc
    return aware.astimezone(VN_TZ).date()


def read_ibis_captures(conn: psycopg.Connection) -> list[Capture]:
    """Read charged Ibis attempts from OLTP, ordered by `(captured_at_utc, attempt_id)`."""
    rows = conn.execute(_READ_IBIS_CAPTURES_SQL).fetchall()
    captures: list[Capture] = []
    for (
        attempt_id,
        connector_transaction_id,
        merchant_id,
        amount_minor,
        currency,
        card_network,
        modified_at,
    ) in rows:
        captured_at_utc = (
            modified_at
            if modified_at.tzinfo is None
            else modified_at.astimezone(timezone.utc).replace(tzinfo=None)
        )
        captures.append(
            Capture(
                attempt_id=attempt_id,
                connector_transaction_id=connector_transaction_id,
                merchant_id=merchant_id,
                amount_minor=amount_minor,
                currency=currency,
                card_network=card_network,
                captured_at_utc=captured_at_utc,
            )
        )
    return captures


def plan_settlement(captures: Sequence[Capture]) -> list[Planned]:
    """Compute deterministic settlement due dates and fees for Ibis captures."""
    planned: list[Planned] = []
    for cap in captures:
        event_date = vn_date(cap.captured_at_utc)
        cost = cost_for("ibis", cap.card_network, cap.currency, event_date)
        planned.append(
            Planned(
                capture=cap,
                due_date=add_business_days(event_date, cost.settlement_delay_days),
                gross_minor=cap.amount_minor,
                fee_minor=fee_minor(cap.amount_minor, cost),
            )
        )
    return planned
