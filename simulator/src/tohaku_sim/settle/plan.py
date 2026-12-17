"""Plan expected Ibis settlement lines from the money event ledger (spec 2026-12-10 Lát A §3.4).

``settle`` never opens the OLTP: the ledger (``answers/money_events/``) is the only input, so
files and answers are independent of what was written to Postgres (docs/05 §13.3, decisions/012).
"""
from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

from tohaku_sim.clock import VN_TZ
from tohaku_sim.config import SimConfig
from tohaku_sim.ledger.money_events import MONEY_EVENT_TYPES, parse_utc, read_days
from tohaku_sim.world.calendar import add_business_days
from tohaku_sim.world.connector_cost import CostRow, fee_minor, match_cost

# Dispute money moves the next business day (docs/05 §7.1).
_DISPUTE_DELAY_DAYS = 1
_DISPUTE_EVENTS = frozenset({"chargeback", "chargeback_fee", "chargeback_reversal"})


def assert_no_test_merchant_ibis(cfg: SimConfig) -> None:
    """Fail loudly if any is_test merchant includes 'ibis' (sandbox filter protects settlement)."""
    for m in cfg.test_merchants:
        if "ibis" in m.connectors:
            raise ValueError(
                f"test merchant {m.merchant_id!r} must not configure connector 'ibis'"
            )


@dataclass(frozen=True)
class LedgerEvent:
    """One money event of the ledger for one connector."""

    event_type: str
    connector: str
    external_ref: str
    parent_ref: str
    merchant_id: str
    card_network: str
    amount_minor: int  # signed, PSP side
    currency: str
    event_at_utc: datetime  # aware UTC
    card_funding: str = ""  # lowercase credit | debit (OLTP payment_method_type)
    issuer_country: str = ""
    authorized_at_utc: datetime | None = None

    @property
    def event_date_vn(self) -> date:
        return self.event_at_utc.astimezone(VN_TZ).date()


@dataclass(frozen=True)
class Planned:
    """Expected settlement line for one money event, before injecting faults."""

    event: LedgerEvent
    due_date: date
    gross_minor: int  # unsigned, as written in the file
    fee_minor: int  # unsigned
    contract_due_date: date | None = None  # set when D3 moves due_date to a late delivery

    @property
    def event_type(self) -> str:
        return self.event.event_type

    @property
    def external_ref(self) -> str:
        return self.event.external_ref

    @property
    def parent_ref(self) -> str:
        return self.event.parent_ref

    @property
    def currency(self) -> str:
        return self.event.currency

    @property
    def event_at_utc(self) -> datetime:
        return self.event.event_at_utc


def vn_date(ts_utc: datetime) -> date:
    """Return the Vietnam calendar date of a timestamp (naive inputs are UTC)."""
    aware = ts_utc.replace(tzinfo=UTC) if ts_utc.tzinfo is None else ts_utc
    return aware.astimezone(VN_TZ).date()


def read_ledger_events(answers_dir: Path, connector: str) -> list[LedgerEvent]:
    """Money events of ``connector`` from the ledger, ordered by ``(event_at_utc, event_type, external_ref)``."""
    events = [
        LedgerEvent(
            event_type=row["event_type"],
            connector=row["connector"],
            external_ref=row["external_ref"],
            parent_ref=row["parent_ref"],
            merchant_id=row["merchant_id"],
            card_network=row["card_network"],
            amount_minor=int(row["amount_minor"]),
            currency=row["currency"],
            event_at_utc=parse_utc(row["event_at_utc"]),
            card_funding=row["card_funding"],
            issuer_country=row["issuer_country"],
            authorized_at_utc=parse_utc(row["authorized_at_utc"]) if row["authorized_at_utc"] else None,
        )
        for row in read_days(answers_dir)
        if row["connector"] == connector and row["event_type"] in MONEY_EVENT_TYPES
    ]
    events.sort(key=lambda e: (e.event_at_utc, MONEY_EVENT_TYPES.index(e.event_type), e.external_ref))
    return events


def region_of(issuer_country: str) -> str | None:
    """Spec Lát B §3.2: issued in VN is DOMESTIC, any other country INTERNATIONAL, unknown None."""
    if not issuer_country:
        return None
    return "DOMESTIC" if issuer_country == "VN" else "INTERNATIONAL"


def event_cost(ev: LedgerEvent) -> CostRow:
    """The tariff row of ``ev`` by the same rule as core.money_event (region and funding, wildcards)."""
    return match_cost(
        ev.connector, ev.card_network, ev.currency, ev.event_date_vn,
        region_type=region_of(ev.issuer_country), card_funding=ev.card_funding or None,
    )


def _expected_fee(event: LedgerEvent, cost: CostRow) -> int:
    if event.event_type == "settled":
        return fee_minor(event.amount_minor, cost)
    if event.event_type == "chargeback_fee":
        return cost.chargeback_fee_minor
    # Refunds return no fee (GIẢ ĐỊNH, decisions/012); chargeback and its reversal carry no fee.
    return 0


def plan_settlement(events: Iterable[LedgerEvent]) -> list[Planned]:
    """Due date, unsigned gross and expected fee of each money event (docs/05 §7.1, §7.2)."""
    planned: list[Planned] = []
    for ev in events:
        event_date = ev.event_date_vn
        cost = event_cost(ev)
        delay = _DISPUTE_DELAY_DAYS if ev.event_type in _DISPUTE_EVENTS else cost.settlement_delay_days
        planned.append(
            Planned(
                event=ev,
                due_date=add_business_days(event_date, delay),
                gross_minor=abs(ev.amount_minor),
                fee_minor=_expected_fee(ev, cost),
            )
        )
    return planned


def first_event_date(planned: Sequence[Planned]) -> date | None:
    return min((p.event.event_date_vn for p in planned), default=None)
