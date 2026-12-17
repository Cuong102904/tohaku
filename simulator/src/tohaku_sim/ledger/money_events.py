"""Money event ledger: the answer source for settlement files (spec 2026-12-10 Lát A §3.1).

The ledger listens to every engine event (``run_backfill(on_event=...)``) and emits one row the first
time an entity reaches a money state. It never reads the OLTP, so settlement answers are
independent of what was written to Postgres (docs/05 §13.3).
"""
from __future__ import annotations

import csv
import gzip
import io
import os
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

from tohaku_sim.clock import VN_TZ
from tohaku_sim.ledger.events import Event
from tohaku_sim.world.dispute_reasons import CATALOG

SCHEMA_VERSION = 2
LEDGER_DIR = "money_events"

COLUMNS = (
    "schema_version",
    "event_type",
    "connector",
    "external_ref",
    "parent_ref",
    "payment_id",
    "attempt_id",
    "merchant_id",
    "card_network",
    "card_funding",
    "issuer_country",
    "amount_minor",
    "currency",
    "event_at_utc",
    "authorized_at_utc",
    "is_fraud_reason",
)

MONEY_EVENT_TYPES = ("settled", "refund", "chargeback", "chargeback_fee", "chargeback_reversal")
NON_MONEY_EVENT_TYPES = ("dispute_opened",)

_FRAUD_CODES = frozenset((r.connector, r.code) for r in CATALOG if r.is_fraud)


class LedgerInvariantError(RuntimeError):
    """The engine produced an event sequence the ledger rules do not allow."""


@dataclass(frozen=True, slots=True)
class MoneyEvent:
    event_type: str
    connector: str
    external_ref: str
    parent_ref: str
    payment_id: str
    attempt_id: str
    merchant_id: str
    card_network: str
    card_funding: str
    issuer_country: str
    amount_minor: int
    currency: str
    event_at: datetime  # timezone-aware
    authorized_at: datetime | None
    is_fraud_reason: bool

    @property
    def event_date_vn(self) -> date:
        return self.event_at.astimezone(VN_TZ).date()

    def as_row(self) -> list[str]:
        return [
            str(SCHEMA_VERSION),
            self.event_type,
            self.connector,
            self.external_ref,
            self.parent_ref,
            self.payment_id,
            self.attempt_id,
            self.merchant_id,
            self.card_network,
            self.card_funding,
            self.issuer_country,
            str(self.amount_minor),
            self.currency,
            format_utc(self.event_at),
            format_utc(self.authorized_at) if self.authorized_at is not None else "",
            "true" if self.is_fraud_reason else "false",
        ]


def format_utc(dt: datetime) -> str:
    if dt.tzinfo is None:
        raise ValueError("ledger timestamps must be timezone-aware")
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_utc(text: str) -> datetime:
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=UTC)


@dataclass(slots=True)
class _Attempt:
    payment_id: str
    merchant_id: str
    connector: str
    amount: int
    currency: str
    card_network: str
    card_funding: str
    issuer_country: str
    capture_method: str
    sandbox: bool
    txn_id: str | None = None
    authorized_at: datetime | None = None
    settled: bool = False
    captures_charged: int = 0


@dataclass(slots=True)
class _Capture:
    attempt_key: tuple[str, str]
    amount: int
    currency: str
    charged: bool = False


@dataclass(slots=True)
class _Refund:
    attempt_key: tuple[str, str]
    amount: int
    currency: str
    succeeded: bool = False


@dataclass(slots=True)
class _Dispute:
    attempt_key: tuple[str, str]
    connector_dispute_id: str
    amount: int
    currency: str
    is_fraud: bool
    charged_back: bool = False
    reversed: bool = False


class MoneyLedger:
    """Turn the engine's event stream into money events (first time a state is reached)."""

    def __init__(self, sandbox_mca_ids: Iterable[str]) -> None:
        self._sandbox = frozenset(sandbox_mca_ids)
        self._attempts: dict[tuple[str, str], _Attempt] = {}
        self._captures: dict[str, _Capture] = {}
        self._refunds: dict[tuple[str, str], _Refund] = {}
        self._disputes: dict[str, _Dispute] = {}
        self._pending: dict[date, list[MoneyEvent]] = {}

    # ---- event intake --------------------------------------------------------------

    def add(self, event: Event) -> None:
        handler = _HANDLERS.get(event.table)
        if handler is not None:
            handler(self, event)

    def _on_attempt(self, ev: Event) -> None:
        key = (ev.key["merchant_id"], ev.key["attempt_id"])
        v = ev.values
        if ev.op == "insert":
            card = (v.get("payment_method_data") or {}).get("card") or {}
            self._attempts[key] = _Attempt(
                payment_id=v["payment_id"],
                merchant_id=ev.key["merchant_id"],
                connector=v["connector"],
                amount=int(v["amount"]),
                currency=v["currency"],
                card_network=v.get("card_network") or "",
                card_funding=v.get("payment_method_type") or "",
                issuer_country=card.get("card_issuing_country_code") or "",
                capture_method=v.get("capture_method") or "automatic",
                sandbox=v.get("merchant_connector_id") in self._sandbox,
            )
            return
        att = self._attempts.get(key)
        if att is None:
            raise LedgerInvariantError(f"update of unknown attempt {key}")
        if v.get("connector_transaction_id"):
            att.txn_id = v["connector_transaction_id"]
        status = v.get("status")
        if status in ("authorized", "charged") and att.authorized_at is None:
            att.authorized_at = ev.at
        if status != "charged" or att.settled:
            return
        att.settled = True
        if att.capture_method == "manual_multiple":
            if att.captures_charged == 0:
                raise LedgerInvariantError(f"manual_multiple attempt {key} charged before any captures row")
            return
        if att.sandbox:
            return
        self._emit(att, "settled", att.txn_id, att.amount, att.currency, ev.at, is_fraud=False, attempt_key=key)

    def _on_capture(self, ev: Event) -> None:
        cap_id = ev.key["capture_id"]
        v = ev.values
        if ev.op == "insert":
            key = (v["merchant_id"], v["authorized_attempt_id"])
            self._captures[cap_id] = _Capture(attempt_key=key, amount=int(v["amount"]), currency=v["currency"])
            return
        cap = self._captures[cap_id]
        if v.get("status") != "charged" or cap.charged:
            return
        cap.charged = True
        att = self._attempts[cap.attempt_key]
        att.captures_charged += 1
        if att.sandbox:
            return
        self._emit(att, "settled", v["connector_capture_id"], cap.amount, cap.currency, ev.at,
                   is_fraud=False, attempt_key=cap.attempt_key)

    def _on_refund(self, ev: Event) -> None:
        key = (ev.key["merchant_id"], ev.key["refund_id"])
        v = ev.values
        if ev.op == "insert":
            self._refunds[key] = _Refund(
                attempt_key=(ev.key["merchant_id"], v["attempt_id"]),
                amount=int(v["refund_amount"]),
                currency=v["currency"],
            )
            return
        ref = self._refunds[key]
        if v.get("refund_status") != "success" or ref.succeeded:
            return
        ref.succeeded = True
        att = self._attempts[ref.attempt_key]
        if att.sandbox:
            return
        self._emit(att, "refund", v["connector_refund_id"], -ref.amount, ref.currency, ev.at,
                   is_fraud=False, attempt_key=ref.attempt_key)

    def _on_dispute(self, ev: Event) -> None:
        key = ev.key["dispute_id"]
        v = ev.values
        if ev.op == "insert":
            attempt_key = (v["merchant_id"], v["attempt_id"])
            disp = _Dispute(
                attempt_key=attempt_key,
                connector_dispute_id=v["connector_dispute_id"],
                amount=int(v["dispute_amount"]),
                currency=v["currency"],
                is_fraud=(v["connector"], v["connector_reason_code"]) in _FRAUD_CODES,
            )
            self._disputes[key] = disp
            att = self._attempts[attempt_key]
            if not att.sandbox:
                self._emit(att, "dispute_opened", disp.connector_dispute_id, 0, disp.currency, ev.at,
                           is_fraud=disp.is_fraud, attempt_key=attempt_key)
            if v.get("dispute_stage") == "dispute":
                self._charge_back(disp, ev.at)
            return
        disp = self._disputes[key]
        if v.get("dispute_stage") == "dispute":
            self._charge_back(disp, ev.at)
        if v.get("dispute_status") == "dispute_won" and not disp.reversed:
            disp.reversed = True
            att = self._attempts[disp.attempt_key]
            if not att.sandbox:
                self._emit(att, "chargeback_reversal", disp.connector_dispute_id, disp.amount, disp.currency,
                           ev.at, is_fraud=disp.is_fraud, attempt_key=disp.attempt_key)

    def _charge_back(self, disp: _Dispute, at: datetime) -> None:
        if disp.charged_back:
            return
        disp.charged_back = True
        att = self._attempts[disp.attempt_key]
        if att.sandbox:
            return
        self._emit(att, "chargeback", disp.connector_dispute_id, -disp.amount, disp.currency, at,
                   is_fraud=disp.is_fraud, attempt_key=disp.attempt_key)
        self._emit(att, "chargeback_fee", disp.connector_dispute_id, 0, disp.currency, at,
                   is_fraud=disp.is_fraud, attempt_key=disp.attempt_key)

    def _emit(
        self,
        att: _Attempt,
        event_type: str,
        external_ref: str | None,
        amount: int,
        currency: str,
        at: datetime,
        *,
        is_fraud: bool,
        attempt_key: tuple[str, str],
    ) -> None:
        if not external_ref or not att.txn_id:
            raise LedgerInvariantError(f"{event_type} of attempt {attempt_key} has no connector reference")
        row = MoneyEvent(
            event_type=event_type,
            connector=att.connector,
            external_ref=external_ref,
            parent_ref=att.txn_id,
            payment_id=att.payment_id,
            attempt_id=attempt_key[1],
            merchant_id=att.merchant_id,
            card_network=att.card_network,
            card_funding=att.card_funding,
            issuer_country=att.issuer_country,
            amount_minor=amount,
            currency=currency,
            event_at=at,
            authorized_at=att.authorized_at,
            is_fraud_reason=is_fraud,
        )
        self._pending.setdefault(row.event_date_vn, []).append(row)

    # ---- output --------------------------------------------------------------------

    def take_day(self, day: date) -> list[MoneyEvent]:
        """Rows whose Vietnam date is ``day`` (removed from the buffer)."""
        return self._pending.pop(day, [])

    def take_all(self) -> list[MoneyEvent]:
        rows = [r for d in sorted(self._pending) for r in self._pending[d]]
        self._pending.clear()
        return rows


_HANDLERS = {
    "payment_attempt": MoneyLedger._on_attempt,
    "captures": MoneyLedger._on_capture,
    "refund": MoneyLedger._on_refund,
    "dispute": MoneyLedger._on_dispute,
}


def ledger_path(answers_dir: Path, day: date) -> Path:
    return answers_dir / LEDGER_DIR / f"{day.isoformat()}.csv.gz"


def render_day(rows: Iterable[MoneyEvent]) -> bytes:
    """Deterministic bytes of one day file (gzip mtime 0)."""
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(COLUMNS)
    for row in rows:
        writer.writerow(row.as_row())
    out = io.BytesIO()
    with gzip.GzipFile(fileobj=out, mode="wb", mtime=0, filename="") as gz:
        gz.write(buf.getvalue().encode("utf-8"))
    return out.getvalue()


def write_day(answers_dir: Path, day: date, rows: Iterable[MoneyEvent]) -> Path:
    path = ledger_path(answers_dir, day)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(render_day(rows))
    os.replace(tmp, path)
    return path


class LedgerVersionError(ValueError):
    """An answer file was written by a different answer schema version."""


def read_days(answers_dir: Path, start: date | None = None, end_exclusive: date | None = None) -> Iterator[dict]:
    """Yield ledger rows as dicts for days in ``[start, end_exclusive)``; fail fast on a version mismatch."""
    folder = answers_dir / LEDGER_DIR
    if not folder.is_dir():
        raise FileNotFoundError(f"{folder} not found; run `tohaku-sim backfill` or `tohaku-sim money-log` first")
    for path in sorted(folder.glob("*.csv.gz")):
        day = date.fromisoformat(path.name.removesuffix(".csv.gz"))
        if (start is not None and day < start) or (end_exclusive is not None and day >= end_exclusive):
            continue
        with gzip.open(path, "rt", encoding="utf-8", newline="") as fh:
            for row in csv.DictReader(fh):
                if row.get("schema_version") != str(SCHEMA_VERSION):
                    raise LedgerVersionError(
                        f"{path}: schema_version {row.get('schema_version')!r}, expected {SCHEMA_VERSION}; "
                        "regenerate with `tohaku-sim money-log`"
                    )
                yield row


class LedgerWriter:
    """Engine callbacks that write one ledger file per simulated Vietnam day."""

    def __init__(self, answers_dir: Path, sandbox_mca_ids: Iterable[str]) -> None:
        self.answers_dir = answers_dir
        self.ledger = MoneyLedger(sandbox_mca_ids)
        self.rows_written = 0

    def on_event(self, event: Event) -> None:
        self.ledger.add(event)

    def on_day_done(self, day: date) -> None:
        rows = self.ledger.take_day(day)
        write_day(self.answers_dir, day, rows)
        self.rows_written += len(rows)
        leftover = [d for d in self.ledger._pending if d <= day]
        if leftover:
            raise LedgerInvariantError(f"ledger rows of {leftover} arrived after their day was written")
