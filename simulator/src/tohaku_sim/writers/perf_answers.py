"""Independent answers for KPI-PERF-01..06 (spec 2026-12-10-perf-analytics, section 6).

Computed from the ``OrderPlan`` of each order, never from SQL or from the rows the OLTP sink
wrote, so the platform marts can be checked against a source that does not share their code.
Two files, one per grain the marts have:

* ``perf_attempt_expected.csv``: attempts per VN day x connector x merchant x ... (attempt grain);
* ``perf_order_expected.csv``: orders per VN day of the intent x ... (intent grain).

The status classes follow docs/02 section 4.4. An ``authentication_pending`` attempt is
``abandoned`` once ``created_at + timeout`` is at or before ``cutoff`` (docs/02 PERF-06); the
platform must run with the ``as_of`` recorded in ``perf_meta.json`` so both cut at the same instant.
The data platform never reads this directory.
"""

from __future__ import annotations

import csv
import json
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.lifecycle import OrderPlan
from tohaku_sim.clock import VN_TZ
from tohaku_sim.world.decline_codes import CATALOG

PERF_ATTEMPT_FILE = "perf_attempt_expected.csv"
PERF_ORDER_FILE = "perf_order_expected.csv"
PERF_META_FILE = "perf_meta.json"

_APPROVED = frozenset(
    {
        "authorized",
        "charged",
        "partial_charged",
        "partial_charged_and_chargeable",
        "partially_authorized",
        "capture_initiated",
        "capture_failed",
        "void_initiated",
        "voided",
        "void_failed",
        "voided_post_charge",
        "auto_refunded",
    }
)
_DECLINED = frozenset({"failure", "authorization_failed", "authentication_failed"})
_BLOCKED = frozenset({"router_declined"})
_ANOMALOUS = frozenset({"integrity_failure"})
_PASSED_3DS_PROCESSING = frozenset({"authentication_successful", "authorizing", "pending"})

_CODES = {(c.connector, c.code): c for c in CATALOG}

_ATTEMPT_HEADER = [
    "date_vn",
    "connector",
    "merchant_id",
    "currency",
    "card_network",
    "status_class",
    "error_group",
    "error_hardness",
    "three_ds_outcome",
    "retry_type",
    "n_attempts",
    "amount_minor",
]
_ORDER_HEADER = [
    "date_vn",
    "merchant_id",
    "currency",
    "first_sent_connector",
    "first_sent_class",
    "attempts_sent",
    "is_converted",
    "is_rescued",
    "rescue_kind",
    "n_orders",
    "amount_minor",
]


def status_class(status: str) -> str:
    if status in _APPROVED:
        return "approved"
    if status in _DECLINED:
        return "declined"
    if status in _BLOCKED:
        return "blocked"
    if status in _ANOMALOUS:
        return "anomalous"
    return "processing"


def _bool(value: bool) -> str:
    return "true" if value else "false"


class PerfCounter:
    """Aggregates the final state of every attempt and order of a backfill run."""

    def __init__(self, cutoff: datetime, three_ds_timeout_minutes: int = 15) -> None:
        self._cutoff = cutoff
        self._timeout = timedelta(minutes=three_ds_timeout_minutes)
        self._attempts: dict[tuple, list[int]] = defaultdict(lambda: [0, 0])
        self._orders: dict[tuple, list[int]] = defaultdict(lambda: [0, 0])

    def add(self, arrival: Arrival, plan: OrderPlan) -> None:
        del arrival  # prod orders only (the engine does not call this for test and sandbox streams)
        attempts: dict[tuple[str, str], dict] = {}
        intents: dict[tuple[str, str], dict] = {}
        for event in plan.events:  # already sorted by business time; the queue keeps this order
            if event.at >= self._cutoff:
                continue
            if event.table == "payment_attempt":
                ident = (event.key["attempt_id"], event.key["merchant_id"])
                if event.op == "insert":
                    attempts[ident] = {
                        **event.values,
                        "merchant_id": event.key["merchant_id"],
                        "attempt_id": event.key["attempt_id"],
                    }
                elif ident in attempts:
                    attempts[ident].update(event.values)
            elif event.table == "payment_intent" and event.op == "insert":
                intents[(event.key["payment_id"], event.key["merchant_id"])] = {**event.values}
        by_intent: dict[tuple[str, str], list[dict]] = defaultdict(list)
        for attempt in attempts.values():
            self._add_attempt(attempt)
            by_intent[(attempt["payment_id"], attempt["merchant_id"])].append(attempt)
        for ident, intent in intents.items():
            self._add_order(ident, intent, by_intent.get(ident, []))

    # -- attempts -------------------------------------------------------------------------------

    def _three_ds_outcome(self, attempt: dict, klass: str) -> str:
        if klass in ("blocked", "anomalous") or attempt.get("authentication_type") != "three_ds":
            return "none"
        status = attempt["status"]
        if status == "authentication_failed":
            return "failed"
        if status == "authentication_pending":
            return (
                "abandoned" if attempt["created_at"] + self._timeout <= self._cutoff else "pending"
            )
        if klass in ("approved", "declined") or status in _PASSED_3DS_PROCESSING:
            return "passed"
        return "pending"

    @staticmethod
    def _error(attempt: dict, klass: str) -> tuple[str, str]:
        if klass == "blocked":
            return "psp_blocked", "hard"
        if klass != "declined":
            return "", ""
        code = _CODES.get((attempt["connector"], attempt.get("error_code")))
        if code is None or code.group == "unmapped":
            return "unclassified", "unknown"
        return code.group, "soft" if code.retryable else "hard"

    def _add_attempt(self, attempt: dict) -> None:
        klass = status_class(attempt["status"])
        group, hardness = self._error(attempt, klass)
        key = (
            attempt["created_at"].astimezone(VN_TZ).date().isoformat(),
            attempt["connector"],
            attempt["merchant_id"],
            attempt["currency"],
            attempt.get("card_network") or "",
            klass,
            group,
            hardness,
            self._three_ds_outcome(attempt, klass),
            attempt.get("retry_type") or "",
        )
        cell = self._attempts[key]
        cell[0] += 1
        cell[1] += attempt["amount"]

    # -- orders ---------------------------------------------------------------------------------

    def _add_order(self, ident: tuple[str, str], intent: dict, attempts: list[dict]) -> None:
        sent = sorted(
            (a for a in attempts if status_class(a["status"]) in ("approved", "declined")),
            key=lambda a: (a["created_at"], a["attempt_id"]),
        )
        if not sent:
            return
        classes = [status_class(a["status"]) for a in sent]
        converted = "approved" in classes
        rescued = classes[0] == "declined" and converted
        kind = ""
        if rescued:
            first_ok = classes.index("approved")
            kinds = {a.get("retry_type") for a in sent[1 : first_ok + 1]}
            kinds.discard(None)
            kind = "" if not kinds else (next(iter(kinds)) if len(kinds) == 1 else "mixed")
        key = (
            intent["created_at"].astimezone(VN_TZ).date().isoformat(),
            ident[1],
            intent["currency"],
            sent[0]["connector"],
            classes[0],
            len(sent),
            _bool(converted),
            _bool(rescued),
            kind,
        )
        cell = self._orders[key]
        cell[0] += 1
        cell[1] += intent["amount"]

    # -- output ---------------------------------------------------------------------------------

    def write(self, answers_dir: Path) -> None:
        answers_dir.mkdir(parents=True, exist_ok=True)
        with open(answers_dir / PERF_ATTEMPT_FILE, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(_ATTEMPT_HEADER)
            for key, (n, amount) in sorted(self._attempts.items()):
                writer.writerow([*key, n, amount])
        with open(answers_dir / PERF_ORDER_FILE, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(_ORDER_HEADER)
            for key, (n, amount) in sorted(self._orders.items()):
                writer.writerow([*key, n, amount])
        meta = {
            "as_of": (self._cutoff - timedelta(days=1)).astimezone(VN_TZ).date().isoformat(),
            "three_ds_timeout_minutes": int(self._timeout.total_seconds() // 60),
        }
        (answers_dir / PERF_META_FILE).write_text(json.dumps(meta, indent=2), encoding="utf-8")
