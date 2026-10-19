"""Plan the whole life of one order at creation time (docs/05 §4.3–§4.8).

simulate_order returns every insert/update the order will cause, each stamped with
its business time. The engine pushes them into the ledger; nothing here touches a DB.
When `notes` is given, every decision also appends a human-readable reason; notes never
draw random numbers, so the plan is identical with or without them (used by `trace`).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta

import numpy as np

from tohaku_sim.behavior.amounts import sample_amount
from tohaku_sim.behavior.approval import AttemptContext, amount_in_vnd, approve_probability
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.decline import declined_status, pick_authentication_failure, pick_decline
from tohaku_sim.behavior.routing import (
    auto_retry_connector,
    first_connector,
    first_routing_approach,
    manual_retry_connector,
)
from tohaku_sim.config import SimConfig
from tohaku_sim.ledger.events import Event
from tohaku_sim.rng import hyperswitch_id
from tohaku_sim.world.cards import NETWORK_LABELS, Card, CardWorld, card_payment_method_data, new_card
from tohaku_sim.world.connectors import connector_transaction_id
from tohaku_sim.world.decline_codes import DeclineCode, error_columns

SESSION_MINUTES = 15


@dataclass(frozen=True)
class ApprovalDraw:
    connector: str
    p: float
    approved: bool


@dataclass
class OrderPlan:
    payment_id: str
    events: list[Event] = field(default_factory=list)
    draws: list[ApprovalDraw] = field(default_factory=list)


@dataclass(frozen=True)
class _Outcome:
    kind: str                       # approved | declined | auth_failed | abandoned | hanging
    at: datetime
    decline: DeclineCode | None = None


Notes = list[tuple[datetime, str]]


def simulate_order(
    cfg: SimConfig, card_world: CardWorld, arrival: Arrival, rng: np.random.Generator, notes: Notes | None = None,
) -> OrderPlan:
    return _OrderSim(cfg, card_world, arrival, rng, notes).run()


class _OrderSim:
    def __init__(
        self, cfg: SimConfig, card_world: CardWorld, arrival: Arrival, rng: np.random.Generator, notes: Notes | None,
    ):
        self.cfg, self.cards, self.rng, self.notes = cfg, card_world, rng, notes
        self.merchant = arrival.merchant
        self.created_at = arrival.created_at
        m = self.merchant
        self.currency = "USD" if rng.random() < m.usd_share else "VND"
        self.amount = sample_amount(rng, cfg.amounts[m.industry], self.currency)
        self.amount_vnd = amount_in_vnd(cfg.approval, self.amount, self.currency)
        lc = cfg.lifecycle
        manual_share = lc.manual_capture_share.get(m.industry, lc.manual_capture_share_default)
        self.capture_method = "manual" if rng.random() < manual_share else "automatic"
        self.payment_id = hyperswitch_id(rng, "pay")
        self.plan = OrderPlan(self.payment_id)
        self.intent_status: str | None = None
        self._note(self.created_at, f"order at {m.merchant_id} ({m.industry}): {self.amount} {self.currency}, "
                                    f"capture {self.capture_method} (manual share {manual_share:.2f})")

    def _note(self, at: datetime, text: str) -> None:
        if self.notes is not None:
            self.notes.append((at, text))

    # ---- event helpers -------------------------------------------------------------

    def _intent_key(self) -> dict[str, str]:
        return {"payment_id": self.payment_id, "merchant_id": self.merchant.merchant_id}

    def _attempt_key(self, attempt_id: str) -> dict[str, str]:
        return {"attempt_id": attempt_id, "merchant_id": self.merchant.merchant_id}

    def _emit(self, at: datetime, op: str, table: str, key: dict[str, str], values: dict) -> None:
        self.plan.events.append(Event(at, op, table, key, {**values, "modified_at": at}))

    def _set_intent(self, at: datetime, status: str, **extra) -> None:
        if status == self.intent_status and not extra:
            return
        self.intent_status = status
        self._emit(at, "update", "payment_intent", self._intent_key(), {"status": status, **extra})

    def _set_attempt(self, at: datetime, attempt_id: str, status: str, **extra) -> None:
        self._emit(at, "update", "payment_attempt", self._attempt_key(attempt_id), {"status": status, **extra})

    def _wait(self, at: datetime, timing: str) -> datetime:
        lo, hi = getattr(self.cfg.timings_s, timing)
        return at + timedelta(seconds=float(self.rng.uniform(lo, hi)))

    def _draw(self, at: datetime, ctx: AttemptContext) -> bool:
        p = approve_probability(self.cfg.approval, ctx)
        u = float(self.rng.random())
        approved = u < p
        self.plan.draws.append(ApprovalDraw(ctx.connector, p, approved))
        self._note(at, f"approval on {ctx.connector}: p={p:.3f}, draw={u:.3f} -> {'approved' if approved else 'declined'}")
        return approved

    def _three_ds_rate(self, card: Card) -> float:
        rates = self.cfg.lifecycle.three_ds_rate
        if card.network == "napas":
            return rates["napas"]
        return rates["domestic"] if card.domestic else rates["international"]

    # ---- order -----------------------------------------------------------------------

    def run(self) -> OrderPlan:
        cfg, lc, rng, m = self.cfg, self.cfg.lifecycle, self.rng, self.merchant
        card = new_card(self.cards, cfg.cards, rng, self.currency)
        t = self.created_at
        self._note(t, f"card {card.network} BIN {card.bin.bin} ({card.issuer.name}, "
                      f"{'domestic' if card.domestic else 'international'} {card.card_type})")
        self.intent_status = "requires_payment_method"
        self._emit(t, "insert", "payment_intent", self._intent_key(), {
            "status": "requires_payment_method",
            "amount": self.amount,
            "currency": self.currency,
            "created_at": t,
            "active_attempt_id": f"{self.payment_id}_1",
            "attempt_count": 1,
            "profile_id": m.profile_id,
            "fingerprint_id": card.fingerprint_id,
            "session_expiry": t + timedelta(minutes=SESSION_MINUTES),
        })
        tried: set[str] = set()
        connector = first_connector(rng, m)
        retry_type, routing = None, first_routing_approach(rng, lc)
        self._note(t, f"first connector {connector} ({routing})")
        auto_retries, after_hard = 0, False
        for attempt_no in range(1, lc.max_attempts + 1):
            tried.add(connector)
            outcome = self._attempt(t, attempt_no, connector, card, retry_type, routing, after_hard)
            if outcome.kind in ("approved", "abandoned", "hanging"):
                return self.plan
            t = outcome.at
            if attempt_no == lc.max_attempts:
                break
            if (
                outcome.kind == "declined"
                and outcome.decline.retryable
                and auto_retries < lc.max_auto_retries
                and rng.random() < lc.auto_retry_share
            ):
                nxt = auto_retry_connector(m, tried, card, cfg.approval)
                if nxt is not None:
                    self._note(t, f"{outcome.decline.code} is retryable -> PSP auto-retries on {nxt}")
                    auto_retries += 1
                    connector, retry_type, routing, after_hard = nxt, "auto_retry", "default_fallback", False
                    t = self._wait(t, "auto_retry_gap")
                    continue
            if rng.random() < lc.manual_retry_share:
                new = rng.random() < lc.manual_retry_new_card_share
                if new:
                    card = new_card(self.cards, cfg.cards, rng, self.currency)
                connector = manual_retry_connector(rng, m, connector, lc)
                self._note(t, f"customer tries again on {connector}" + (f" with a new card BIN {card.bin.bin}" if new else ""))
                retry_type, routing = "manual_retry", "rule_based_routing"
                after_hard = outcome.kind == "declined" and not outcome.decline.retryable
                t = self._wait(t, "manual_retry_gap")
                continue
            break
        self._note(t, "no retry left or customer gives up -> order fails")
        self._set_intent(self._wait(t, "give_up"), "failed")
        return self.plan

    # ---- one attempt -----------------------------------------------------------------

    def _attempt(
        self, t: datetime, attempt_no: int, connector: str, card: Card,
        retry_type: str | None, routing: str, after_hard: bool,
    ) -> _Outcome:
        cfg, lc, rng, m = self.cfg, self.cfg.lifecycle, self.rng, self.merchant
        attempt_id = f"{self.payment_id}_{attempt_no}"
        rate = self._three_ds_rate(card)
        three_ds = rng.random() < rate
        self._note(t, f"attempt {attempt_no} on {connector}: 3DS {'yes' if three_ds else 'no'} (rate {rate:.2f})")
        self._emit(t, "insert", "payment_attempt", self._attempt_key(attempt_id), {
            "payment_id": self.payment_id,
            "status": "started",
            "amount": self.amount,
            "currency": self.currency,
            "net_amount": self.amount,
            "amount_capturable": 0,
            "confirm": True,
            "connector": connector,
            "merchant_connector_id": m.mca_ids[connector],
            "profile_id": m.profile_id,
            "payment_method": "card",
            "payment_method_type": card.card_type,
            "card_network": NETWORK_LABELS[card.network],
            "payment_method_data": card_payment_method_data(card),
            "authentication_type": "three_ds" if three_ds else "no_three_ds",
            "capture_method": self.capture_method,
            "routing_approach": routing,
            "retry_type": retry_type,
            "created_at": t,
        })
        extra = {} if attempt_no == 1 else {"active_attempt_id": attempt_id, "attempt_count": attempt_no}
        self._set_intent(t, "processing", **extra)

        if three_ds:
            t = self._wait(t, "three_ds_start")
            self._set_attempt(t, attempt_id, "authentication_pending")
            self._set_intent(t, "requires_customer_action")
            if rng.random() < lc.three_ds_drop_rate:
                if rng.random() < lc.three_ds_fail_share:
                    t = self._wait(t, "three_ds_fail")
                    code = pick_authentication_failure(rng, connector)
                    self._note(t, f"3DS fails: {code.code}")
                    self._set_attempt(t, attempt_id, "authentication_failed",
                                      **error_columns(code, NETWORK_LABELS[card.network]))
                    self._set_intent(t, "requires_payment_method")
                    return _Outcome("auth_failed", t, code)
                self._note(t, "customer abandons 3DS (attempt stays authentication_pending)")
                return _Outcome("abandoned", t)
            t = self._wait(t, "otp")
            self._set_attempt(t, attempt_id, "authentication_successful")
            self._set_intent(t, "processing")

        t = self._wait(t, "to_authorizing")
        self._set_attempt(t, attempt_id, "authorizing")
        txn_id = connector_transaction_id(rng, connector)
        ctx = AttemptContext(connector, card, self.amount_vnd, t.hour, after_hard)

        if self.capture_method == "automatic" and rng.random() < lc.hanging_rate:
            t = self._wait(t, "connector_response")
            self._set_attempt(t, attempt_id, "pending", connector_transaction_id=txn_id)
            resolved = rng.random() < lc.hanging_resolved_share
            self._note(t, "connector does not answer -> attempt hangs" + ("" if resolved else " forever"))
            if resolved:
                later = self._wait(t, "hanging_resolve")
                if self._draw(later, ctx):
                    self._set_attempt(later, attempt_id, "charged")
                    self._set_intent(later, "succeeded", amount_captured=self.amount)
                else:
                    code = pick_decline(rng, cfg.declines, connector)
                    self._note(later, f"decline {code.code} [{code.group}]")
                    self._set_attempt(later, attempt_id, declined_status(rng, cfg.declines),
                                      **error_columns(code, NETWORK_LABELS[card.network]))
                    self._set_intent(later, "failed")
            return _Outcome("hanging", t)

        approved = self._draw(t, ctx)
        t = self._wait(t, "connector_response")
        if not approved:
            code = pick_decline(rng, cfg.declines, connector)
            self._note(t, f"decline {code.code} [{code.group}, {'retryable' if code.retryable else 'not retryable'}]")
            self._set_attempt(t, attempt_id, declined_status(rng, cfg.declines),
                              connector_transaction_id=txn_id, **error_columns(code, NETWORK_LABELS[card.network]))
            self._set_intent(t, "requires_payment_method")
            return _Outcome("declined", t, code)
        if self.capture_method == "automatic":
            self._set_attempt(t, attempt_id, "charged", connector_transaction_id=txn_id)
            self._set_intent(t, "succeeded", amount_captured=self.amount)
            return _Outcome("approved", t)
        self._set_attempt(t, attempt_id, "authorized", connector_transaction_id=txn_id, amount_capturable=self.amount)
        self._set_intent(t, "requires_capture")
        self._manual_capture(t, attempt_id)
        return _Outcome("approved", t)

    def _manual_capture(self, t: datetime, attempt_id: str) -> None:
        outcomes = self.cfg.lifecycle.manual_outcomes
        names = ["capture", "void", "capture_failed", "zombie"]
        w = np.array([outcomes[n] for n in names])
        choice = names[self.rng.choice(len(names), p=w / w.sum())]
        self._note(t, f"merchant's manual capture outcome: {choice}")
        if choice == "zombie":
            return                      # nobody captures or voids: attempt stays authorized (docs/05 §4.6)
        if choice == "void":
            t = self._wait(t, "void")
            self._set_attempt(t, attempt_id, "void_initiated")
            t = self._wait(t, "capture_settle")
            self._set_attempt(t, attempt_id, "voided", amount_capturable=0)
            self._set_intent(t, "cancelled")
            return
        t = self._wait(t, "manual_capture")
        self._set_attempt(t, attempt_id, "capture_initiated")
        t = self._wait(t, "capture_settle")
        if choice == "capture":
            self._set_attempt(t, attempt_id, "charged", amount_capturable=0)
            self._set_intent(t, "succeeded", amount_captured=self.amount)
        else:
            self._set_attempt(t, attempt_id, "capture_failed", amount_capturable=0)
            self._set_intent(t, "failed")
