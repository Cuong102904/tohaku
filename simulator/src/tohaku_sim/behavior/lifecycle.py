"""Plan the whole life of one order at creation time (docs/05 §4.3–§4.8).

simulate_order returns every insert/update the order will cause, each stamped with
its business time. The engine pushes them into the ledger; nothing here touches a DB.
When `notes` is given, every decision also appends a human-readable reason; notes never
draw random numbers, so the plan is identical with or without them (used by `trace`).
"""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta

import numpy as np

from tohaku_sim.behavior.amounts import sample_amount
from tohaku_sim.behavior.approval import AttemptContext, amount_in_vnd, approve_probability
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.decline import declined_status, pick_authentication_failure, pick_decline
from tohaku_sim.behavior.post_capture import (
    BlocklistSchedule,
    schedule_dispute_events,
    schedule_refund_events,
    split_capture_amounts,
)
from tohaku_sim.behavior.routing import (
    auto_retry_connector,
    first_connector,
    first_routing_approach,
    manual_retry_connector,
)
from tohaku_sim.config import SimConfig
from tohaku_sim.ledger.events import Event
from tohaku_sim.rng import hyperswitch_id
from tohaku_sim.world.cards import (
    NETWORK_LABELS,
    Card,
    CardWorld,
    card_payment_method_data,
    new_card,
)
from tohaku_sim.world.connectors import connector_transaction_id
from tohaku_sim.world.customers import CustomerBook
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
    blocklist_schedules: list[BlocklistSchedule] = field(default_factory=list)
    double_charge_payment_id: str | None = None


@dataclass(frozen=True)
class _Outcome:
    kind: str                       # approved | declined | auth_failed | abandoned | hanging
    at: datetime
    decline: DeclineCode | None = None


Notes = list[tuple[datetime, str]]


def simulate_order(
    cfg: SimConfig,
    card_world: CardWorld,
    arrival: Arrival,
    rng: np.random.Generator,
    notes: Notes | None = None,
    *,
    customer_book: CustomerBook | None = None,
    blocked_keys: set[tuple[str, str, str | None]] | None = None,
    blocked_pool: Sequence[Card] = (),
    blocked_attempt_rate: float = 0.0,
) -> OrderPlan:
    return _OrderSim(
        cfg,
        card_world,
        arrival,
        rng,
        notes,
        customer_book=customer_book,
        blocked_keys=blocked_keys,
        blocked_pool=blocked_pool,
        blocked_attempt_rate=blocked_attempt_rate,
    ).run()


class _OrderSim:
    def __init__(
        self,
        cfg: SimConfig,
        card_world: CardWorld,
        arrival: Arrival,
        rng: np.random.Generator,
        notes: Notes | None,
        *,
        customer_book: CustomerBook | None = None,
        blocked_keys: set[tuple[str, str, str | None]] | None = None,
        blocked_pool: Sequence[Card] = (),
        blocked_attempt_rate: float = 0.0,
    ):
        self.cfg, self.cards, self.rng, self.notes = cfg, card_world, rng, notes
        self.arrival = arrival
        self.customer_book = customer_book
        self.blocked_keys = blocked_keys or set()
        self.blocked_pool = blocked_pool
        self.blocked_attempt_rate = blocked_attempt_rate
        self.merchant = arrival.merchant
        self.created_at = arrival.created_at
        self.is_prod = (not self.merchant.is_test) and (arrival.sandbox_connector is None)
        m = self.merchant
        self.currency = "USD" if rng.random() < m.usd_share else "VND"
        self.amount = sample_amount(rng, cfg.amounts[m.industry], self.currency)
        self.amount_vnd = amount_in_vnd(cfg.approval, self.amount, self.currency)
        lc = cfg.lifecycle
        manual_share = lc.manual_capture_share.get(m.industry, lc.manual_capture_share_default)
        is_manual = rng.random() < manual_share
        if is_manual and self.is_prod and rng.random() < lc.manual_multiple_of_manual_share:
            self.capture_method = "manual_multiple"
        elif is_manual:
            self.capture_method = "manual"
        else:
            self.capture_method = "automatic"
        self.payment_id = hyperswitch_id(rng, "pay")
        self.plan = OrderPlan(self.payment_id)
        self.intent_status: str | None = None
        self.customer_id: str | None = None
        self.billing_addr: str | None = None
        self.shipping_addr: str | None = None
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
        t = self.created_at
        customer_id: str | None = None
        billing_addr: str | None = None
        shipping_addr: str | None = None
        if self.customer_book is not None:
            customer_id, billing_addr, shipping_addr, card, cust_events = self.customer_book.resolve(
                m,
                self.cards,
                cfg.cards,
                rng,
                t,
                self.payment_id,
                self.currency,
                blocked_pool=self.blocked_pool,
                blocked_attempt_rate=self.blocked_attempt_rate,
            )
            self.plan.events.extend(cust_events)
        else:
            card = new_card(self.cards, cfg.cards, rng, self.currency)
        self.customer_id = customer_id
        self.billing_addr = billing_addr
        self.shipping_addr = shipping_addr
        self._note(t, f"card {card.network} BIN {card.bin.bin} ({card.issuer.name}, "
                      f"{'domestic' if card.domestic else 'international'} {card.card_type})")
        self.intent_status = "requires_payment_method"
        self._emit(t, "insert", "payment_intent", self._intent_key(), {
            "status": "requires_payment_method",
            "amount": self.amount,
            "currency": self.currency,
            "created_at": t,
            "customer_id": customer_id,
            "billing_address_id": billing_addr,
            "shipping_address_id": shipping_addr,
            "active_attempt_id": f"{self.payment_id}_1",
            "attempt_count": 1,
            "profile_id": m.profile_id,
            "fingerprint_id": card.fingerprint_id,
            "session_expiry": t + timedelta(minutes=SESSION_MINUTES),
        })
        tried: set[str] = set()
        connector = self.arrival.sandbox_connector or first_connector(rng, m)
        retry_type, routing = None, first_routing_approach(rng, lc)
        self._note(t, f"first connector {connector} ({routing})")
        auto_retries, after_hard = 0, False
        max_attempts = 1 if self.arrival.sandbox_connector else lc.max_attempts
        for attempt_no in range(1, max_attempts + 1):
            tried.add(connector)
            outcome = self._attempt(t, attempt_no, connector, card, retry_type, routing, after_hard)
            if outcome.kind in ("approved", "abandoned", "hanging", "blocked"):
                if outcome.kind == "blocked":
                    self._set_intent(outcome.at, "failed")
                self.plan.events.sort(key=lambda e: e.at)
                return self.plan
            t = outcome.at
            if attempt_no == max_attempts:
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
        self.plan.events.sort(key=lambda e: e.at)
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
        mca_id = self.arrival.sandbox_mca_id or m.mca_ids[connector]
        self._emit(t, "insert", "payment_attempt", self._attempt_key(attempt_id), {
            "payment_id": self.payment_id,
            "status": "started",
            "amount": self.amount,
            "currency": self.currency,
            "net_amount": self.amount,
            "amount_capturable": 0,
            "confirm": True,
            "connector": connector,
            "merchant_connector_id": mca_id,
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
        if (m.merchant_id, card.fingerprint_id, m.profile_id) in self.blocked_keys:
            self._note(t, "card matches merchant blocklist -> router_declined")
            self._set_attempt(t, attempt_id, "router_declined")
            return _Outcome("blocked", t)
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
                    self._after_capture(later, attempt_id, connector, mca_id, txn_id, card)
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
        if self.is_prod and rng.random() < cfg.anomalies.integrity_failure_rate:
            self._note(t, "integrity check failure after connector approval")
            self._set_attempt(t, attempt_id, "integrity_failure", connector_transaction_id=txn_id)
            self._set_intent(t, "failed")
            return _Outcome("approved", t)
        if self.capture_method == "automatic":
            self._set_attempt(t, attempt_id, "charged", connector_transaction_id=txn_id)
            self._set_intent(t, "succeeded", amount_captured=self.amount)
            self._after_capture(t, attempt_id, connector, mca_id, txn_id, card)
            return _Outcome("approved", t)
        self._set_attempt(t, attempt_id, "authorized", connector_transaction_id=txn_id, amount_capturable=self.amount)
        self._set_intent(t, "requires_capture")
        self._manual_capture(t, attempt_id, connector, mca_id, txn_id, card)
        return _Outcome("approved", t)

    def _manual_capture(
        self, t: datetime, attempt_id: str, connector: str, mca_id: str, txn_id: str, card: Card
    ) -> None:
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
        if choice != "capture":
            t = self._wait(t, "capture_settle")
            self._set_attempt(t, attempt_id, "capture_failed", amount_capturable=0)
            self._set_intent(t, "failed")
            return
        if self.capture_method == "manual_multiple":
            k = int(self.rng.integers(2, 4))
            parts = split_capture_amounts(self.amount, k, self.rng)
            captured_so_far = 0
            t_cap = t
            for seq, part_amt in enumerate(parts, start=1):
                if seq > 1:
                    t_cap = self._wait(t_cap, "manual_capture")
                cap_id = hyperswitch_id(self.rng, "cap")
                cap_key = {"capture_id": cap_id}
                self._emit(t_cap, "insert", "captures", cap_key, {
                    "payment_id": self.payment_id,
                    "merchant_id": self.merchant.merchant_id,
                    "status": "started",
                    "amount": part_amt,
                    "currency": self.currency,
                    "connector": connector,
                    "authorized_attempt_id": attempt_id,
                    "capture_sequence": seq,
                    "created_at": t_cap,
                })
                t_cap = self._wait(t_cap, "capture_settle")
                self._emit(t_cap, "update", "captures", cap_key, {
                    "status": "charged",
                    "connector_capture_id": f"{txn_id}_c{seq}",
                })
                captured_so_far += part_amt
                if seq < len(parts):
                    self._set_intent(t_cap, "partially_captured", amount_captured=captured_so_far)
                else:
                    self._set_attempt(t_cap, attempt_id, "charged", amount_capturable=0)
                    self._set_intent(t_cap, "succeeded", amount_captured=self.amount)
            self._after_capture(t_cap, attempt_id, connector, mca_id, txn_id, card)
            return
        t = self._wait(t, "capture_settle")
        self._set_attempt(t, attempt_id, "charged", amount_capturable=0)
        self._set_intent(t, "succeeded", amount_captured=self.amount)
        self._after_capture(t, attempt_id, connector, mca_id, txn_id, card)

    def _after_capture(
        self, captured_at: datetime, attempt_id: str, connector: str, mca_id: str, txn_id: str, card: Card
    ) -> None:
        if not self.is_prod:
            return
        cfg, rng, m = self.cfg, self.rng, self.merchant
        anomalies = cfg.anomalies
        if connector == "heron" and rng.random() < anomalies.heron_rollback_rate:
            rb_at = captured_at + timedelta(seconds=float(rng.uniform(*anomalies.heron_rollback_delay_s)))
            self._note(rb_at, "heron status rollback: attempt charged -> authorized, intent -> requires_capture")
            self._set_attempt(rb_at, attempt_id, "authorized")
            self._set_intent(rb_at, "requires_capture")
            return

        refund_rate = cfg.refunds.base_rate * cfg.refunds.mcc_multipliers.get(m.mcc, 1.0)
        if rng.random() < refund_rate:
            self.plan.events.extend(
                schedule_refund_events(
                    cfg,
                    rng,
                    merchant=m,
                    payment_id=self.payment_id,
                    attempt_id=attempt_id,
                    connector=connector,
                    mca_id=mca_id,
                    txn_id=txn_id,
                    currency=self.currency,
                    amount_captured=self.amount,
                    captured_at=captured_at,
                )
            )

        if rng.random() < cfg.disputes.rate:
            d_events, blk_sched = schedule_dispute_events(
                cfg,
                rng,
                merchant=m,
                payment_id=self.payment_id,
                attempt_id=attempt_id,
                connector=connector,
                mca_id=mca_id,
                currency=self.currency,
                dispute_amount=self.amount,
                captured_at=captured_at,
                card=card,
            )
            self.plan.events.extend(d_events)
            if blk_sched is not None:
                self.plan.blocklist_schedules.append(blk_sched)

        if rng.random() < anomalies.double_charge_rate:
            self._emit_double_charge(captured_at, connector, mca_id, card)

    def _emit_double_charge(
        self, captured_at: datetime, connector: str, mca_id: str, card: Card
    ) -> None:
        cfg, rng, m = self.cfg, self.rng, self.merchant
        anomalies = cfg.anomalies
        dc_at = captured_at + timedelta(seconds=float(rng.uniform(*anomalies.double_charge_gap_s)))
        dc_pid = hyperswitch_id(rng, "pay")
        dc_aid = f"{dc_pid}_1"
        dc_txn = connector_transaction_id(rng, connector)
        self.plan.double_charge_payment_id = dc_pid
        self._note(dc_at, f"double charge anomaly: duplicate intent {dc_pid} on {connector}")

        intent_key = {"payment_id": dc_pid, "merchant_id": m.merchant_id}
        attempt_key = {"attempt_id": dc_aid, "merchant_id": m.merchant_id}
        self.plan.events.append(
            Event(
                at=dc_at,
                op="insert",
                table="payment_intent",
                key=intent_key,
                values={
                    "status": "requires_payment_method",
                    "amount": self.amount,
                    "currency": self.currency,
                    "created_at": dc_at,
                    "modified_at": dc_at,
                    "customer_id": self.customer_id,
                    "billing_address_id": self.billing_addr,
                    "shipping_address_id": self.shipping_addr,
                    "active_attempt_id": dc_aid,
                    "attempt_count": 1,
                    "profile_id": m.profile_id,
                    "fingerprint_id": card.fingerprint_id,
                    "session_expiry": dc_at + timedelta(minutes=SESSION_MINUTES),
                },
            )
        )
        self.plan.events.append(
            Event(
                at=dc_at,
                op="insert",
                table="payment_attempt",
                key=attempt_key,
                values={
                    "payment_id": dc_pid,
                    "status": "started",
                    "amount": self.amount,
                    "currency": self.currency,
                    "net_amount": self.amount,
                    "amount_capturable": 0,
                    "confirm": True,
                    "connector": connector,
                    "merchant_connector_id": mca_id,
                    "profile_id": m.profile_id,
                    "payment_method": "card",
                    "payment_method_type": card.card_type,
                    "card_network": NETWORK_LABELS[card.network],
                    "payment_method_data": card_payment_method_data(card),
                    "authentication_type": "no_three_ds",
                    "capture_method": "automatic",
                    "routing_approach": "rule_based_routing",
                    "retry_type": None,
                    "created_at": dc_at,
                    "modified_at": dc_at,
                },
            )
        )
        dc_auth_at = self._wait(dc_at, "to_authorizing")
        self.plan.events.append(
            Event(
                at=dc_auth_at,
                op="update",
                table="payment_attempt",
                key=attempt_key,
                values={"status": "authorizing", "modified_at": dc_auth_at},
            )
        )
        self.plan.events.append(
            Event(
                at=dc_auth_at,
                op="update",
                table="payment_intent",
                key=intent_key,
                values={"status": "processing", "modified_at": dc_auth_at},
            )
        )
        dc_cap_at = self._wait(dc_auth_at, "connector_response")
        self.plan.events.append(
            Event(
                at=dc_cap_at,
                op="update",
                table="payment_attempt",
                key=attempt_key,
                values={"status": "charged", "connector_transaction_id": dc_txn, "modified_at": dc_cap_at},
            )
        )
        self.plan.events.append(
            Event(
                at=dc_cap_at,
                op="update",
                table="payment_intent",
                key=intent_key,
                values={"status": "succeeded", "amount_captured": self.amount, "modified_at": dc_cap_at},
            )
        )

        outcome_u = float(rng.random())
        ref_share = cfg.refunds.double_charge_refund_share
        dsp_share = cfg.disputes.double_charge_dispute_share
        if outcome_u < ref_share:
            self.plan.events.extend(
                schedule_refund_events(
                    cfg,
                    rng,
                    merchant=m,
                    payment_id=dc_pid,
                    attempt_id=dc_aid,
                    connector=connector,
                    mca_id=mca_id,
                    txn_id=dc_txn,
                    currency=self.currency,
                    amount_captured=self.amount,
                    captured_at=dc_cap_at,
                    is_double_charge=True,
                )
            )
        elif outcome_u < ref_share + dsp_share:
            d_events, _ = schedule_dispute_events(
                cfg,
                rng,
                merchant=m,
                payment_id=dc_pid,
                attempt_id=dc_aid,
                connector=connector,
                mca_id=mca_id,
                currency=self.currency,
                dispute_amount=self.amount,
                captured_at=dc_cap_at,
                card=card,
                is_double_charge=True,
            )
            self.plan.events.extend(d_events)
