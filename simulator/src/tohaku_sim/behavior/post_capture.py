"""Post-capture money lifecycles: manual_multiple captures, refunds, disputes & double charges."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

import numpy as np

from tohaku_sim.config import SimConfig
from tohaku_sim.ledger.events import Event
from tohaku_sim.rng import hyperswitch_id
from tohaku_sim.world.cards import Card
from tohaku_sim.world.dispute_reasons import sample_dispute_reason
from tohaku_sim.world.merchants import Merchant

_REFUND_REASONS = ("requested_by_customer", "duplicate", "fraudulent", "order_cancelled")
_REFUND_ERROR_CODES = ("REFUND_DECLINED", "ISSUER_REJECTED", "GATEWAY_TIMEOUT")


@dataclass(frozen=True)
class BlocklistSchedule:
    at: datetime
    merchant_id: str
    fingerprint_id: str
    profile_id: str | None


def split_capture_amounts(total: int, k: int, rng: np.random.Generator) -> list[int]:
    """Split `total` into `k` positive minor-unit parts summing to exact `total`."""
    if total <= 1 or k <= 1:
        return [total]
    parts = min(k, total)
    raw = rng.uniform(0.2, 1.0, size=parts)
    ints = [max(1, int(total * (w / raw.sum()))) for w in raw[:-1]]
    remainder = total - sum(ints)
    if remainder < 1:
        # Fallback: even split with remainder on last part.
        base = total // parts
        ints = [base] * (parts - 1)
        remainder = total - sum(ints)
    ints.append(remainder)
    return ints


def schedule_refund_events(
    cfg: SimConfig,
    rng: np.random.Generator,
    *,
    merchant: Merchant,
    payment_id: str,
    attempt_id: str,
    connector: str,
    mca_id: str,
    txn_id: str,
    currency: str,
    amount_captured: int,
    captured_at: datetime,
    is_double_charge: bool = False,
) -> list[Event]:
    """Emit 1 (and optionally 2nd partial) refund lifecycles capped at amount_captured."""
    rc = cfg.refunds
    if is_double_charge:
        days_delay = float(rng.uniform(1.0, 5.0))
        refund1_amt = amount_captured
    else:
        lo_hi = rc.early_delay_days if rng.random() < rc.early_delay_share else rc.late_delay_days
        days_delay = float(rng.uniform(*lo_hi))
        if rng.random() < rc.full_refund_share or amount_captured < 2:
            refund1_amt = amount_captured
        else:
            frac = float(rng.uniform(*rc.partial_amount_share))
            refund1_amt = max(1, min(amount_captured - 1, int(round(amount_captured * frac))))

    events: list[Event] = []
    reason = _REFUND_REASONS[int(rng.integers(0, len(_REFUND_REASONS)))]

    def _emit_one(open_at: datetime, amt: int) -> None:
        refund_id = hyperswitch_id(rng, "ref")
        internal_ref = f"iref_{refund_id}"
        key = {"merchant_id": merchant.merchant_id, "refund_id": refund_id}
        events.append(
            Event(
                at=open_at,
                op="insert",
                table="refund",
                key=key,
                values={
                    "internal_reference_id": internal_ref,
                    "payment_id": payment_id,
                    "connector_transaction_id": txn_id,
                    "connector": connector,
                    "refund_type": "regular_refund",
                    "total_amount": amount_captured,
                    "currency": currency,
                    "refund_amount": amt,
                    "refund_status": "pending",
                    "sent_to_gateway": True,
                    "created_at": open_at,
                    "modified_at": open_at,
                    "attempt_id": attempt_id,
                    "refund_reason": reason,
                    "profile_id": merchant.profile_id,
                    "updated_by": "tohaku_sim",
                    "merchant_connector_id": mca_id,
                    "organization_id": "default_org",
                    "processor_merchant_id": merchant.merchant_id,
                },
            )
        )
        settle_at = open_at + timedelta(days=float(rng.uniform(*rc.settle_delay_days)))
        if rng.random() < rc.failure_rate:
            err_code = _REFUND_ERROR_CODES[int(rng.integers(0, len(_REFUND_ERROR_CODES)))]
            events.append(
                Event(
                    at=settle_at,
                    op="update",
                    table="refund",
                    key=key,
                    values={
                        "refund_status": "failure",
                        "refund_error_code": err_code,
                        "refund_error_message": f"Refund failed: {err_code}",
                        "modified_at": settle_at,
                    },
                )
            )
        else:
            events.append(
                Event(
                    at=settle_at,
                    op="update",
                    table="refund",
                    key=key,
                    values={
                        "refund_status": "success",
                        "connector_refund_id": f"{txn_id}_r{refund_id[-6:]}",
                        "refund_arn": f"arn_{refund_id[-10:]}",
                        "modified_at": settle_at,
                    },
                )
            )

    t1 = captured_at + timedelta(days=days_delay)
    _emit_one(t1, refund1_amt)

    remaining = amount_captured - refund1_amt
    if not is_double_charge and remaining >= 1 and rng.random() < rc.second_refund_share:
        amt2 = max(1, min(remaining, int(round(remaining * float(rng.uniform(0.3, 1.0))))))
        t2 = t1 + timedelta(days=float(rng.uniform(1.0, 5.0)))
        _emit_one(t2, amt2)

    return events


def schedule_dispute_events(
    cfg: SimConfig,
    rng: np.random.Generator,
    *,
    merchant: Merchant,
    payment_id: str,
    attempt_id: str,
    connector: str,
    mca_id: str,
    currency: str,
    dispute_amount: int,
    captured_at: datetime,
    card: Card,
    is_double_charge: bool = False,
) -> tuple[list[Event], BlocklistSchedule | None]:
    """Emit dispute lifecycle UPDATEs on a single dispute_id, plus optional fraud blocklist feedback."""
    dc = cfg.disputes
    delay_range = dc.double_charge_open_delay_days if is_double_charge else dc.open_delay_days
    open_at = captured_at + timedelta(days=float(rng.uniform(*delay_range)))
    reason = sample_dispute_reason(connector, rng, duplicate_only=is_double_charge)
    dispute_id = hyperswitch_id(rng, "dsp")
    key = {"dispute_id": dispute_id}
    events: list[Event] = []
    block_sched: BlocklistSchedule | None = None

    is_pre = rng.random() < dc.pre_dispute_share
    start_stage = "pre_dispute" if is_pre else "dispute"
    challenge_by = (
        None
        if is_pre
        else open_at + timedelta(days=float(rng.uniform(*dc.challenge_window_days)))
    )

    events.append(
        Event(
            at=open_at,
            op="insert",
            table="dispute",
            key=key,
            values={
                "amount": str(dispute_amount),
                "currency": currency,
                "dispute_stage": start_stage,
                "dispute_status": "dispute_opened",
                "payment_id": payment_id,
                "attempt_id": attempt_id,
                "merchant_id": merchant.merchant_id,
                "connector_status": "opened",
                "connector_dispute_id": f"cdsp_{dispute_id}",
                "connector_reason_code": reason.code,
                "challenge_required_by": challenge_by,
                "connector_created_at": open_at,
                "connector_updated_at": open_at,
                "created_at": open_at,
                "modified_at": open_at,
                "connector": connector,
                "evidence": {},
                "profile_id": merchant.profile_id,
                "merchant_connector_id": mca_id,
                "dispute_amount": dispute_amount,
                "organization_id": "default_org",
                "dispute_currency": currency,
                "processor_merchant_id": merchant.merchant_id,
            },
        )
    )

    dispute_stage_at = open_at
    if is_pre:
        t_step = open_at + timedelta(days=float(rng.uniform(*dc.pre_dispute_delay_days)))
        if rng.random() >= dc.pre_dispute_escalate_share:
            events.append(
                Event(
                    at=t_step,
                    op="update",
                    table="dispute",
                    key=key,
                    values={
                        "dispute_status": "dispute_cancelled",
                        "connector_status": "cancelled",
                        "connector_updated_at": t_step,
                        "modified_at": t_step,
                    },
                )
            )
            return events, None
        dispute_stage_at = t_step
        challenge_by = dispute_stage_at + timedelta(
            days=float(rng.uniform(*dc.challenge_window_days))
        )
        events.append(
            Event(
                at=dispute_stage_at,
                op="update",
                table="dispute",
                key=key,
                values={
                    "dispute_stage": "dispute",
                    "challenge_required_by": challenge_by,
                    "connector_updated_at": dispute_stage_at,
                    "modified_at": dispute_stage_at,
                },
            )
        )

    # Fraud feedback activates 1-3 days after the dispute enters stage='dispute'.
    if reason.is_fraud:
        blk_at = dispute_stage_at + timedelta(
            days=float(rng.uniform(*dc.blocklist_feedback_delay_days))
        )
        block_sched = BlocklistSchedule(
            at=blk_at,
            merchant_id=merchant.merchant_id,
            fingerprint_id=card.fingerprint_id,
            profile_id=merchant.profile_id,
        )

    assert challenge_by is not None
    outcome_u = float(rng.random())
    accepted_p = dc.outcome_shares["accepted"]
    challenged_p = dc.outcome_shares["challenged"]
    total_win_s = max(120.0, (challenge_by - dispute_stage_at).total_seconds())
    window_s = total_win_s * 0.85
    low_s = min(3600.0, window_s * 0.5)

    if outcome_u < accepted_p:
        t_acc = dispute_stage_at + timedelta(seconds=float(rng.uniform(low_s, window_s)))
        events.append(
            Event(
                at=t_acc,
                op="update",
                table="dispute",
                key=key,
                values={
                    "dispute_status": "dispute_accepted",
                    "connector_status": "accepted",
                    "connector_updated_at": t_acc,
                    "modified_at": t_acc,
                },
            )
        )
    elif outcome_u < accepted_p + challenged_p:
        t_ch = dispute_stage_at + timedelta(seconds=float(rng.uniform(low_s, window_s)))
        events.append(
            Event(
                at=t_ch,
                op="update",
                table="dispute",
                key=key,
                values={
                    "dispute_status": "dispute_challenged",
                    "connector_status": "under_review",
                    "connector_updated_at": t_ch,
                    "modified_at": t_ch,
                },
            )
        )
        t_res = t_ch + timedelta(days=float(rng.uniform(*dc.challenged_resolve_days)))
        final_status = "dispute_won" if rng.random() < dc.challenged_win_share else "dispute_lost"
        events.append(
            Event(
                at=t_res,
                op="update",
                table="dispute",
                key=key,
                values={
                    "dispute_status": final_status,
                    "connector_status": final_status.removeprefix("dispute_"),
                    "connector_updated_at": t_res,
                    "modified_at": t_res,
                },
            )
        )
    else:
        t_exp = challenge_by + timedelta(seconds=float(rng.uniform(60.0, 3600.0)))
        events.append(
            Event(
                at=t_exp,
                op="update",
                table="dispute",
                key=key,
                values={
                    "dispute_status": "dispute_expired",
                    "connector_status": "expired",
                    "connector_updated_at": t_exp,
                    "modified_at": t_exp,
                },
            )
        )

    return events, block_sched
