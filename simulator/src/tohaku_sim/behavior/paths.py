"""Name the lifecycle path an order took (spec §6.4, docs/05 §4.6–§4.8).

The path is decided by the order's last attempt. It is generator-side metadata for demo
picks, trace and the summary; it is never written to the OLTP.
"""
from __future__ import annotations

from tohaku_sim.behavior.lifecycle import OrderPlan

PATHS = (
    "success_no_3ds",
    "success_3ds",
    "auto_retry_rescued",
    "manual_retry_rescued",
    "declined_gave_up",
    "three_ds_failed",
    "three_ds_abandoned",
    "manual_capture",
    "voided",
    "capture_failed",
    "zombie_auth",
    "hanging_resolved",
    "hanging_forever",
)

_BY_FINAL_STATUS = {
    "authentication_pending": "three_ds_abandoned",
    "authentication_failed": "three_ds_failed",
    "authorized": "zombie_auth",
    "voided": "voided",
    "capture_failed": "capture_failed",
}


def classify(plan: OrderPlan) -> str:
    attempts: dict[str, list] = {}
    for e in plan.events:
        if e.table == "payment_attempt":
            attempts.setdefault(e.key["attempt_id"], []).append(e)
    last = list(attempts.values())[-1]
    inserted = last[0].values
    statuses = [e.values["status"] for e in last]
    final = statuses[-1]
    if "pending" in statuses:
        return "hanging_forever" if final == "pending" else "hanging_resolved"
    if final in _BY_FINAL_STATUS:
        return _BY_FINAL_STATUS[final]
    if final == "charged":
        if len(attempts) > 1:
            return "auto_retry_rescued" if inserted["retry_type"] == "auto_retry" else "manual_retry_rescued"
        if inserted["capture_method"] == "manual":
            return "manual_capture"
        return "success_3ds" if inserted["authentication_type"] == "three_ds" else "success_no_3ds"
    return "declined_gave_up"
