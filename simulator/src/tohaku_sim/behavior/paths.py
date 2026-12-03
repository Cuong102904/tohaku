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
    "router_declined",
    "three_ds_failed",
    "three_ds_abandoned",
    "manual_capture",
    "voided",
    "capture_failed",
    "zombie_auth",
    "hanging_resolved",
    "hanging_forever",
    "integrity_failure",
    "status_rollback",
)

_BY_FINAL_STATUS = {
    "authentication_pending": "three_ds_abandoned",
    "authentication_failed": "three_ds_failed",
    "router_declined": "router_declined",
    "integrity_failure": "integrity_failure",
    "authorized": "zombie_auth",
    "voided": "voided",
    "capture_failed": "capture_failed",
}


def classify(plan: OrderPlan) -> str:
    prefix = f"{plan.payment_id}_"
    attempts: dict[str, list] = {}
    for e in plan.events:
        if e.table == "payment_attempt" and e.key["attempt_id"].startswith(prefix):
            attempts.setdefault(e.key["attempt_id"], []).append(e)
    last = list(attempts.values())[-1]
    inserted = last[0].values
    statuses = [e.values["status"] for e in last]
    final = statuses[-1]
    if "pending" in statuses:
        return "hanging_forever" if final == "pending" else "hanging_resolved"
    if "charged" in statuses and final == "authorized":
        return "status_rollback"
    if final in _BY_FINAL_STATUS:
        return _BY_FINAL_STATUS[final]
    if final == "charged":
        if len(attempts) > 1:
            return "auto_retry_rescued" if inserted["retry_type"] == "auto_retry" else "manual_retry_rescued"
        if inserted["capture_method"] in ("manual", "manual_multiple"):
            return "manual_capture"
        return "success_3ds" if inserted["authentication_type"] == "three_ds" else "success_no_3ds"
    return "declined_gave_up"
