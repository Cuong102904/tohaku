"""Static gateway_status_map initialization events from world/decline_codes.py."""
from __future__ import annotations

from datetime import datetime

from tohaku_sim.ledger.events import Event
from tohaku_sim.world.decline_codes import CATALOG, UNIFIED


def build_gsm_events(init_at: datetime) -> list[Event]:
    """Emit INSERT events for all mapped connector decline codes (excluding group='unmapped')."""
    events: list[Event] = []
    for code in CATALOG:
        if code.group == "unmapped":
            continue
        unified = UNIFIED[code.reason]
        events.append(
            Event(
                at=init_at,
                op="insert",
                table="gateway_status_map",
                key={
                    "connector": code.connector,
                    "flow": "Authorize",
                    "sub_flow": "Default",
                    "code": code.code,
                    "message": code.message,
                },
                values={
                    "status": "failure",
                    "router_error": code.group,
                    "decision": "retry" if code.retryable else "do_default",
                    "created_at": init_at,
                    "last_modified": init_at,
                    "step_up_possible": False,
                    "unified_code": unified.unified_code,
                    "unified_message": unified.unified_message,
                    "error_category": unified.category,
                    "clear_pan_possible": False,
                    "standardised_code": unified.standardised_code,
                    "description": unified.description,
                    "user_guidance_message": unified.user_guidance_message,
                },
            )
        )
    return events
