"""Assemble static world initialization events stamped at window_start - 1s."""
from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta

from tohaku_sim.clock import vn_datetime
from tohaku_sim.config import SimConfig
from tohaku_sim.ledger.events import Event
from tohaku_sim.world.blocklist import BlockedEntry, build_blocklist_init_events
from tohaku_sim.world.gsm import build_gsm_events
from tohaku_sim.world.merchants import Merchant, SandboxAccount


def init_timestamp(cfg: SimConfig) -> datetime:
    """Stamp static init 1s before window_start so resume_point() rounds cleanly back to window_start."""
    return vn_datetime(cfg.window_start, 0) - timedelta(seconds=1)


def build_init_events(
    cfg: SimConfig,
    merchants: Sequence[Merchant],
    test_merchants: Sequence[Merchant],
    sandbox_accounts: Sequence[SandboxAccount],
    initial_blocklist: Sequence[BlockedEntry],
) -> list[Event]:
    init_at = init_timestamp(cfg)
    events: list[Event] = []
    all_merchants = [*merchants, *test_merchants]

    for m in all_merchants:
        events.append(
            Event(
                at=init_at,
                op="insert",
                table="merchant_account",
                key={"merchant_id": m.merchant_id},
                values={
                    "merchant_name": b"synthetic_merchant_name",
                    "primary_business_details": [{"country": "VN", "business": m.industry}],
                    "created_at": init_at,
                    "modified_at": init_at,
                    "organization_id": "default_org",
                    "is_recon_enabled": True,
                    "default_profile": m.profile_id,
                    "recon_status": "active",
                    "version": "v1",
                    "is_platform_account": False,
                    "merchant_account_type": "standard",
                    "publishable_key": f"pk_snd_{m.merchant_id}",
                    "storage_scheme": "postgres_only",
                },
            )
        )
        events.append(
            Event(
                at=init_at,
                op="insert",
                table="business_profile",
                key={"profile_id": m.profile_id},
                values={
                    "merchant_id": m.merchant_id,
                    "profile_name": f"profile_{m.merchant_id}",
                    "created_at": init_at,
                    "modified_at": init_at,
                    "is_recon_enabled": True,
                    "version": "v1",
                    "is_network_tokenization_enabled": False,
                    "is_auto_retries_enabled": True,
                    "max_auto_retries_enabled": cfg.lifecycle.max_auto_retries,
                    "is_click_to_pay_enabled": False,
                    "is_clear_pan_retries_enabled": False,
                    "is_debit_routing_enabled": False,
                    "merchant_business_country": "VN",
                    "merchant_category_code": m.mcc,
                    "merchant_country_code": "VN",
                    "is_manual_retry_enabled": True,
                    "routing_algorithm": {"type": "volume_split", "splits": m.connectors},
                },
            )
        )
        for connector, mca_id in sorted(m.mca_ids.items()):
            events.append(
                Event(
                    at=init_at,
                    op="insert",
                    table="merchant_connector_account",
                    key={"merchant_connector_id": mca_id},
                    values={
                        "merchant_id": m.merchant_id,
                        "connector_name": connector,
                        "connector_account_details": b"synthetic_connector_secret",
                        "test_mode": False,
                        "disabled": False,
                        "connector_type": "payment_processor",
                        "business_country": "VN",
                        "business_label": "default",
                        "created_at": init_at,
                        "modified_at": init_at,
                        "profile_id": m.profile_id,
                        "status": "active",
                        "version": "v1",
                    },
                )
            )

    for s in sandbox_accounts:
        events.append(
            Event(
                at=init_at,
                op="insert",
                table="merchant_connector_account",
                key={"merchant_connector_id": s.merchant_connector_id},
                values={
                    "merchant_id": s.merchant.merchant_id,
                    "connector_name": s.connector,
                    "connector_account_details": b"synthetic_connector_secret",
                    "test_mode": True,
                    "disabled": False,
                    "connector_type": "payment_processor",
                    "business_country": "VN",
                    "business_label": "sandbox",
                    "created_at": init_at,
                    "modified_at": init_at,
                    "profile_id": s.merchant.profile_id,
                    "status": "active",
                    "version": "v1",
                },
            )
        )

    events.extend(build_gsm_events(init_at))
    events.extend(build_blocklist_init_events(initial_blocklist, init_at))
    return events
