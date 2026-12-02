"""Write ledger events into the Hyperswitch OLTP schema: one SQL statement per event.

Each update stays a separate statement so CDC sees every state change (docs/05 §13.1).
Statements are committed only when the engine flushes, at the end of each simulated hour,
so the database always holds whole hours and a resume can find where to continue.
"""
from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from functools import cache

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from tohaku_sim.clock import to_db_timestamp
from tohaku_sim.ledger.events import Event

TABLES = (
    "payment_intent",
    "payment_attempt",
    "merchant_account",
    "business_profile",
    "merchant_connector_account",
    "gateway_status_map",
    "captures",
    "refund",
    "dispute",
    "customers",
    "address",
    "blocklist",
    "fraud_check",
)

ENUM_CASTS: dict[tuple[str, str], str] = {
    ("address", "country"): "CountryAlpha2",
    ("blocklist", "data_kind"): "BlocklistDataKind",
    ("business_profile", "version"): "ApiVersion",
    ("business_profile", "merchant_business_country"): "CountryAlpha2",
    ("captures", "status"): "CaptureStatus",
    ("captures", "currency"): "Currency",
    ("customers", "version"): "ApiVersion",
    ("dispute", "dispute_stage"): "DisputeStage",
    ("dispute", "dispute_status"): "DisputeStatus",
    ("dispute", "dispute_currency"): "Currency",
    ("fraud_check", "frm_transaction_type"): "FraudCheckType",
    ("fraud_check", "frm_status"): "FraudCheckStatus",
    ("fraud_check", "payment_capture_method"): "CaptureMethod",
    ("merchant_account", "storage_scheme"): "MerchantStorageScheme",
    ("merchant_account", "recon_status"): "ReconStatus",
    ("merchant_account", "version"): "ApiVersion",
    ("merchant_connector_account", "connector_type"): "ConnectorType",
    ("merchant_connector_account", "business_country"): "CountryAlpha2",
    ("merchant_connector_account", "status"): "ConnectorStatus",
    ("merchant_connector_account", "version"): "ApiVersion",
    ("payment_attempt", "status"): "AttemptStatus",
    ("payment_attempt", "currency"): "Currency",
    ("payment_attempt", "authentication_type"): "AuthenticationType",
    ("payment_attempt", "capture_method"): "CaptureMethod",
    ("payment_attempt", "card_discovery"): "CardDiscovery",
    ("payment_attempt", "setup_future_usage_applied"): "FutureUsage",
    ("payment_attempt", "routing_approach"): "RoutingApproach",
    ("payment_intent", "status"): "IntentStatus",
    ("payment_intent", "currency"): "Currency",
    ("payment_intent", "setup_future_usage"): "FutureUsage",
    ("payment_intent", "business_country"): "CountryAlpha2",
    ("payment_intent", "payment_confirm_source"): "PaymentSource",
    ("payment_intent", "request_incremental_authorization"): "RequestIncrementalAuthorization",
    ("payment_intent", "psd2_sca_exemption_type"): "ScaExemptionType",
    ("refund", "refund_type"): "RefundType",
    ("refund", "currency"): "Currency",
    ("refund", "refund_status"): "RefundStatus",
}

JSON_COLUMNS: frozenset[tuple[str, str]] = frozenset(
    {
        ("blocklist", "metadata"),
        ("business_profile", "webhook_details"),
        ("business_profile", "metadata"),
        ("business_profile", "routing_algorithm"),
        ("business_profile", "frm_routing_algorithm"),
        ("business_profile", "payout_routing_algorithm"),
        ("business_profile", "payment_link_config"),
        ("business_profile", "authentication_connector_details"),
        ("business_profile", "payout_link_config"),
        ("business_profile", "extended_card_info_config"),
        ("business_profile", "dynamic_routing_algorithm"),
        ("business_profile", "authentication_product_ids"),
        ("business_profile", "card_testing_guard_config"),
        ("business_profile", "three_ds_decision_rule_algorithm"),
        ("business_profile", "acquirer_config_map"),
        ("business_profile", "external_vault_connector_details"),
        ("business_profile", "payment_method_blocking"),
        ("business_profile", "default_fallback_routing"),
        ("business_profile", "surcharge_connector_details"),
        ("business_profile", "apple_pay_certificates"),
        ("customers", "metadata"),
        ("customers", "connector_customer"),
        ("customers", "preferred_connectors"),
        ("dispute", "evidence"),
        ("dispute", "additional_details"),
        ("fraud_check", "frm_reason"),
        ("fraud_check", "payment_details"),
        ("fraud_check", "metadata"),
        ("gateway_status_map", "feature_data"),
        ("merchant_account", "webhook_details"),
        ("merchant_account", "metadata"),
        ("merchant_account", "routing_algorithm"),
        ("merchant_account", "primary_business_details"),
        ("merchant_account", "frm_routing_algorithm"),
        ("merchant_account", "payout_routing_algorithm"),
        ("merchant_account", "payment_link_config"),
        ("merchant_account", "pm_collect_link_config"),
        ("merchant_account", "apple_pay_certificates"),
        ("merchant_connector_account", "metadata"),
        ("merchant_connector_account", "frm_configs"),
        ("merchant_connector_account", "connector_webhook_details"),
        ("merchant_connector_account", "pm_auth_config"),
        ("merchant_connector_account", "connector_webhook_registration_details"),
        ("merchant_connector_account", "apple_pay_certificates"),
        ("payment_attempt", "browser_info"),
        ("payment_attempt", "connector_metadata"),
        ("payment_attempt", "payment_method_data"),
        ("payment_attempt", "straight_through_algorithm"),
        ("payment_attempt", "mandate_details"),
        ("payment_attempt", "authentication_data"),
        ("payment_attempt", "mandate_data"),
        ("payment_attempt", "customer_acceptance"),
        ("payment_attempt", "connector_mandate_detail"),
        ("payment_attempt", "charges"),
        ("payment_attempt", "network_details"),
        ("payment_attempt", "error_details"),
        ("payment_attempt", "installment_data"),
        ("payment_attempt", "external_surcharge_details"),
        ("payment_attempt", "applied_offer_details"),
        ("payment_attempt", "applied_overrides"),
        ("payment_intent", "metadata"),
        ("payment_intent", "allowed_payment_method_types"),
        ("payment_intent", "connector_metadata"),
        ("payment_intent", "feature_metadata"),
        ("payment_intent", "charges"),
        ("payment_intent", "frm_metadata"),
        ("payment_intent", "tax_details"),
        ("payment_intent", "split_payments"),
        ("payment_intent", "billing_descriptor"),
        ("payment_intent", "partner_merchant_identifier_details"),
        ("payment_intent", "state_metadata"),
        ("payment_intent", "installment_options"),
        ("refund", "metadata"),
        ("refund", "charges"),
        ("refund", "split_refunds"),
    }
)


def _adapt(table: str, column: str, value: object) -> object:
    if isinstance(value, datetime):
        return to_db_timestamp(value)
    # Only wrap explicit JSON/JSONB columns; keep Python lists intact for Postgres ARRAY columns.
    if (table, column) in JSON_COLUMNS and value is not None and not isinstance(value, Jsonb):
        return Jsonb(value)
    return value


def _placeholder(table: str, column: str) -> sql.Composable:
    enum = ENUM_CASTS.get((table, column))
    return sql.SQL("%s") if enum is None else sql.SQL("%s::") + sql.Identifier(enum)


@cache
def _insert_sql(table: str, columns: tuple[str, ...]) -> sql.Composed:
    return sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        sql.Identifier(table),
        sql.SQL(", ").join(map(sql.Identifier, columns)),
        sql.SQL(", ").join(_placeholder(table, c) for c in columns),
    )


@cache
def _insert_ignore_sql(table: str, columns: tuple[str, ...]) -> sql.Composed:
    return _insert_sql(table, columns) + sql.SQL(" ON CONFLICT DO NOTHING")


@cache
def _update_sql(table: str, columns: tuple[str, ...], keys: tuple[str, ...]) -> sql.Composed:
    return sql.SQL("UPDATE {} SET {} WHERE {}").format(
        sql.Identifier(table),
        sql.SQL(", ").join(
            sql.SQL("{} = ").format(sql.Identifier(c)) + _placeholder(table, c) for c in columns
        ),
        sql.SQL(" AND ").join(sql.SQL("{} = %s").format(sql.Identifier(k)) for k in keys),
    )


def build_statement(event: Event, *, on_conflict_ignore: bool = False) -> tuple[sql.Composed, list]:
    if event.op == "insert":
        row = {**event.key, **event.values}
        columns = tuple(row)
        builder = _insert_ignore_sql if on_conflict_ignore else _insert_sql
        return builder(event.table, columns), [_adapt(event.table, c, row[c]) for c in columns]
    columns, keys = tuple(event.values), tuple(event.key)
    params = [_adapt(event.table, c, event.values[c]) for c in columns] + [
        event.key[k] for k in keys
    ]
    return _update_sql(event.table, columns, keys), params


class PostgresSink:
    def __init__(self, conn: psycopg.Connection) -> None:
        self._conn = conn
        self._pending: dict[str, int] = {}
        self.statements: dict[str, int] = {}   # committed, keyed public.<table>.<op>

    def write(self, event: Event) -> None:
        statement, params = build_statement(event)
        self._conn.execute(statement, params)
        key = f"public.{event.table}.{event.op}"
        self._pending[key] = self._pending.get(key, 0) + 1

    def flush(self) -> None:
        self._conn.commit()
        for key, n in self._pending.items():
            self.statements[key] = self.statements.get(key, 0) + n
        self._pending = {}


def world_initialized(conn: psycopg.Connection) -> bool:
    """True when static world entities exist (independent of initial_blocklist_count)."""
    return bool(conn.execute("SELECT EXISTS (SELECT 1 FROM merchant_account)").fetchone()[0])


def write_world_init(conn: psycopg.Connection, events: Sequence[Event]) -> None:
    """Persist all static world entities in a single atomic transaction."""
    try:
        for event in events:
            statement, params = build_statement(event, on_conflict_ignore=True)
            conn.execute(statement, params)
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def resume_point(conn: psycopg.Connection) -> datetime | None:
    """Start of the hour after the last written event; None for an empty database.

    All events belonging to hour H commit together once at the end of H, so every table written
    by simulation time shares a clean hour boundary.
    """
    last = conn.execute(
        "SELECT greatest("
        "(SELECT max(modified_at) FROM payment_intent),"
        " (SELECT max(modified_at) FROM payment_attempt),"
        " (SELECT max(modified_at) FROM captures),"
        " (SELECT max(modified_at) FROM refund),"
        " (SELECT max(modified_at) FROM dispute),"
        " (SELECT max(modified_at) FROM customers),"
        " (SELECT max(modified_at) FROM address),"
        " (SELECT max(created_at) FROM blocklist)"
        ")"
    ).fetchone()[0]
    if last is None:
        return None
    hour = last.replace(minute=0, second=0, microsecond=0, tzinfo=timezone.utc)
    return hour + timedelta(hours=1)


def count_rows(conn: psycopg.Connection) -> dict[str, int]:
    return {
        t: conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(t))).fetchone()[0]
        for t in TABLES
    }


def truncate(conn: psycopg.Connection) -> None:
    conn.execute(sql.SQL("TRUNCATE {}").format(sql.SQL(", ").join(map(sql.Identifier, TABLES))))
    conn.commit()
