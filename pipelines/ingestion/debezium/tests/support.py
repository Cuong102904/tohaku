"""Fixtures may mutate only a verified source and rows owned by this run."""

import json
import re
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from tohaku_cdc.events import collect_events
from tohaku_cdc.policy import load_policy
from tohaku_cdc.settings import CdcError, assert_test_target

_FIXTURE_TS = datetime(2026, 10, 20, 0, 0, 0, 123456)
_FIXTURE_TS_UPDATED = datetime(2026, 10, 20, 0, 1, 0, 123456)
_ARRAY_CASTS = {
    "JSON[]": "json[]",
    "JSONB[]": "jsonb[]",
    "TEXT[]": "text[]",
}


def validate_handoff(settings, path):
    try:
        data = json.loads(Path(path).read_text())
        expected = (settings.source_host, settings.source_port, settings.source_database)
        if (data["host"], data["port"], data["database"]) != expected or not str(
            data["system_identifier"]
        ).isdigit():
            raise ValueError()
        return data
    except (OSError, TypeError, ValueError, KeyError):
        raise CdcError("DEPENDENCY", "BLOCKED: missing or mismatched source handoff") from None


class TestContext:
    __test__ = False

    def __init__(self, settings, run_id):
        self.settings, self.run_id = settings, run_id
        self.db = self.api = self.consumer = self.decoder = None
        self.owned = set()
        self.owned_rows: list[tuple[str, dict[str, object]]] = []
        self.events = []
        self.verified = False
        self.started = False
        self._policy = load_policy(Path(__file__).parents[1] / "connectors/column-policy.yaml")

    def assert_safe(self):
        if not re.fullmatch(r"[a-z0-9_]{1,24}", self.run_id):
            raise CdcError("OWNERSHIP", "Invalid test run ID")
        assert_test_target(self.settings, self.run_id)

    def verify_source(self, handoff):
        self.assert_safe()
        row = self.db.execute(
            "SELECT system_identifier::text AS id FROM pg_control_system()"
        ).fetchone()
        if row["id"] != str(handoff["system_identifier"]):
            raise CdcError("OWNERSHIP", "Source instance does not match handoff")
        self.verified = True

    def _writable(self):
        self.assert_safe()
        if not self.verified:
            raise CdcError("OWNERSHIP", "Source handoff has not been verified")

    def insert_pair(self, payment_id, merchant_id):
        self._writable()
        if not all(
            re.fullmatch(re.escape(self.run_id) + r"_[a-z0-9_]{1,39}", key)
            for key in (payment_id, merchant_id)
        ):
            raise CdcError("OWNERSHIP", "Fixture keys must belong to this run")
        attempt_id = payment_id
        params = dict(
            payment_id=payment_id,
            attempt_id=attempt_id,
            merchant_id=merchant_id,
            profile_id=self.run_id,
            organization_id=self.run_id,
        )
        statements = (Path(__file__).parent / "fixtures/payments.sql").read_text().split(";")
        with self.db.transaction():
            for statement in statements:
                if statement.strip():
                    self.db.execute(statement, params)
        self.owned.add((payment_id, merchant_id))
        return attempt_id

    def update_attempt(self, attempt_id, merchant_id, **values):
        self._writable()
        if (attempt_id, merchant_id) not in self.owned or not values:
            raise CdcError("OWNERSHIP", "Attempt is not owned by this fixture")
        from tohaku_cdc.policy import load_policy

        policy = load_policy(Path(__file__).parents[1] / "connectors/column-policy.yaml")
        allowed = {c.name for c in policy.tables["public.payment_attempt"]} - {
            "attempt_id",
            "payment_id",
            "merchant_id",
        }
        if not values.keys() <= allowed:
            raise CdcError("CONFIG", "Invalid fixture update columns")
        query = sql.SQL(
            "UPDATE public.payment_attempt SET {} WHERE attempt_id=%s AND merchant_id=%s"
        ).format(sql.SQL(",").join(sql.SQL("{}=%s").format(sql.Identifier(k)) for k in values))
        self.db.execute(query, (*values.values(), attempt_id, merchant_id))

    def delete_pair(self, payment_id, merchant_id):
        self._writable()
        if (payment_id, merchant_id) not in self.owned:
            raise CdcError("OWNERSHIP", "Payment is not owned by this fixture")
        with self.db.transaction():
            self.db.execute(
                "DELETE FROM public.payment_attempt WHERE attempt_id=%s AND merchant_id=%s",
                (payment_id, merchant_id),
            )
            self.db.execute(
                "DELETE FROM public.payment_intent WHERE payment_id=%s AND merchant_id=%s",
                (payment_id, merchant_id),
            )

    def events_until(self, predicate, timeout_s=120):
        try:
            pending = collect_events(
                self.consumer, lambda batch: predicate(self.events + batch), timeout_s, self.decoder
            )
        except CdcError as error:
            if error.code != "TIMEOUT":
                raise
            keys = sorted(self.owned)[:5]
            raise CdcError(
                "TIMEOUT", error.public_message + f"; synthetic fixture keys={keys}"
            ) from None
        self.events.extend(pending)
        return self.events

    def drain(self, done, timeout_s):
        """Consume until done(events) or timeout, keeping every event that arrived."""
        deadline = time.monotonic() + timeout_s
        while not done(self.events) and time.monotonic() < deadline:
            try:
                self.events_until(
                    lambda events: len(events) > len(self.events),
                    min(5, deadline - time.monotonic()),
                )
            except CdcError as error:
                if error.code != "TIMEOUT":
                    raise
        return done(self.events)

    def _placeholder(self, pg_type: str) -> sql.Composable:
        if pg_type.startswith('"'):
            return sql.SQL("%s::{}").format(sql.SQL(pg_type))
        if pg_type.upper() in _ARRAY_CASTS:
            return sql.SQL("%s::{}").format(sql.SQL(_ARRAY_CASTS[pg_type.upper()]))
        return sql.SQL("%s")

    def _adapt_param(self, pg_type: str, value: object) -> object:
        upper = pg_type.upper()
        if upper in {"JSON", "JSONB"} and value is not None and not isinstance(value, Jsonb):
            return Jsonb(value)
        if upper in {"JSON[]", "JSONB[]"} and isinstance(value, list):
            return [json.dumps(v) if not isinstance(v, str) else v for v in value]
        return value

    def _row_key(self, table: str, values: dict[str, object]) -> dict[str, object]:
        from tohaku_cdc.policy import effective_keys

        key_cols = effective_keys(self._policy, table)
        return {k: values[k] for k in key_cols}

    def insert_row(self, table: str, values: dict[str, object]) -> dict[str, object]:
        self._writable()
        types = {c.name: c.pg_type for c in self._policy.tables[table]}
        if not values or not values.keys() <= types.keys():
            raise CdcError("CONFIG", f"Invalid fixture insert columns for {table}")
        key = self._row_key(table, values)
        if not any(isinstance(v, str) and self.run_id in v for v in key.values()):
            raise CdcError("OWNERSHIP", "Fixture keys must belong to this run")
        schema, rel = table.split(".")
        cols = list(values.keys())
        params = [self._adapt_param(types[c], values[c]) for c in cols]
        query = sql.SQL("INSERT INTO {}.{} ({}) VALUES ({})").format(
            sql.Identifier(schema),
            sql.Identifier(rel),
            sql.SQL(", ").join(sql.Identifier(c) for c in cols),
            sql.SQL(", ").join(self._placeholder(types[c]) for c in cols),
        )
        self.db.execute(query, params)
        self.owned_rows.append((table, key))
        return key

    def update_row(self, table: str, key: dict[str, object], **values: object) -> None:
        self._writable()
        if (table, key) not in self.owned_rows or not values:
            raise CdcError("OWNERSHIP", f"Row is not owned by this fixture: {table}")
        types = {c.name: c.pg_type for c in self._policy.tables[table]}
        if not values.keys() <= types.keys():
            raise CdcError("CONFIG", f"Invalid fixture update columns for {table}")
        schema, rel = table.split(".")
        cols = list(values.keys())
        key_cols = list(key.keys())
        set_clause = sql.SQL(", ").join(
            sql.SQL("{} = {}").format(sql.Identifier(c), self._placeholder(types[c])) for c in cols
        )
        where_clause = sql.SQL(" AND ").join(
            sql.SQL("{} IS NOT DISTINCT FROM {}").format(
                sql.Identifier(k), self._placeholder(types[k])
            )
            for k in key_cols
        )
        params = [self._adapt_param(types[c], values[c]) for c in cols] + [
            self._adapt_param(types[k], key[k]) for k in key_cols
        ]
        query = sql.SQL("UPDATE {}.{} SET {} WHERE {}").format(
            sql.Identifier(schema), sql.Identifier(rel), set_clause, where_clause
        )
        self.db.execute(query, params)

    def delete_row(self, table: str, key: dict[str, object]) -> None:
        self._writable()
        if (table, key) not in self.owned_rows:
            raise CdcError("OWNERSHIP", f"Row is not owned by this fixture: {table}")
        types = {c.name: c.pg_type for c in self._policy.tables[table]}
        schema, rel = table.split(".")
        key_cols = list(key.keys())
        where_clause = sql.SQL(" AND ").join(
            sql.SQL("{} IS NOT DISTINCT FROM {}").format(
                sql.Identifier(k), self._placeholder(types[k])
            )
            for k in key_cols
        )
        params = [self._adapt_param(types[k], key[k]) for k in key_cols]
        query = sql.SQL("DELETE FROM {}.{} WHERE {}").format(
            sql.Identifier(schema), sql.Identifier(rel), where_clause
        )
        self.db.execute(query, params)
        self.owned_rows = [item for item in self.owned_rows if item != (table, key)]

    def base_row(self, table: str, suffix: str = "0") -> dict[str, object]:
        rid = f"{self.run_id}_{suffix}"
        rows = {
            "public.payment_intent": {
                "payment_id": rid,
                "merchant_id": rid,
                "status": "requires_payment_method",
                "amount": 9007199254740993,
                "created_at": _FIXTURE_TS,
                "modified_at": _FIXTURE_TS,
                "profile_id": rid,
                "organization_id": rid,
                "updated_by": "cdc_test",
                "active_attempt_id": rid,
                "attempt_count": 1,
            },
            "public.payment_attempt": {
                "attempt_id": rid,
                "payment_id": rid,
                "merchant_id": rid,
                "status": "started",
                "amount": 9007199254740993,
                "confirm": False,
                "created_at": _FIXTURE_TS,
                "modified_at": _FIXTURE_TS,
                "profile_id": rid,
                "organization_id": rid,
                "amount_capturable": 9007199254740993,
                "updated_by": "cdc_test",
            },
            "public.merchant_account": {
                "merchant_id": rid,
                "primary_business_details": [{"country": "VN", "business": "retail"}],
                "created_at": _FIXTURE_TS,
                "modified_at": _FIXTURE_TS,
                "organization_id": rid,
                "publishable_key": f"pk_{rid}",
            },
            "public.business_profile": {
                "profile_id": rid,
                "merchant_id": rid,
                "profile_name": f"profile_{rid}",
                "created_at": _FIXTURE_TS,
                "modified_at": _FIXTURE_TS,
            },
            "public.merchant_connector_account": {
                "merchant_id": rid,
                "connector_name": "kestrel",
                "connector_account_details": b"synthetic_secret",
                "merchant_connector_id": rid,
                "created_at": _FIXTURE_TS,
                "modified_at": _FIXTURE_TS,
                "profile_id": rid,
            },
            "public.gateway_status_map": {
                "connector": "kestrel",
                "flow": "Authorize",
                "sub_flow": "Default",
                "code": f"code_{rid}",
                "message": f"msg_{rid}",
                "status": "failure",
                "decision": "do_default",
                "created_at": _FIXTURE_TS,
                "last_modified": _FIXTURE_TS,
                "step_up_possible": False,
                "clear_pan_possible": False,
            },
            "public.captures": {
                "capture_id": rid,
                "payment_id": rid,
                "merchant_id": rid,
                "status": "started",
                "amount": 1000,
                "connector": "kestrel",
                "created_at": _FIXTURE_TS,
                "modified_at": _FIXTURE_TS,
                "authorized_attempt_id": rid,
                "capture_sequence": 1,
            },
            "public.refund": {
                "internal_reference_id": f"ref_{rid}",
                "refund_id": rid,
                "payment_id": rid,
                "merchant_id": rid,
                "connector_transaction_id": f"ctrx_{rid}",
                "connector": "kestrel",
                "refund_type": "regular_refund",
                "total_amount": 1000,
                "currency": "VND",
                "refund_amount": 500,
                "refund_status": "pending",
                "sent_to_gateway": True,
                "created_at": _FIXTURE_TS,
                "modified_at": _FIXTURE_TS,
                "attempt_id": rid,
            },
            "public.dispute": {
                "dispute_id": rid,
                "amount": "1000",
                "currency": "VND",
                "dispute_stage": "pre_dispute",
                "dispute_status": "dispute_opened",
                "payment_id": rid,
                "attempt_id": rid,
                "merchant_id": rid,
                "connector_status": "opened",
                "connector_dispute_id": f"cdsp_{rid}",
                "connector": "kestrel",
                "evidence": {},
                "dispute_amount": 1000,
                "organization_id": rid,
                "created_at": _FIXTURE_TS,
                "modified_at": _FIXTURE_TS,
            },
            "public.customers": {
                "customer_id": rid,
                "merchant_id": rid,
                "created_at": _FIXTURE_TS,
                "modified_at": _FIXTURE_TS,
            },
            "public.address": {
                "address_id": rid,
                "created_at": _FIXTURE_TS,
                "modified_at": _FIXTURE_TS,
                "merchant_id": rid,
                "updated_by": "cdc_test",
            },
            "public.blocklist": {
                "merchant_id": rid,
                "fingerprint_id": f"fp_{rid}",
                "data_kind": "payment_method",
                "created_at": _FIXTURE_TS,
                "processor_merchant_id": rid,
                "profile_id": rid,
            },
            "public.fraud_check": {
                "frm_id": rid,
                "merchant_id": rid,
                "attempt_id": rid,
                "frm_name": "tohaku_frm",
                "frm_transaction_id": f"ftx_{rid}",
                "frm_transaction_type": "pre_frm",
                "frm_status": "legit",
                "last_step": "pre_frm",
                "created_at": _FIXTURE_TS,
                "modified_at": _FIXTURE_TS,
            },
        }
        return dict(rows[table])

    def canary_payload(self, table: str, canary: str, suffix: str = "c") -> dict[str, object]:
        """Populate every excluded column on a base row for end-to-end leak testing."""
        values = self.base_row(table, suffix)
        for rule in self._policy.tables[table]:
            if rule.converter:
                # Converter columns carry the allowed scalar next to canaries in every dropped key.
                values[rule.name] = {
                    "card": {
                        "card_issuing_country_code": "VN",
                        **{
                            k: canary
                            for k in ("last4", "card_isin", "card_exp_month", "card_exp_year")
                        },
                    }
                }
                continue
            if rule.include:
                continue
            upper = rule.pg_type.upper()
            if upper == "BYTEA":
                values[rule.name] = canary.encode()
            elif upper in {"JSON", "JSONB"}:
                values[rule.name] = (
                    [{"canary": canary}]
                    if rule.name == "primary_business_details"
                    else {"canary": canary}
                )
            elif upper in {"JSON[]", "JSONB[]"}:
                values[rule.name] = [{"canary": canary}]
            elif upper == "TEXT[]":
                values[rule.name] = [canary]
            elif upper == "TEXT":
                values[rule.name] = canary
            elif upper.startswith("VARCHAR"):
                match = re.fullmatch(r"VARCHAR\((\d+)\)", upper)
                max_len = int(match.group(1)) if match else 255
                # Do not truncate the canary on narrow VARCHAR(<16) columns (avoids false positives);
                # schema/payload absence still guarantees exclusion.
                values[rule.name] = canary[:max_len] if max_len >= 16 else "x" * min(2, max_len)
            elif upper == "BOOLEAN":
                values[rule.name] = False
            elif upper in {"INTEGER", "BIGINT", "SMALLINT"}:
                values[rule.name] = 1
            elif upper == "TIMESTAMP":
                values[rule.name] = _FIXTURE_TS
            elif upper == "TIMESTAMP WITH TIME ZONE":
                values[rule.name] = _FIXTURE_TS
        return values

    def canary_update(self, table: str, canary: str) -> dict[str, object]:
        updates: dict[str, object] = {}
        cols = {c.name: c for c in self._policy.tables[table]}
        if "modified_at" in cols:
            updates["modified_at"] = _FIXTURE_TS_UPDATED
        elif "last_modified" in cols:
            updates["last_modified"] = _FIXTURE_TS_UPDATED
        elif table == "public.blocklist":
            updates["data_kind"] = "card_bin"
        if "merchant_id" in cols and table == "public.payment_attempt":
            updates["status"] = "authorized"
        return updates

    def cleanup(self):
        self._writable()
        for table, key in reversed(list(self.owned_rows)):
            self.delete_row(table, key)
        for key in self.owned:
            self.delete_pair(*key)
        if self.api is not None:
            response = self.api._request("DELETE", "/connectors/" + self.settings.connector_name)
            if response.status_code not in (204, 404):
                raise CdcError("DEPENDENCY", "Test connector cleanup failed")
        deadline = time.monotonic() + 30
        while True:
            slot = self.db.execute(
                "SELECT active FROM pg_replication_slots WHERE slot_name=%s",
                (self.settings.slot_name,),
            ).fetchone()
            if not slot or not slot["active"]:
                break
            if time.monotonic() >= deadline:
                raise CdcError("TIMEOUT", "Test slot remains active; retained for investigation")
            time.sleep(0.1)
        if slot:
            self.db.execute("SELECT pg_drop_replication_slot(%s)", (self.settings.slot_name,))
        self.db.execute(
            sql.SQL("DROP PUBLICATION IF EXISTS {}").format(
                sql.Identifier(self.settings.publication_name)
            )
        )


class SafeDatabase:
    """Suppress driver diagnostics that can include rows, SQL and credentials."""

    def __init__(self, target):
        self._target = target

    def __getattr__(self, name):
        attribute = getattr(self._target, name)
        if not callable(attribute):
            return attribute

        def call(*args, **kwargs):
            try:
                result = attribute(*args, **kwargs)
                if name in {"execute", "cursor", "transaction"}:
                    return SafeDatabase(result)
                return result
            except psycopg.Error:
                raise CdcError("DEPENDENCY", "Test source database operation failed") from None

        return call

    def __enter__(self):
        try:
            return SafeDatabase(self._target.__enter__())
        except psycopg.Error:
            raise CdcError("DEPENDENCY", "Test source database operation failed") from None

    def __exit__(self, *args):
        try:
            return self._target.__exit__(*args)
        except psycopg.Error:
            raise CdcError("DEPENDENCY", "Test source database operation failed") from None


@contextmanager
def safe_source(settings):
    from tohaku_cdc.source import connect_source

    try:
        with connect_source(settings, admin=True, autocommit=True) as connection:
            yield SafeDatabase(connection)
    except psycopg.Error:
        raise CdcError("DEPENDENCY", "Test source database operation failed") from None
