"""Fixtures may mutate only a verified source and rows owned by this run."""
import json
import re
import time
from contextlib import contextmanager
import httpx
import psycopg
from pathlib import Path
from psycopg import sql
from tohaku_cdc import registry
from tohaku_cdc.settings import CdcError, assert_test_target
from tohaku_cdc.events import collect_events


def validate_handoff(settings, path):
    try:
        data = json.loads(Path(path).read_text())
        expected = (settings.source_host, settings.source_port, settings.source_database)
        if (data["host"], data["port"], data["database"]) != expected or not str(data["system_identifier"]).isdigit():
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
        self.events = []
        self.verified = False
        self.started = False

    def assert_safe(self):
        if not re.fullmatch(r"[a-z0-9_]{1,24}", self.run_id):
            raise CdcError("OWNERSHIP", "Invalid test run ID")
        assert_test_target(self.settings, self.run_id)

    def verify_source(self, handoff):
        self.assert_safe()
        row = self.db.execute("SELECT system_identifier::text AS id FROM pg_control_system()").fetchone()
        if row["id"] != str(handoff["system_identifier"]):
            raise CdcError("OWNERSHIP", "Source instance does not match handoff")
        self.verified = True

    def _writable(self):
        self.assert_safe()
        if not self.verified:
            raise CdcError("OWNERSHIP", "Source handoff has not been verified")

    def insert_pair(self, payment_id, merchant_id):
        self._writable()
        if not all(re.fullmatch(re.escape(self.run_id) + r"_[a-z0-9_]{1,39}", key) for key in (payment_id, merchant_id)):
            raise CdcError("OWNERSHIP", "Fixture keys must belong to this run")
        attempt_id = payment_id
        params = dict(payment_id=payment_id, attempt_id=attempt_id, merchant_id=merchant_id,
                      profile_id=self.run_id, organization_id=self.run_id)
        statements = (Path(__file__).parent / "fixtures/payments.sql").read_text().split(";")
        with self.db.transaction():
            for statement in statements:
                if statement.strip(): self.db.execute(statement, params)
        self.owned.add((payment_id, merchant_id))
        return attempt_id

    def update_attempt(self, attempt_id, merchant_id, **values):
        self._writable()
        if (attempt_id, merchant_id) not in self.owned or not values:
            raise CdcError("OWNERSHIP", "Attempt is not owned by this fixture")
        from tohaku_cdc.policy import load_policy
        policy = load_policy(Path(__file__).parents[1] / "connectors/column-policy.yaml")
        allowed = {c.name for c in policy.tables["public.payment_attempt"]} - {"attempt_id", "payment_id", "merchant_id"}
        if not values.keys() <= allowed:
            raise CdcError("CONFIG", "Invalid fixture update columns")
        query = sql.SQL("UPDATE public.payment_attempt SET {} WHERE attempt_id=%s AND merchant_id=%s").format(
            sql.SQL(",").join(sql.SQL("{}=%s").format(sql.Identifier(k)) for k in values))
        self.db.execute(query, (*values.values(), attempt_id, merchant_id))

    def delete_pair(self, payment_id, merchant_id):
        self._writable()
        if (payment_id, merchant_id) not in self.owned:
            raise CdcError("OWNERSHIP", "Payment is not owned by this fixture")
        with self.db.transaction():
            self.db.execute("DELETE FROM public.payment_attempt WHERE attempt_id=%s AND merchant_id=%s", (payment_id, merchant_id))
            self.db.execute("DELETE FROM public.payment_intent WHERE payment_id=%s AND merchant_id=%s", (payment_id, merchant_id))

    def events_until(self, predicate, timeout_s=120):
        try:
            pending = collect_events(self.consumer, lambda batch: predicate(self.events + batch), timeout_s, self.decoder)
        except CdcError as error:
            if error.code != "TIMEOUT": raise
            keys = sorted(self.owned)[:5]
            raise CdcError("TIMEOUT", error.public_message + f"; synthetic fixture keys={keys}") from None
        self.events.extend(pending)
        return self.events

    def drain(self, done, timeout_s):
        """Consume until done(events) or timeout, keeping every event that arrived."""
        deadline = time.monotonic() + timeout_s
        while not done(self.events) and time.monotonic() < deadline:
            try:
                self.events_until(lambda events: len(events) > len(self.events), min(5, deadline - time.monotonic()))
            except CdcError as error:
                if error.code != "TIMEOUT": raise
        return done(self.events)

    def cleanup(self):
        self._writable()
        for key in self.owned:
            self.delete_pair(*key)
        if self.api is not None:
            response = self.api._request("DELETE", "/connectors/" + self.settings.connector_name)
            if response.status_code not in (204, 404):
                raise CdcError("DEPENDENCY", "Test connector cleanup failed")
        deadline = time.monotonic() + 30
        while True:
            slot = self.db.execute("SELECT active FROM pg_replication_slots WHERE slot_name=%s", (self.settings.slot_name,)).fetchone()
            if not slot or not slot["active"]: break
            if time.monotonic() >= deadline:
                raise CdcError("TIMEOUT", "Test slot remains active; retained for investigation")
            time.sleep(.1)
        if slot:
            self.db.execute("SELECT pg_drop_replication_slot(%s)", (self.settings.slot_name,))
        self.db.execute(sql.SQL("DROP PUBLICATION IF EXISTS {}").format(sql.Identifier(self.settings.publication_name)))
        self.drop_registry_subjects()

    def drop_registry_subjects(self):
        """Schemas of this run's topic prefix only; envelopes (-value) go before the row schemas they reference."""
        prefix = self.settings.topic_prefix + "."
        try:
            with registry.make_client(self.settings) as client:
                subjects = client.get("/apis/ccompat/v7/subjects").json()
                mine = sorted((s for s in subjects if s.startswith(prefix)), key=lambda s: s.endswith(".Value"))
                for subject in mine:
                    for permanent in (False, True):
                        client.delete("/apis/ccompat/v7/subjects/" + subject, params={"permanent": str(permanent).lower()})
        except (httpx.HTTPError, ValueError):
            pass   # registry hygiene is best effort; never fail a test on it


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
