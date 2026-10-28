"""A scripted stand-in for a psycopg connection: it answers named queries and records everything."""

from __future__ import annotations

from contextlib import contextmanager

from psycopg import sql

from tohaku_cdc.policy import HEARTBEAT_TABLE
from tohaku_cdc.source import QUERIES


class FakeCursor:
    def __init__(self, rows):
        self._rows = list(rows)

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None


class FakePgConn:
    def encrypt_password(self, password: bytes, user: bytes, algorithm=None) -> bytes:
        return b"SCRAM-SHA-256$4096:fakesalt$fakeverifier"


class FakeConn:
    """Answers the named inspect queries from `answers`; anything else is recorded as a statement.

    `events` is the ordered log: SQL text, plus BEGIN/COMMIT/ROLLBACK markers for transactions.
    """

    def __init__(self, answers: dict[str, list[tuple]], *, strict: bool = True, adhoc=None):
        self.answers = answers
        self.strict = strict
        self.adhoc = adhoc or (lambda query, params: [])
        self.events: list[str] = []
        self.executed: list[tuple[str, object]] = []
        self.closed = False
        self.pgconn = FakePgConn()

    def execute(self, query, params=None):
        text = query.as_string() if isinstance(query, sql.Composable) else str(query)
        self.executed.append((text, params))
        self.events.append(text)
        for name, known in QUERIES.items():
            if known == query:
                return FakeCursor(self.answers.get(name, []))
        if self.strict:
            raise AssertionError(f"unexpected statement: {text!r}")
        return FakeCursor(self.adhoc(text, params))

    @contextmanager
    def transaction(self):
        self.events.append("BEGIN")
        try:
            yield
        except BaseException:
            self.events.append("ROLLBACK")
            raise
        self.events.append("COMMIT")

    def close(self):
        self.closed = True


def source_answers(policy, settings, *, bootstrapped: bool) -> dict[str, list[tuple]]:
    """Inspect answers for a healthy source, either fresh or already bootstrapped."""
    tables = [t for t in policy.tables if bootstrapped or t != HEARTBEAT_TABLE]
    business = [t for t in policy.tables if t != HEARTBEAT_TABLE]
    answers = {
        "settings": [
            ("server_version_num", "170011", None), ("server_encoding", "UTF8", None),
            ("wal_level", "logical", None), ("max_replication_slots", "4", None),
            ("max_wal_senders", "4", None), ("max_slot_wal_keep_size", "1024", "MB"),
            ("output_plugin_libraries", "pgoutput, test_decoding", None),
        ],
        "state": [(False, "0/16B3748")],
        "role": [(settings.source_user, False, True, True)] if bootstrapped else [("admin", True, True, True)],
        "slots": [(settings.slot_name, "pgoutput", "logical", settings.source_database, False, "reserved")]
        if bootstrapped else [],
        "publication_exists": [(1,)] if bootstrapped else [],
        "publication_tables": [(t,) for t in policy.tables] if bootstrapped else [],
        "columns": [(t, c.name, c.pg_type, c.nullable) for t in tables for c in policy.tables[t]],
        "primary_keys": [(t, list(policy.keys[t])) for t in tables],
        "replica_identity": [(t, "f" if bootstrapped else "d") for t in business],
        "schema_privileges": [("schema:public:USAGE", True), ("schema:cdc:USAGE", True if bootstrapped else None)],
        "table_privileges": [(f"table:{t}:{p}", True if bootstrapped else None)
                             for t in policy.tables for p in ("SELECT", "INSERT", "UPDATE")],
    }
    return answers
