"""AV-06 / AV-07: which source DDL passes the FULL_TRANSITIVE registry and which blocks the connector.

Each case owns one table, publication, slot, connector and topic prefix (all named after the run);
the connector is a throwaway one, so the cases never touch the payments connector.
"""

import json
import time

import httpx
import pytest
from confluent_kafka.admin import AdminClient, NewTopic

from tohaku_cdc import registry
from tohaku_cdc.avro import read_raw_messages
from tohaku_cdc.connector import render_connector

pytestmark = pytest.mark.source

BASE = (
    "id text PRIMARY KEY, keep text NOT NULL, opt text, nn text NOT NULL DEFAULT 'd', num smallint"
)
# (case id, DDL with {t} for the table, column touched by the first data change, passes the registry?)
CASES = [
    ("add_nullable", "ALTER TABLE {t} ADD COLUMN extra text", "opt", True),
    (
        "add_notnull_default_literal",
        "ALTER TABLE {t} ADD COLUMN flag boolean NOT NULL DEFAULT false",
        "opt",
        True,
    ),
    (
        "add_notnull_default_now",
        "ALTER TABLE {t} ADD COLUMN ts timestamptz NOT NULL DEFAULT now()",
        "opt",
        True,
    ),
    ("drop_nullable", "ALTER TABLE {t} DROP COLUMN opt", "keep", True),
    ("drop_notnull_with_default", "ALTER TABLE {t} DROP COLUMN nn", "opt", True),
    ("drop_notnull_no_default", "ALTER TABLE {t} DROP COLUMN keep", "opt", False),
    ("rename_nullable", "ALTER TABLE {t} RENAME COLUMN opt TO opt2", "keep", True),
    ("rename_notnull_no_default", "ALTER TABLE {t} RENAME COLUMN keep TO keep2", "opt", False),
    ("change_type", "ALTER TABLE {t} ALTER COLUMN num TYPE text", "opt", False),
    ("set_notnull", "ALTER TABLE {t} ALTER COLUMN opt SET NOT NULL", "opt", False),
    ("add_jsonb", "ALTER TABLE {t} ADD COLUMN j jsonb", "opt", True),
    ("add_numeric", "ALTER TABLE {t} ADD COLUMN n numeric(10,2)", "opt", True),
    ("add_enum", "ALTER TABLE {t} ADD COLUMN e {t}_e", "opt", True),
]


class DdlCase:
    """One disposable table + connector pair; cleanup removes only what carries this run's name."""

    def __init__(self, cdc, policy, number):
        self.cdc, self.policy = cdc, policy
        self.table = f"d_{cdc.run_id}_{number}"
        self.prefix = f"tohaku.oltp.{cdc.run_id}d{number}"
        self.name = f"tohaku-ddl-{cdc.run_id}-{number}"
        self.slot = f"tohaku_ddl_{cdc.run_id}_{number}"
        self.topic = f"{self.prefix}.public.{self.table}"
        self.created = False

    def sql(self, statement):
        self.cdc.db.execute(statement)

    def create(self):
        s = self.cdc.settings
        self.sql(f"CREATE TABLE public.{self.table} ({BASE})")
        self.sql(f"CREATE TYPE public.{self.table}_e AS ENUM ('a', 'b')")
        self.created = True
        self.sql(f"GRANT SELECT ON public.{self.table} TO {s.source_user}")
        self.sql(f"CREATE PUBLICATION {self.slot} FOR TABLE public.{self.table}")
        self.sql(f"INSERT INTO public.{self.table} (id, keep, opt, num) VALUES ('r1', 'k', 'o', 1)")
        admin = AdminClient({"bootstrap.servers": s.kafka_bootstrap})
        for future in admin.create_topics(
            [NewTopic(self.topic, 1, 1, config={"retention.ms": "604800000"})]
        ).values():
            future.result(20)
        config = render_connector(s, self.policy)
        keep = {
            k: v
            for k, v in config.items()
            if k.startswith(("key.converter", "value.converter"))
            or k
            in (
                "connector.class",
                "tasks.max",
                "plugin.name",
                "snapshot.mode",
                "slot.drop.on.stop",
                "publication.autocreate.mode",
                "skip.messages.without.change",
                "tombstones.on.delete",
                "time.precision.mode",
                "decimal.handling.mode",
                "exactly.once.support",
                "transaction.boundary",
                "schema.name.adjustment.mode",
                "database.password",
                "database.hostname",
                "database.port",
                "database.dbname",
                "database.user",
                "database.sslmode",
                "poll.interval.ms",
            )
        }
        keep.update(
            {
                "slot.name": self.slot,
                "publication.name": self.slot,
                "topic.prefix": self.prefix,
                "table.include.list": f"public\\.{self.table}",
                "provide.transaction.metadata": "false",
            }
        )
        assert not self.cdc.api.validate({**keep, "name": self.name})
        self.cdc.api.put_config(self.name, keep)

    def status(self):
        return self.cdc.api.client.get(
            f"{self.cdc.api.base_url}/connectors/{self.name}/status"
        ).json()

    def task_state(self):
        tasks = self.status().get("tasks", [])
        return tasks[0]["state"] if tasks else "NONE"

    def wait_task(self, wanted, timeout=90):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.task_state() == wanted:
                return True
            time.sleep(1)
        return False

    def messages(self):
        return [
            v for _, _, v in read_raw_messages(self.cdc.settings.kafka_bootstrap, [self.topic], 60)
        ]

    def wait_messages(self, count, timeout=60):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if len(self.messages()) >= count:
                return True
            time.sleep(2)
        return False

    def versions(self):
        response = httpx.get(
            f"{self.cdc.settings.ccompat_url}/subjects/{self.topic}.Value/versions", timeout=10
        )
        return len(response.json()) if response.status_code == 200 else 0

    def row_field(self, name):
        response = httpx.get(
            f"{self.cdc.settings.ccompat_url}/subjects/{self.topic}.Value/versions/latest",
            timeout=10,
        )
        return next(
            (f for f in json.loads(response.json()["schema"])["fields"] if f["name"] == name), None
        )

    def cleanup(self):
        self.cdc.api._request("DELETE", "/connectors/" + self.name)
        deadline = time.monotonic() + 30
        while (
            time.monotonic() < deadline
            and self.cdc.db.execute(
                "SELECT active FROM pg_replication_slots WHERE slot_name=%s AND active",
                (self.slot,),
            ).fetchone()
        ):
            time.sleep(0.5)
        if self.cdc.db.execute(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s", (self.slot,)
        ).fetchone():
            self.cdc.db.execute("SELECT pg_drop_replication_slot(%s)", (self.slot,))
        self.sql(f"DROP PUBLICATION IF EXISTS {self.slot}")
        if self.created:
            self.sql(f"DROP TABLE IF EXISTS public.{self.table}")
            self.sql(f"DROP TYPE IF EXISTS public.{self.table}_e")

    # Registry subjects stay on purpose: the topic keeps its messages (7 days), and a schema must never
    # be deleted while messages that use it exist.


@pytest.fixture
def ddl_case(cdc, policy, request):
    case = DdlCase(cdc, policy, abs(hash(request.node.name)) % 10_000)
    try:
        yield case
    finally:
        case.cleanup()


@pytest.mark.parametrize("name,ddl,touch,passes", CASES, ids=[c[0] for c in CASES])
def test_ddl_matrix(ddl_case, name, ddl, touch, passes):
    case = ddl_case
    case.create()
    assert case.wait_task("RUNNING") and case.wait_messages(1), (
        "Initial snapshot did not reach Kafka"
    )
    versions, count = case.versions(), len(case.messages())
    case.sql(ddl.format(t=f"public.{case.table}"))
    # Debezium sees the DDL only at the first data change after it; UPDATE ... SET x = x emits nothing.
    case.sql(f"UPDATE public.{case.table} SET {touch} = {touch} || 'x' WHERE id = 'r1'")
    if passes:
        assert case.wait_messages(count + 1), "Change after passing DDL did not reach Kafka"
        assert case.task_state() == "RUNNING"
        assert case.versions() > versions, "No new schema version for a column change"
        if name == "add_notnull_default_now":
            # The registry default is the epoch, not now(): readers of older schemas see 1970-01-01.
            # timestamptz is an ISO string in Avro, so its epoch default is the string form (0 for naive timestamps).
            assert case.row_field("ts")["default"] in (0, "1970-01-01T00:00:00.000000Z")
    else:
        assert case.wait_task("FAILED"), "Registry did not block the incompatible change"
        assert "RuleViolation" in json.dumps(case.status()), "Task failed for another reason"
        assert len(case.messages()) == count, "A message reached Kafka for a blocked change"
        assert case.versions() == versions, "A blocked schema was registered"


def test_runbook_restores_pipeline_after_a_blocked_ddl(ddl_case):
    """AV-07: NONE on both subjects + restart gets the task RUNNING; removing the overrides restores the mode."""
    case = ddl_case
    case.create()
    assert case.wait_task("RUNNING") and case.wait_messages(1)
    count = len(case.messages())
    case.sql(
        f"ALTER TABLE public.{case.table} DROP COLUMN keep"
    )  # NOT NULL without default: blocked
    case.sql(f"UPDATE public.{case.table} SET opt = opt || 'x' WHERE id = 'r1'")
    assert case.wait_task("FAILED")
    subjects = [case.topic + ".Value", case.topic + "-value"]
    with registry.make_client(case.cdc.settings) as client:
        for subject in subjects:
            registry.set_subject_mode(client, subject, "NONE")
        response = case.cdc.api.client.post(
            f"{case.cdc.api.base_url}/connectors/{case.name}/restart",
            params={"includeTasks": "true", "onlyFailed": "false"},
        )
        assert response.status_code in (200, 202, 204)
        assert case.wait_task("RUNNING"), "Task did not recover after NONE + restart"
        assert case.wait_messages(count + 1), "The change did not reach Kafka after the runbook"
        # The trap: the Confluent-compatible DELETE answers 200 and removes nothing.
        client.delete("/apis/ccompat/v7/config/" + subjects[0])
        assert registry.effective_mode(client, subjects[0]) == "NONE"
        for subject in subjects:
            registry.clear_subject_override(client, subject)
        assert {registry.effective_mode(client, s) for s in subjects} == {"FULL_TRANSITIVE"}
