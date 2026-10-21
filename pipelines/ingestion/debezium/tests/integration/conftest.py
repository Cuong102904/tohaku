"""Source integration is blocked, never skipped, without an explicit handoff."""

import os
import uuid
from dataclasses import replace
from contextlib import contextmanager
from pathlib import Path
import httpx
import pytest
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic
from tohaku_cdc.settings import CdcError, load_settings
from tohaku_cdc.source import connect_source
from tohaku_cdc.bootstrap import bootstrap_source
from tohaku_cdc.avro import AvroDecoder
from tohaku_cdc.registry import make_client
from tohaku_cdc.connect_api import ConnectClient
from tohaku_cdc.events import consumer_config
from support import TestContext, validate_handoff, safe_source
from recovery import phase_plan, read_evidence, run_failed, write_evidence

PHASES = ("prepare", "write", "assert-recovered")


@contextmanager
def run_context(policy, run_id, *, fresh=True, consume=True, cleanup=lambda: True):
    if not os.environ.get("TOHAKU_SOURCE_HANDOFF_FILE"):
        pytest.exit(
            "BLOCKED: missing source handoff; no substitute database is allowed", returncode=3
        )
    try:
        base = load_settings(os.environ)
        settings = replace(
            base,
            test_run_id=run_id,
            connector_name="tohaku-payments-cdc-" + run_id,
            slot_name="tohaku_payments_cdc_" + run_id,
            publication_name="tohaku_payments_pub_" + run_id,
            topic_prefix="tohaku.oltp." + run_id,
        )
        handoff = validate_handoff(settings, os.environ["TOHAKU_SOURCE_HANDOFF_FILE"])
        context = TestContext(settings, run_id)
        context.assert_safe()
    except CdcError as error:
        pytest.exit(error.public_message, returncode=3)
    topics = [
        settings.topic_prefix + ".public." + table
        for table in ("payment_intent", "payment_attempt")
    ]
    with safe_source(settings) as db, httpx.Client(timeout=10) as client:
        context.db, context.api = db, ConnectClient(settings.connect_url, client)
        context.decoder = AvroDecoder(settings.registry_url)
        context.verify_source(handoff)
        try:
            if fresh:
                prepare_namespace(context, policy)
            if consume:
                context.consumer = Consumer(
                    consumer_config(settings.kafka_bootstrap, "cdc-test-" + run_id)
                )
                context.consumer.subscribe(topics)
            if fresh:
                assert bootstrap_source(settings, policy, make_client(settings)).ok, (
                    "Source bootstrap preflight failed"
                )
            yield context
        except BaseException:
            context.cleanup()
            raise
        else:
            # Later fault phases reuse the namespace; a failed test releases it immediately.
            if cleanup():
                context.cleanup()
        finally:
            if context.consumer is not None:
                context.consumer.close()


def prepare_namespace(context, policy):
    db, settings = context.db, context.settings
    if (
        context.api.get_config(settings.connector_name) is not None
        or db.execute(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s UNION ALL SELECT 1 FROM pg_publication WHERE pubname=%s",
            (settings.slot_name, settings.publication_name),
        ).fetchone()
    ):
        raise CdcError("OWNERSHIP", "Test namespace already exists")
    # Refuse unexpected mandatory columns rather than invent fixture values.
    supplied = {
        "payment_id",
        "merchant_id",
        "status",
        "amount",
        "created_at",
        "modified_at",
        "profile_id",
        "organization_id",
        "updated_by",
    }
    for table in ("payment_intent", "payment_attempt"):
        fields = supplied | (
            {"attempt_id", "confirm", "amount_capturable"}
            if table == "payment_attempt"
            else {"active_attempt_id", "attempt_count"}
        )
        rows = db.execute(
            """SELECT column_name FROM information_schema.columns
            WHERE table_schema='public' AND table_name=%s AND is_nullable='NO'
            AND column_default IS NULL AND is_identity='NO' AND is_generated='NEVER'""",
            (table,),
        ).fetchall()
        if not {r["column_name"] for r in rows} <= fields:
            raise CdcError("CONFIG", "Source requires additional reviewed fixture columns")
    from tohaku_cdc.connector import output_topics

    # Auto-create is off, so every connector output topic of the run must exist first.
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    futures = admin.create_topics(
        [
            NewTopic(t, 1, 1, config={"cleanup.policy": "delete", "retention.ms": "604800000"})
            for t in output_topics(settings.topic_prefix)
        ],
        request_timeout=15,
    )
    for future in futures.values():
        future.result(20)


@pytest.fixture
def cdc(policy):
    # A fresh namespace for every test prevents snapshot offsets crossing cases.
    with run_context(policy, "t" + uuid.uuid4().hex[:15]) as context:
        yield context


@pytest.fixture
def phased(policy, request):
    """One fault phase of a scenario driven by test-stack.sh recovery|wal-loss."""
    run_id, phase = (
        os.environ.get("TOHAKU_RECOVERY_RUN_ID"),
        os.environ.get("TOHAKU_RECOVERY_PHASE"),
    )
    root = os.environ.get("TOHAKU_EVIDENCE_ROOT")
    if not (run_id and root and phase in PHASES):
        pytest.fail("Fault tests run only through test-stack.sh recovery|wal-loss")
    plan = phase_plan(phase)
    failed = lambda: run_failed(request.node)
    with run_context(
        policy,
        run_id,
        fresh=plan["fresh"],
        consume=plan["consume"],
        cleanup=lambda: not plan["keep_namespace"] or failed(),
    ) as context:
        context.phase, context.evidence_root = phase, Path(root)
        if phase != "prepare":
            context.owned = {tuple(key) for key in read_evidence(root, run_id, "owned")["keys"]}
        yield context
        if phase == "prepare" and not failed():
            write_evidence(root, run_id, "owned", {"keys": sorted(context.owned)})


@pytest.fixture
def source_db(cdc):
    return cdc.db


@pytest.fixture
def api(cdc):
    return cdc.api


@pytest.fixture
def streaming(cdc, policy):
    from tohaku_cdc.connector import register
    from tohaku_cdc.status import wait_ready

    register(cdc.settings, policy, cdc.api)
    wait_ready(cdc.settings, cdc.api)
    return cdc
