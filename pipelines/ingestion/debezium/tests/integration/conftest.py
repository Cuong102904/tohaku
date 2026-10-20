"""Source integration is blocked, never skipped, without an explicit handoff."""
import os
import uuid
from dataclasses import replace
from pathlib import Path
import httpx
import pytest
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic
from tohaku_cdc.settings import CdcError, load_settings
from tohaku_cdc.source import connect_source
from tohaku_cdc.bootstrap import bootstrap_source
from tohaku_cdc.connect_api import ConnectClient
from tohaku_cdc.events import consumer_config
from support import TestContext, validate_handoff

@pytest.fixture
def cdc(policy):
    if not os.environ.get("TOHAKU_SOURCE_HANDOFF_FILE"):
        pytest.exit("BLOCKED: missing source handoff; no substitute database is allowed", returncode=3)
    try:
        base = load_settings(os.environ)
        # A fresh namespace for every test prevents snapshot offsets crossing cases.
        run_id = "t" + uuid.uuid4().hex[:15]
        settings = replace(base, test_run_id=run_id, connector_name="tohaku-payments-cdc-"+run_id,
                           slot_name="tohaku_payments_cdc_"+run_id, publication_name="tohaku_payments_pub_"+run_id,
                           topic_prefix="tohaku.oltp."+run_id)
        handoff = validate_handoff(settings, os.environ["TOHAKU_SOURCE_HANDOFF_FILE"])
        context = TestContext(settings, run_id)
        context.assert_safe()
    except CdcError as error:
        pytest.exit(error.public_message, returncode=3)
    with connect_source(settings, admin=True, autocommit=True) as db, httpx.Client(timeout=10) as client:
        context.db, context.api = db, ConnectClient(settings.connect_url, client)
        context.verify_source(handoff)
        if context.api.get_config(settings.connector_name) is not None or db.execute(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s UNION ALL SELECT 1 FROM pg_publication WHERE pubname=%s",
            (settings.slot_name, settings.publication_name)).fetchone():
            raise CdcError("OWNERSHIP", "Test namespace already exists")
        try:
            # Refuse unexpected mandatory columns rather than invent fixture values.
            supplied = {"payment_id", "merchant_id", "status", "amount", "created_at", "modified_at", "profile_id", "organization_id", "updated_by"}
            for table in ("payment_intent", "payment_attempt"):
                fields = supplied | ({"attempt_id", "confirm", "amount_capturable"} if table == "payment_attempt" else {"active_attempt_id", "attempt_count"})
                rows = db.execute("""SELECT column_name FROM information_schema.columns
                    WHERE table_schema='public' AND table_name=%s AND is_nullable='NO'
                    AND column_default IS NULL AND is_identity='NO' AND is_generated='NEVER'""", (table,)).fetchall()
                if not {r["column_name"] for r in rows} <= fields:
                    raise CdcError("CONFIG", "Source requires additional reviewed fixture columns")
            topics = [settings.topic_prefix + ".public." + table for table in ("payment_intent", "payment_attempt")]
            admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
            futures = admin.create_topics([NewTopic(t, 1, 1, config={"cleanup.policy":"delete", "retention.ms":"604800000"}) for t in topics], request_timeout=15)
            for future in futures.values(): future.result(20)
            context.consumer = Consumer(consumer_config(settings.kafka_bootstrap, "cdc-test-"+run_id))
            context.consumer.subscribe(topics)
            assert bootstrap_source(settings, policy).ok, "Source bootstrap preflight failed"
            yield context
        finally:
            try: context.cleanup()
            finally:
                if context.consumer is not None: context.consumer.close()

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
