import subprocess
from dataclasses import replace
from pathlib import Path

import pytest

from tohaku_cdc.reset import assert_reset_target, reset_source
from tohaku_cdc.settings import CdcError, Settings

S = Settings(
    "oltp",
    5432,
    "oltp_test",
    "tohaku_cdc",
    Path("/nonexistent"),
    admin_user="tohaku",
    admin_password_file=Path("/nonexistent"),
)
CAMPAIGN = Path(__file__).resolve().parents[2] / "scripts/campaign.sh"


def test_reset_refuses_non_oltp_test():
    with pytest.raises(CdcError):
        assert_reset_target(replace(S, source_database="oltp"), "oltp", ["tohaku_payments_cdc"])


def test_reset_requires_matching_confirm():
    with pytest.raises(CdcError):
        assert_reset_target(S, "yes", [])


def test_reset_refuses_foreign_slots():
    with pytest.raises(CdcError):
        assert_reset_target(S, "oltp_test", ["tohaku_payments_cdc", "tohaku_payments_cdc_r1ab"])


def test_reset_accepts_own_slot_only():
    assert assert_reset_target(S, "oltp_test", ["tohaku_payments_cdc"]) is None
    assert assert_reset_target(S, "oltp_test", []) is None


class FakeConn:
    def __init__(self, slots):
        self.sql, self.slots = [], slots

    def execute(self, query, params=None):
        self.sql.append(query)
        rows = [{"slot_name": s} for s in self.slots] if "pg_replication_slots" in query else []
        if "pg_drop_replication_slot" in query:
            self.slots = []
        return type(
            "R", (), {"fetchall": lambda _: rows, "fetchone": lambda _: rows[0] if rows else None}
        )()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeApi:
    def __init__(self):
        self.calls = []

    def stop_connector(self, name):
        self.calls.append(("stop", name))

    def reset_offsets(self, name):
        self.calls.append(("offsets", name))

    def delete_connector(self, name):
        self.calls.append(("delete", name))


def test_reset_runs_steps_in_order(capsys):
    conn, api, deleted = FakeConn(["tohaku_payments_cdc"]), FakeApi(), []
    steps = reset_source(
        S, None, api, "oltp_test", connect=lambda *a, **k: conn, delete_topics=deleted.extend
    )
    assert [c[0] for c in api.calls] == ["stop", "offsets", "delete"]
    assert deleted == [
        "tohaku.oltp.public.payment_intent",
        "tohaku.oltp.public.payment_attempt",
        "tohaku.oltp.cdc.heartbeat",
        "tohaku.oltp.transaction",
        "__debezium-heartbeat.tohaku.oltp",
    ]
    joined = "\n".join(conn.sql)
    assert (
        joined.index("pg_drop_replication_slot")
        < joined.index("DROP PUBLICATION")
        < joined.index("TRUNCATE")
    )
    assert steps[-1].startswith("truncate")


def test_reset_touches_nothing_when_a_foreign_slot_exists():
    conn, api, deleted = FakeConn(["tohaku_payments_cdc", "other"]), FakeApi(), []
    with pytest.raises(CdcError):
        reset_source(
            S, None, api, "oltp_test", connect=lambda *a, **k: conn, delete_topics=deleted.extend
        )
    assert api.calls == [] and deleted == []
    assert not any("DROP" in q or "TRUNCATE" in q or "pg_drop" in q for q in conn.sql)


@pytest.mark.parametrize(
    "args",
    [
        ["segment", "2025-12-01", "rm-rf"],
        ["segment", "not-a-date", "none"],
        ["explode"],
        ["reconcile", "x;y", "2025-11-01", "2025-11-08"],
    ],
)
def test_campaign_rejects_bad_arguments(args):
    r = subprocess.run([str(CAMPAIGN), *args], capture_output=True, env={"PATH": "/usr/bin:/bin"})
    assert r.returncode == 2, r.stderr
