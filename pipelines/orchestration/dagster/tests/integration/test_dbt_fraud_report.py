"""core.fraud_report (spec 2026-12-10 Lát A §5.5): dedup, newest delivery wins, link to attempts."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from integration.test_dbt_money_event import T0, env  # noqa: F401 - env is a pytest fixture
from integration.test_dbt_recon import SETTINGS, _dbt, _write_file

from tohaku_lake import trino
from tohaku_lake.landing.ingest import ingest_file
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

HEADER = (
    b"report_id,connector,connector_transaction_id,card_network,report_date,transaction_date,"
    b"fraud_type,amount,currency\n"
)


def _report(root, catalog, ns, day: str, body: bytes, delivered: datetime, sub: str = "d1"):
    path = _write_file(
        root / "fraud_reports" / sub / f"fraud_report_{day}.csv", HEADER + body, delivered
    )
    return ingest_file(catalog, ns, root, path, delivered + timedelta(minutes=1))


def test_fraud_report_dedup_latest_and_link(env) -> None:  # noqa: F811
    lake, catalog, root, target, cdc = env
    cdc.attempt("a_1", T0, status="charged", connector_transaction_id="tx_1")
    _dbt(lake, target, "run", "--select", "stg_payment_attempt")
    d1 = datetime(2026, 4, 9, 23, 0, tzinfo=UTC)
    body = (
        b"frr_1,ibis,tx_1,Visa,2026-04-10,2026-04-01,lost_stolen,100000,VND\n"
        b"frr_2,ibis,tx_unknown,Visa,2026-04-10,2026-04-01,counterfeit,5000,VND\n"
        b"frr_bad,ibis,tx_1,Visa,2026-04-10,2026-04-01,lost_stolen,12x34,VND\n"
    )
    assert _report(root, catalog, lake.raw_namespace, "2026-04-10", body, d1).bad_rows == 1
    # identical resend: a duplicate hash, no new rows
    assert (
        _report(
            root, catalog, lake.raw_namespace, "2026-04-10", body, d1 + timedelta(hours=2), "d2"
        ).status
        == "duplicate"
    )
    # a later file repeats frr_2 with a corrected amount: the newest delivery wins
    later = b"frr_2,ibis,tx_unknown,Visa,2026-04-10,2026-04-01,counterfeit,6000,VND\n"
    _report(root, catalog, lake.raw_namespace, "2026-04-11", later, d1 + timedelta(days=1))

    query = (
        f"SELECT report_id, amount_minor, link_status, attempt_id, payment_id "
        f"FROM {qualified('core', 'fraud_report', lake.prefix)} ORDER BY report_id"
    )
    _dbt(lake, target, "build", "--select", "tag:fraud")
    rows = trino.query(query, SETTINGS.trino_url)
    assert rows == [
        ("frr_1", 100000, "matched", "a_1", "pay_a_1"),
        ("frr_2", 6000, "unmatched", None, None),
    ]
    _dbt(lake, target, "build", "--select", "tag:fraud")
    assert trino.query(query, SETTINGS.trino_url) == rows
