from datetime import date

import pytest

from tests.conftest import SEED
from tohaku_sim.engine import run_backfill
from tohaku_sim.settle.plan import plan_settlement, read_ibis_captures
from tohaku_sim.writers.postgres import PostgresSink

pytestmark = pytest.mark.integration


def test_read_ibis_captures_from_one_week_backfill(pg, cfg):
    run_backfill(cfg, SEED, date(2025, 10, 13), date(2025, 10, 20), PostgresSink(pg))

    captures = read_ibis_captures(pg)
    assert len(captures) > 0

    db_rows = pg.execute(
        "SELECT attempt_id, connector_transaction_id, merchant_id, amount, currency::text, card_network, modified_at "
        "FROM payment_attempt WHERE connector = 'ibis' AND status = 'charged' "
        "ORDER BY modified_at, attempt_id"
    ).fetchall()

    assert len(captures) == len(db_rows)
    assert len({c.attempt_id for c in captures}) == len(captures)
    assert [(c.captured_at_utc, c.attempt_id) for c in captures] == sorted(
        (c.captured_at_utc, c.attempt_id) for c in captures
    )
    for cap, db_row in zip(captures, db_rows, strict=False):
        assert cap.attempt_id == db_row[0]
        assert cap.connector_transaction_id == db_row[1]
        assert cap.merchant_id == db_row[2]
        assert cap.amount_minor == db_row[3]
        assert cap.currency == db_row[4]
        assert cap.card_network == db_row[5]
        assert cap.captured_at_utc == db_row[6]
        assert cap.captured_at_utc.tzinfo is None

    planned = plan_settlement(captures)
    assert len(planned) == len(captures)
