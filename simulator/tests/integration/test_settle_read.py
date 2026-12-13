"""Settle plans from the money-event ledger alone; it matches what the backfill wrote."""
from pathlib import Path

import pytest

from tohaku_sim.cli import main
from tohaku_sim.ledger.money_events import read_days
from tohaku_sim.settle.plan import plan_settlement, read_ledger_events

pytestmark = pytest.mark.integration


def test_ibis_ledger_events_match_the_backfill_ledger(pg_dsn, tmp_path: Path):
    answers = tmp_path / "a"
    assert main(["backfill", "--dsn", pg_dsn, "--answers-dir", str(answers),
                 "--from", "2025-10-13", "--to", "2025-10-20", "--truncate"]) == 0

    events = read_ledger_events(answers, "ibis")
    assert events
    assert {e.event_type for e in events} >= {"settled"}

    ledger_ibis = [r for r in read_days(answers) if r["connector"] == "ibis"]
    assert len(events) == len(ledger_ibis)

    planned = plan_settlement(events)
    assert len(planned) == len(events)
    assert all(p.gross_minor >= 0 for p in planned)
