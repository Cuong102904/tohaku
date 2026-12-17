"""The ledger written by ``backfill`` equals the one ``money-log`` rebuilds, also after a resume."""
from pathlib import Path

import pytest

from tohaku_sim.cli import main

pytestmark = pytest.mark.integration


def _ledger(answers: Path) -> dict[str, bytes]:
    folder = answers / "money_events"
    return {p.name: p.read_bytes() for p in sorted(folder.iterdir())}


def test_money_log_rebuilds_the_backfill_ledger_byte_for_byte(pg_dsn, tmp_path):
    answers = tmp_path / "a"
    assert main(["backfill", "--dsn", pg_dsn, "--answers-dir", str(answers),
                 "--from", "2025-10-13", "--to", "2025-10-16", "--truncate"]) == 0
    written = _ledger(answers)
    assert list(written) == ["2025-10-13.csv.gz", "2025-10-14.csv.gz", "2025-10-15.csv.gz"]
    assert main(["money-log", "--answers-dir", str(answers)]) == 0
    assert _ledger(answers) == written


def test_resumed_backfill_writes_the_same_ledger_as_one_run(pg_dsn, tmp_path):
    once = tmp_path / "once"
    assert main(["backfill", "--dsn", pg_dsn, "--answers-dir", str(once),
                 "--from", "2025-10-13", "--to", "2025-10-16", "--truncate"]) == 0
    split = tmp_path / "split"
    assert main(["backfill", "--dsn", pg_dsn, "--answers-dir", str(split),
                 "--from", "2025-10-13", "--to", "2025-10-14", "--truncate"]) == 0
    assert main(["backfill", "--dsn", pg_dsn, "--answers-dir", str(split), "--resume", "--to", "2025-10-16"]) == 0
    assert _ledger(split) == _ledger(once)


def test_money_log_refuses_another_seed(pg_dsn, tmp_path, capsys):
    answers = tmp_path / "a"
    assert main(["backfill", "--dsn", pg_dsn, "--answers-dir", str(answers),
                 "--from", "2025-10-13", "--to", "2025-10-14", "--truncate"]) == 0
    assert main(["money-log", "--answers-dir", str(answers), "--seed", "7"]) == 2
    assert "seed" in capsys.readouterr().err
