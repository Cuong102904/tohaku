import pytest

from tohaku_sim.cli import main
from tohaku_sim.writers.postgres import count_rows

pytestmark = pytest.mark.integration


def test_one_week_backfill_then_check_passes(pg_dsn, tmp_path, capsys):
    rc = main(["backfill", "--dsn", pg_dsn, "--from", "2025-10-13", "--to", "2025-10-20",
               "--answers-dir", str(tmp_path), "--truncate"])
    assert rc == 0
    assert {p.name for p in tmp_path.iterdir()} == {"run_info.csv", "expected_stats.json", "bins.csv"}
    rc = main(["check", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)])
    out = capsys.readouterr().out
    assert rc == 0, out
    assert "FAIL" not in out


def test_backfill_refuses_a_non_empty_database(pg, pg_dsn, tmp_path, capsys):
    args = ["backfill", "--dsn", pg_dsn, "--from", "2025-10-14", "--to", "2025-10-15", "--answers-dir", str(tmp_path)]
    assert main(args) == 0
    before = count_rows(pg)
    assert main(args) == 2
    assert "--truncate" in capsys.readouterr().err
    assert count_rows(pg) == before


def test_check_fails_when_a_full_card_number_appears(pg, pg_dsn, tmp_path, capsys):
    assert main(["backfill", "--dsn", pg_dsn, "--from", "2025-10-14", "--to", "2025-10-15",
                 "--answers-dir", str(tmp_path)]) == 0
    pg.execute(
        "UPDATE payment_attempt SET payment_method_data = jsonb_set(payment_method_data, '{card,note}', "
        "'\"4111111111111111\"') WHERE attempt_id = (SELECT min(attempt_id) FROM payment_attempt)"
    )
    pg.commit()
    assert main(["check", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)]) == 1
    assert "FAIL  full_card_numbers" in capsys.readouterr().out


@pytest.mark.parametrize(("start", "end"), [("2025-09-30", "2025-10-02"), ("2025-10-05", "2025-10-05")])
def test_backfill_rejects_bad_windows(pg_dsn, tmp_path, start, end):
    with pytest.raises(SystemExit) as exc:
        main(["backfill", "--dsn", pg_dsn, "--from", start, "--to", end, "--answers-dir", str(tmp_path)])
    assert exc.value.code == 2


def test_backfill_requires_a_dsn(monkeypatch, tmp_path):
    monkeypatch.delenv("TOHAKU_OLTP_DSN", raising=False)
    with pytest.raises(SystemExit) as exc:
        main(["backfill", "--answers-dir", str(tmp_path)])
    assert exc.value.code == 2
