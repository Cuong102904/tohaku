import pytest

from tohaku_sim.cli import main
from tohaku_sim.writers.postgres import count_rows

pytestmark = pytest.mark.integration


def test_one_week_backfill_then_check_passes(pg_dsn, tmp_path, capsys):
    rc = main(["backfill", "--dsn", pg_dsn, "--from", "2025-10-13", "--to", "2025-10-20",
               "--answers-dir", str(tmp_path), "--truncate"])
    assert rc == 0
    assert {p.name for p in tmp_path.iterdir()} == {
        "run_info.csv", "expected_stats.json", "bins.csv", "demo_orders.csv", "orders_index.csv.gz",
    }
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


def test_check_catches_a_spaced_card_number_in_an_order(pg, pg_dsn, tmp_path, capsys):
    assert main(["backfill", "--dsn", pg_dsn, "--from", "2025-10-14", "--to", "2025-10-15",
                 "--answers-dir", str(tmp_path)]) == 0
    pg.execute("UPDATE payment_intent SET description = '4111 1111 1111 1111' "
               "WHERE payment_id = (SELECT min(payment_id) FROM payment_intent)")
    pg.commit()
    assert main(["check", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)]) == 1
    assert "FAIL  full_card_numbers" in capsys.readouterr().out


def test_check_fails_on_an_unknown_bin(pg, pg_dsn, tmp_path, capsys):
    assert main(["backfill", "--dsn", pg_dsn, "--from", "2025-10-14", "--to", "2025-10-15",
                 "--answers-dir", str(tmp_path)]) == 0
    pg.execute(
        "UPDATE payment_attempt SET payment_method_data = jsonb_set(payment_method_data, '{card,card_isin}', "
        "'\"999999\"') WHERE attempt_id = (SELECT min(attempt_id) FROM payment_attempt)"
    )
    pg.commit()
    assert main(["check", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)]) == 1
    assert "FAIL  unknown_bins" in capsys.readouterr().out


def test_truncate_replaces_existing_rows(pg, pg_dsn, tmp_path):
    args = ["backfill", "--dsn", pg_dsn, "--from", "2025-10-14", "--to", "2025-10-15", "--answers-dir", str(tmp_path)]
    assert main(args) == 0
    before = count_rows(pg)
    pg.commit()  # end the read transaction so TRUNCATE is not blocked by this connection
    assert main([*args, "--truncate"]) == 0
    assert count_rows(pg) == before


def test_backfill_reads_the_dsn_from_the_environment(pg, pg_dsn, monkeypatch, tmp_path):
    monkeypatch.setenv("TOHAKU_OLTP_DSN", pg_dsn)
    assert main(["backfill", "--from", "2025-10-14", "--to", "2025-10-15",
                 "--answers-dir", str(tmp_path), "--truncate"]) == 0
    assert all(n > 0 for n in count_rows(pg).values())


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


def test_trace_demo_orders_match_the_database(pg, pg_dsn, tmp_path, capsys):
    assert main(["backfill", "--dsn", pg_dsn, "--from", "2025-10-14", "--to", "2025-10-15",
                 "--answers-dir", str(tmp_path), "--truncate"]) == 0
    capsys.readouterr()
    pg.commit()  # end any read transaction on this connection
    for path in ("success_3ds", "auto_retry_rescued", "declined_gave_up"):
        rc = main(["trace", f"demo:{path}", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)])
        out = capsys.readouterr().out
        assert rc == 0, out
        assert f"path {path}" in out and "MATCH:" in out and "why:" in out
    assert main(["trace", "pay_does_not_exist", "--answers-dir", str(tmp_path)]) == 1


def test_check_writes_a_summary(pg_dsn, tmp_path):
    assert main(["backfill", "--dsn", pg_dsn, "--from", "2025-10-14", "--to", "2025-10-15",
                 "--answers-dir", str(tmp_path), "--truncate"]) == 0
    main(["check", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)])
    text = (tmp_path / "summary.md").read_text(encoding="utf-8")
    for heading in ("## Lần chạy", "## Tự kiểm tra", "## Số đơn theo tháng", "## Theo merchant",
                    "## Lần thử đầu theo connector và network", "## Trạng thái cuối của đơn",
                    "## Nhánh vòng đời", "## Đơn mẫu"):
        assert heading in text
    with open(tmp_path / "demo_orders.csv", encoding="utf-8") as f:
        next(f)
        for line in f:
            assert line.split(",")[1] in text


def test_failed_backfill_removes_stale_answers(pg_dsn, tmp_path, monkeypatch):
    (tmp_path / "run_info.csv").write_text("stale", encoding="utf-8")

    def boom(*args, **kwargs):
        raise RuntimeError("interrupted")

    monkeypatch.setattr("tohaku_sim.cli.run_backfill", boom)
    with pytest.raises(RuntimeError):
        main(["backfill", "--dsn", pg_dsn, "--from", "2025-10-14", "--to", "2025-10-15",
              "--answers-dir", str(tmp_path), "--truncate"])
    assert not (tmp_path / "run_info.csv").exists()
