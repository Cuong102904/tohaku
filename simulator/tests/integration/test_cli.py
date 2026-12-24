import json
from datetime import UTC, date, datetime

import psycopg
import pytest

from tests.conftest import SEED
from tohaku_sim.cli import main
from tohaku_sim.engine import run_backfill
from tohaku_sim.writers.answers import count_events, write_run_identity
from tohaku_sim.writers.postgres import PostgresSink, count_rows

pytestmark = pytest.mark.integration


def test_one_week_backfill_then_check_passes(pg_dsn, tmp_path, capsys):
    rc = main(
        [
            "backfill",
            "--dsn",
            pg_dsn,
            "--from",
            "2025-10-13",
            "--to",
            "2025-10-20",
            "--answers-dir",
            str(tmp_path),
            "--truncate",
        ]
    )
    assert rc == 0
    assert {p.name for p in tmp_path.iterdir()} == {
        "run_info.csv",
        "expected_stats.json",
        "bins.csv",
        "demo_orders.csv",
        "orders_index.csv.gz",
        "run_identity.json",
        "event_counts.csv",
        "duplicate_charges.csv",
        "money_events",
        "perf_attempt_expected.csv",
        "perf_order_expected.csv",
        "perf_meta.json",
        "disp_refund_versions.csv",
        "disp_dispute_versions.csv",
    }
    rc = main(["check", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)])
    out = capsys.readouterr().out
    assert rc == 0, out
    assert "FAIL" not in out


def test_backfill_refuses_a_non_empty_database(pg, pg_dsn, tmp_path, capsys):
    args = [
        "backfill",
        "--dsn",
        pg_dsn,
        "--from",
        "2025-10-14",
        "--to",
        "2025-10-15",
        "--answers-dir",
        str(tmp_path),
    ]
    assert main(args) == 0
    before = count_rows(pg)
    assert main(args) == 2
    assert "--truncate" in capsys.readouterr().err
    assert count_rows(pg) == before


def test_check_fails_when_a_full_card_number_appears(pg, pg_dsn, tmp_path, capsys):
    assert (
        main(
            [
                "backfill",
                "--dsn",
                pg_dsn,
                "--from",
                "2025-10-14",
                "--to",
                "2025-10-15",
                "--answers-dir",
                str(tmp_path),
            ]
        )
        == 0
    )
    pg.execute(
        "UPDATE payment_attempt SET payment_method_data = jsonb_set(payment_method_data, '{card,note}', "
        "'\"4111111111111111\"') WHERE attempt_id = (SELECT min(attempt_id) FROM payment_attempt)"
    )
    pg.commit()
    assert main(["check", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)]) == 1
    assert "FAIL  full_card_numbers" in capsys.readouterr().out


def test_check_catches_a_spaced_card_number_in_an_order(pg, pg_dsn, tmp_path, capsys):
    assert (
        main(
            [
                "backfill",
                "--dsn",
                pg_dsn,
                "--from",
                "2025-10-14",
                "--to",
                "2025-10-15",
                "--answers-dir",
                str(tmp_path),
            ]
        )
        == 0
    )
    pg.execute(
        "UPDATE payment_intent SET description = '4111 1111 1111 1111' "
        "WHERE payment_id = (SELECT min(payment_id) FROM payment_intent)"
    )
    pg.commit()
    assert main(["check", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)]) == 1
    assert "FAIL  full_card_numbers" in capsys.readouterr().out


def test_check_fails_on_an_unknown_bin(pg, pg_dsn, tmp_path, capsys):
    assert (
        main(
            [
                "backfill",
                "--dsn",
                pg_dsn,
                "--from",
                "2025-10-14",
                "--to",
                "2025-10-15",
                "--answers-dir",
                str(tmp_path),
            ]
        )
        == 0
    )
    pg.execute(
        "UPDATE payment_attempt SET payment_method_data = jsonb_set(payment_method_data, '{card,card_isin}', "
        "'\"999999\"') WHERE attempt_id = (SELECT min(attempt_id) FROM payment_attempt)"
    )
    pg.commit()
    assert main(["check", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)]) == 1
    assert "FAIL  unknown_bins" in capsys.readouterr().out


def test_truncate_replaces_existing_rows(pg, pg_dsn, tmp_path):
    args = [
        "backfill",
        "--dsn",
        pg_dsn,
        "--from",
        "2025-10-14",
        "--to",
        "2025-10-15",
        "--answers-dir",
        str(tmp_path),
    ]
    assert main(args) == 0
    before = count_rows(pg)
    pg.commit()  # end the read transaction so TRUNCATE is not blocked by this connection
    assert main([*args, "--truncate"]) == 0
    assert count_rows(pg) == before


def test_backfill_reads_the_dsn_from_the_environment(pg, pg_dsn, monkeypatch, tmp_path):
    monkeypatch.setenv("TOHAKU_OLTP_DSN", pg_dsn)
    assert (
        main(
            [
                "backfill",
                "--from",
                "2025-10-14",
                "--to",
                "2025-10-15",
                "--answers-dir",
                str(tmp_path),
                "--truncate",
            ]
        )
        == 0
    )
    assert all(n > 0 for n in count_rows(pg).values())


@pytest.mark.parametrize(
    ("start", "end"), [("2025-09-30", "2025-10-02"), ("2025-10-05", "2025-10-05")]
)
def test_backfill_rejects_bad_windows(pg_dsn, tmp_path, start, end):
    with pytest.raises(SystemExit) as exc:
        main(
            [
                "backfill",
                "--dsn",
                pg_dsn,
                "--from",
                start,
                "--to",
                end,
                "--answers-dir",
                str(tmp_path),
            ]
        )
    assert exc.value.code == 2


def test_backfill_requires_a_dsn(monkeypatch, tmp_path):
    monkeypatch.delenv("TOHAKU_OLTP_DSN", raising=False)
    with pytest.raises(SystemExit) as exc:
        main(["backfill", "--answers-dir", str(tmp_path)])
    assert exc.value.code == 2


def test_trace_demo_orders_match_the_database(pg, pg_dsn, tmp_path, capsys):
    assert (
        main(
            [
                "backfill",
                "--dsn",
                pg_dsn,
                "--from",
                "2025-10-14",
                "--to",
                "2025-10-15",
                "--answers-dir",
                str(tmp_path),
                "--truncate",
            ]
        )
        == 0
    )
    capsys.readouterr()
    pg.commit()  # end any read transaction on this connection
    for path in ("success_3ds", "auto_retry_rescued", "declined_gave_up"):
        rc = main(["trace", f"demo:{path}", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)])
        out = capsys.readouterr().out
        assert rc == 0, out
        assert f"path {path}" in out and "MATCH:" in out and "why:" in out
    assert main(["trace", "pay_does_not_exist", "--answers-dir", str(tmp_path)]) == 1


def test_check_writes_a_summary(pg_dsn, tmp_path):
    assert (
        main(
            [
                "backfill",
                "--dsn",
                pg_dsn,
                "--from",
                "2025-10-14",
                "--to",
                "2025-10-15",
                "--answers-dir",
                str(tmp_path),
                "--truncate",
            ]
        )
        == 0
    )
    main(["check", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)])
    text = (tmp_path / "summary.md").read_text(encoding="utf-8")
    for heading in (
        "## Lần chạy",
        "## Tự kiểm tra",
        "## Số đơn theo tháng",
        "## Theo merchant",
        "## Lần thử đầu theo connector và network",
        "## Trạng thái cuối của đơn",
        "## Nhánh vòng đời",
        "## Đơn mẫu",
    ):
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
        main(
            [
                "backfill",
                "--dsn",
                pg_dsn,
                "--from",
                "2025-10-14",
                "--to",
                "2025-10-15",
                "--answers-dir",
                str(tmp_path),
                "--truncate",
            ]
        )
    assert not (tmp_path / "run_info.csv").exists()


_PK = {"payment_intent": "payment_id, merchant_id", "payment_attempt": "attempt_id, merchant_id"}


def table_digest(dsn: str) -> dict[str, str]:
    with psycopg.connect(dsn) as conn:
        return {
            t: conn.execute(
                f"SELECT md5(string_agg(t::text, '|' ORDER BY {pk})) FROM {t} t"
            ).fetchone()[0]
            for t, pk in _PK.items()
        }


def _backfill(dsn, answers, *extra):
    return main(["backfill", "--dsn", dsn, "--answers-dir", str(answers), *extra])


def test_resume_matches_continuous_backfill(pg_dsn, tmp_path, monkeypatch):
    resumed = tmp_path / "resumed"
    assert _backfill(pg_dsn, resumed, "--from", "2025-10-13", "--to", "2025-10-15") == 0
    sinks = []
    monkeypatch.setattr(
        "tohaku_sim.cli.PostgresSink", lambda conn: sinks.append(PostgresSink(conn)) or sinks[-1]
    )
    assert _backfill(pg_dsn, resumed, "--resume", "--to", "2025-10-17") == 0
    monkeypatch.undo()
    digest_a = table_digest(pg_dsn)
    written = sinks[0].statements
    assert (
        _backfill(
            pg_dsn,
            tmp_path / "continuous",
            "--from",
            "2025-10-13",
            "--to",
            "2025-10-17",
            "--truncate",
        )
        == 0
    )
    assert digest_a == table_digest(pg_dsn)
    counted = count_events(resumed, date(2025, 10, 15), date(2025, 10, 17))
    for table, ops in counted.items():
        assert ops == {
            "c": written.get(f"{table}.insert", 0),
            "u": written.get(f"{table}.update", 0),
        }


class _CrashingSink(PostgresSink):
    def __init__(self, conn, after):
        super().__init__(conn)
        self._left = after

    def write(self, event):
        if self._left == 0:
            raise RuntimeError("simulated crash")
        self._left -= 1
        super().write(event)


def test_resume_after_crash_mid_hour(pg_dsn, tmp_path, cfg):
    answers = tmp_path / "a"
    write_run_identity(answers, SEED, cfg.config_hash(), date(2025, 10, 13))
    # raises outside the connection: the connection sees the error and rolls back, like a killed process
    with pytest.raises(RuntimeError), psycopg.connect(pg_dsn) as conn:
        run_backfill(cfg, SEED, date(2025, 10, 13), date(2025, 10, 15), _CrashingSink(conn, 3000))
    assert 0 < sum(count_rows(psycopg.connect(pg_dsn)).values())
    assert _backfill(pg_dsn, answers, "--resume", "--from", "2025-10-13", "--to", "2025-10-15") == 0
    digest_resumed = table_digest(pg_dsn)
    assert (
        _backfill(
            pg_dsn, tmp_path / "b", "--from", "2025-10-13", "--to", "2025-10-15", "--truncate"
        )
        == 0
    )
    assert digest_resumed == table_digest(pg_dsn)


def test_resume_point_skips_empty_hours(pg):
    from tohaku_sim.writers.postgres import resume_point

    assert resume_point(pg) is None
    pg.execute(
        "INSERT INTO payment_intent (payment_id, merchant_id, status, amount, currency, created_at, "
        "modified_at, attempt_count) VALUES ('pay_x', 'm_x', 'succeeded', 100, 'VND', "
        "'2025-10-13 01:00:00', '2025-10-13 02:59:59', 1)"
    )
    pg.commit()
    assert resume_point(pg) == datetime(2025, 10, 13, 3, tzinfo=UTC)


def test_resume_refuses_other_seed(pg_dsn, tmp_path, capsys):
    assert (
        _backfill(pg_dsn, tmp_path, "--seed", "42", "--from", "2025-10-13", "--to", "2025-10-14")
        == 0
    )
    assert (
        _backfill(
            pg_dsn,
            tmp_path,
            "--resume",
            "--seed",
            "7",
            "--from",
            "2025-10-13",
            "--to",
            "2025-10-15",
        )
        == 2
    )
    assert "seed" in capsys.readouterr().err


def test_resume_refuses_without_identity(pg_dsn, tmp_path):
    assert _backfill(pg_dsn, tmp_path, "--from", "2025-10-13", "--to", "2025-10-14") == 0
    (tmp_path / "run_identity.json").unlink()
    assert _backfill(pg_dsn, tmp_path, "--resume", "--to", "2025-10-15") == 2


def test_resume_refuses_an_empty_database(pg_dsn, tmp_path, cfg):
    write_run_identity(tmp_path, SEED, cfg.config_hash(), date(2025, 10, 13))
    assert _backfill(pg_dsn, tmp_path, "--resume", "--to", "2025-10-15") == 2


def test_resume_with_nothing_left(pg_dsn, tmp_path, capsys):
    assert _backfill(pg_dsn, tmp_path, "--from", "2025-10-13", "--to", "2025-10-14") == 0
    before = table_digest(pg_dsn)
    assert _backfill(pg_dsn, tmp_path, "--resume", "--to", "2025-10-14") == 0
    assert "nothing to resume" in capsys.readouterr().out
    assert table_digest(pg_dsn) == before


def test_resume_and_truncate_are_exclusive(pg_dsn, tmp_path):
    with pytest.raises(SystemExit) as exc:
        _backfill(pg_dsn, tmp_path, "--resume", "--truncate", "--to", "2025-10-15")
    assert exc.value.code == 2


def test_count_prints_event_counts(pg_dsn, tmp_path, capsys):
    assert _backfill(pg_dsn, tmp_path, "--from", "2025-10-13", "--to", "2025-10-14") == 0
    capsys.readouterr()
    assert (
        main(
            ["count", "--answers-dir", str(tmp_path), "--from", "2025-10-13", "--to", "2025-10-14"]
        )
        == 0
    )
    counts = json.loads(capsys.readouterr().out)
    assert (
        counts["public.payment_intent"]["c"]
        == count_rows(psycopg.connect(pg_dsn))["payment_intent"]
    )


def _tree_digests(root):
    import hashlib

    return {
        str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def test_settle_twice_same_bytes(pg_dsn, tmp_path):
    answers = tmp_path / "answers"
    landing = tmp_path / "landing"
    assert (
        _backfill(pg_dsn, answers, "--from", "2026-03-16", "--to", "2026-03-30", "--truncate") == 0
    )
    run_info_before = (answers / "run_info.csv").read_bytes()

    assert main(["settle", "--landing-dir", str(landing), "--answers-dir", str(answers)]) == 0
    first_landing = _tree_digests(landing)
    first_mtimes = {
        str(p.relative_to(landing)): p.stat().st_mtime
        for p in sorted(landing.rglob("*"))
        if p.is_file()
    }
    first_settle_answers = {
        name: (answers / "settle" / "ibis" / name).read_bytes()
        for name in ("recon_breaks.csv", "file_events.csv", "settlement_expected.csv.gz")
    }
    assert first_landing
    assert any(k.startswith("ibis/STL-") for k in first_landing)
    assert any(k.startswith("reference/connector_cost/") for k in first_landing)
    assert any(k.startswith("reference/business_calendar/") for k in first_landing)

    assert (
        main(["settle", "--landing-dir", str(landing), "--answers-dir", str(answers), "--truncate"])
        == 0
    )
    assert _tree_digests(landing) == first_landing
    assert {
        str(p.relative_to(landing)): p.stat().st_mtime
        for p in sorted(landing.rglob("*"))
        if p.is_file()
    } == first_mtimes
    assert (answers / "run_info.csv").read_bytes() == run_info_before
    for name, before_bytes in first_settle_answers.items():
        assert (answers / "settle" / "ibis" / name).read_bytes() == before_bytes


def test_settle_refuses_without_truncate(pg_dsn, tmp_path, capsys):
    answers = tmp_path / "answers"
    landing = tmp_path / "landing"
    assert (
        _backfill(pg_dsn, answers, "--from", "2025-10-13", "--to", "2025-10-15", "--truncate") == 0
    )
    assert main(["settle", "--landing-dir", str(landing), "--answers-dir", str(answers)]) == 0
    capsys.readouterr()
    before = _tree_digests(landing)

    assert main(["settle", "--landing-dir", str(landing), "--answers-dir", str(answers)]) == 2
    assert "--truncate" in capsys.readouterr().err
    assert _tree_digests(landing) == before


def test_settled_footers_match_bodies(pg_dsn, tmp_path):
    import csv

    from tohaku_sim.rng import Domain, rng_for
    from tohaku_sim.settle.faults import apply_d3, build_files
    from tohaku_sim.settle.plan import plan_settlement, read_ledger_events
    from tohaku_sim.writers.ibis_stl import render_stl, stl_file_name

    answers = tmp_path / "answers"
    landing = tmp_path / "landing"
    assert (
        _backfill(pg_dsn, answers, "--from", "2026-03-16", "--to", "2026-03-30", "--truncate") == 0
    )
    assert main(["settle", "--landing-dir", str(landing), "--answers-dir", str(answers)]) == 0

    rng = rng_for(SEED, Domain.SETTLE)
    planned, d3_late = apply_d3(plan_settlement(read_ledger_events(answers, "ibis")), rng)
    specs, _, _ = build_files(planned, rng, protected=d3_late)

    # Re-render every `normal` FileSpec and verify its footer totals and counts match its body.
    normal_specs = [s for s in specs if s.kind == "normal"]
    assert normal_specs
    for spec in normal_specs:
        rendered = render_stl(
            spec.settlement_date, spec.part, spec.lines, truncate_after=spec.truncate_after
        )
        rows = list(csv.reader(rendered.decode("utf-8").splitlines()))
        sb_rows = [r for r in rows if r[0] == "SB"]
        cr_total = sum(
            int(r[9])
            for r in sb_rows
            if len(r) == 22 and r[8] == "CR" and r[9].isdigit() and r[12].isdigit()
        )
        dr_total = sum(
            int(r[9])
            for r in sb_rows
            if len(r) == 22 and r[8] == "DR" and r[9].isdigit() and r[12].isdigit()
        )
        fee_total = sum(
            int(r[12]) for r in sb_rows if len(r) == 22 and r[9].isdigit() and r[12].isdigit()
        )
        by_type = {r[0]: r for r in rows if r[0] in {"SF", "SC", "RF", "RC", "FF"}}
        assert by_type["SF"] == ["SF", str(cr_total), str(dr_total), str(fee_total)]
        assert by_type["RF"] == ["RF", str(cr_total), str(dr_total), str(fee_total)]
        assert by_type["SC"] == ["SC", str(len(sb_rows))]
        assert by_type["RC"] == ["RC", str(len(sb_rows))]
        assert by_type["FF"] == ["FF", str(len(sb_rows))]

    # Every file written on landing/ibis must also have matching footers (truncated was replaced by full_after_truncated).
    latest_by_name = {stl_file_name(s.settlement_date, s.part): s for s in specs}
    for path in sorted((landing / "ibis").glob("STL-*.CSV")):
        spec = latest_by_name[path.name]
        assert path.read_bytes() == render_stl(
            spec.settlement_date, spec.part, spec.lines, truncate_after=spec.truncate_after
        )


def test_settle_three_connectors_and_bank_statement(pg_dsn, tmp_path, monkeypatch):
    import csv

    from tohaku_sim import cli

    monkeypatch.setattr(
        cli,
        "_fetch_vcb_rates",
        lambda events, cache_dir: {
            d: __import__("decimal").Decimal("25000") for d in {e.event_date_vn for e in events}
        },
    )
    answers, landing = tmp_path / "answers", tmp_path / "landing"
    assert (
        _backfill(pg_dsn, answers, "--from", "2026-03-16", "--to", "2026-03-30", "--truncate") == 0
    )
    args = ["settle", "--landing-dir", str(landing), "--answers-dir", str(answers)]
    assert main(args) == 0
    for c in ("ibis", "kestrel", "heron"):
        assert any((landing / c).iterdir()), c
        assert (answers / "settle" / c / "settlement_expected.csv.gz").is_file()
    assert list((landing / "bank_statement").glob("bank_statement_*.csv"))
    with open(answers / "settle" / "bank" / "bank_expected.csv", newline="") as f:
        assert {r["connector"] for r in csv.DictReader(f)} <= {"ibis", "kestrel", "heron"}

    before = _tree_digests(landing)
    assert main([*args, "--connectors", "kestrel", "--truncate"]) == 0
    assert _tree_digests(landing) == before
    assert (answers / "money_events").is_dir() and (answers / "run_info.csv").is_file()
