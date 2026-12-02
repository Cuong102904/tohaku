from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

import psycopg
import pytest
import yaml
from psycopg.rows import dict_row

from tohaku_sim.checks.report import run_checks
from tohaku_sim.cli import main as cli_main
from tohaku_sim.clock import to_db_timestamp, vn_datetime
from tohaku_sim.config import load_config
from tohaku_sim.writers.postgres import (
    TABLES,
    PostgresSink,
    count_rows,
    world_initialized,
    write_world_init,
)


def _write_test_config(
    path: Path,
    *,
    window_end: date = date(2025, 10, 3),
    daily_orders: float = 180.0,
    initial_blocklist_count: int = 300,
    connector_response: tuple[float, float] = (0.8, 3.0),
) -> Path:
    base = load_config()
    raw = base.model_dump(mode="json")
    raw["window_start"] = "2025-10-01"
    raw["window_end_exclusive"] = window_end.isoformat()
    raw["daily_orders"] = daily_orders
    raw["initial_blocklist_count"] = initial_blocklist_count
    raw["timings_s"]["connector_response"] = list(connector_response)
    raw["refunds"].update(
        {
            "base_rate": 0.08,
            "early_delay_days": [0.05, 0.25],
            "late_delay_days": [0.25, 0.5],
            "settle_delay_days": [0.05, 0.2],
        }
    )
    raw["disputes"].update(
        {
            "rate": 0.03,
            "open_delay_days": [0.1, 0.3],
            "double_charge_open_delay_days": [0.1, 0.3],
            "pre_dispute_delay_days": [0.05, 0.15],
            "challenge_window_days": [0.15, 0.3],
            "challenged_resolve_days": [0.05, 0.15],
            "blocklist_feedback_delay_days": [0.05, 0.2],
        }
    )
    raw["anomalies"].update(
        {
            "integrity_failure_rate": 0.01,
            "double_charge_rate": 0.03,
            "heron_rollback_rate": 0.02,
            "blocked_attempt_rate": 0.02,
        }
    )
    path.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")
    return path


def _dump_all_tables(dsn: str) -> dict[str, list[tuple[tuple[str, str], ...]]]:
    dump: dict[str, list[tuple[tuple[str, str], ...]]] = {}
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        for table in TABLES:
            rows = conn.execute(f"SELECT * FROM {table}").fetchall()
            canonical = [tuple(sorted((k, repr(v)) for k, v in row.items())) for row in rows]
            canonical.sort()
            dump[table] = canonical
    return dump


def _truncate_db(dsn: str) -> None:
    with psycopg.connect(dsn) as conn:
        from tohaku_sim.writers.postgres import truncate

        truncate(conn)


@pytest.mark.parametrize("init_blocklist_count", [300, 0])
def test_resume_equivalence_case_a_crash_mid_hour0(
    pg_dsn: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, init_blocklist_count: int
) -> None:
    """Ca (a): init commits cleanly, Hour 0 crashes before commit, --resume matches full run."""
    cfg_path = _write_test_config(
        tmp_path / f"cfg_a_{init_blocklist_count}.yaml",
        window_end=date(2025, 10, 2),
        initial_blocklist_count=init_blocklist_count,
    )
    base_ans = tmp_path / "base_ans"
    assert (
        cli_main(["backfill", "--seed", "42", "--config", str(cfg_path), "--dsn", pg_dsn, "--answers-dir", str(base_ans), "--truncate"])
        == 0
    )
    baseline = _dump_all_tables(pg_dsn)
    base_stats = json.loads((base_ans / "expected_stats.json").read_text(encoding="utf-8"))
    base_counts = (base_ans / "event_counts.csv").read_text(encoding="utf-8")

    # Reset and simulate crash before Hour 0 commits (inside first flush).
    _truncate_db(pg_dsn)
    orig_flush = PostgresSink.flush

    def crash_on_hour0(self):
        raise RuntimeError("simulated crash mid Hour 0")

    monkeypatch.setattr(PostgresSink, "flush", crash_on_hour0)
    res_ans = tmp_path / "res_ans"
    with pytest.raises(RuntimeError, match="simulated crash mid Hour 0"):
        cli_main(["backfill", "--seed", "42", "--config", str(cfg_path), "--dsn", pg_dsn, "--answers-dir", str(res_ans)])

    monkeypatch.setattr(PostgresSink, "flush", orig_flush)

    with psycopg.connect(pg_dsn) as conn:
        assert world_initialized(conn) is True
        counts = count_rows(conn)
        assert counts["blocklist"] == init_blocklist_count
        for tbl in ("payment_intent", "payment_attempt", "customers", "address", "captures", "refund", "dispute"):
            assert counts[tbl] == 0

    assert (
        cli_main(["backfill", "--resume", "--seed", "42", "--config", str(cfg_path), "--dsn", pg_dsn, "--answers-dir", str(res_ans)])
        == 0
    )
    assert _dump_all_tables(pg_dsn) == baseline
    res_stats = json.loads((res_ans / "expected_stats.json").read_text(encoding="utf-8"))
    assert res_stats == base_stats
    assert (res_ans / "event_counts.csv").read_text(encoding="utf-8") == base_counts

    with psycopg.connect(pg_dsn) as conn:
        checks = {c.name: c for c in run_checks(conn, load_config(cfg_path), res_ans)}
    for name, res in checks.items():
        if name.startswith("layer1:") or name in ("test_merchant_present", "sandbox_present", "unknown_bins", "full_card_numbers"):
            assert res.passed, res


def test_resume_equivalence_case_b_crash_mid_hour5_with_hour_crossing(
    pg_dsn: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ca (b): crash mid-Hour 5 rolls back Hour 5; Hour 4->5 crossing event stays queued, resume matches 12 tables."""
    cfg_path = _write_test_config(
        tmp_path / "cfg_b.yaml",
        window_end=date(2025, 10, 2),
        daily_orders=2500.0,
        connector_response=(180.0, 240.0),
    )
    base_ans = tmp_path / "base_ans"
    assert (
        cli_main(["backfill", "--seed", "42", "--config", str(cfg_path), "--dsn", pg_dsn, "--answers-dir", str(base_ans), "--truncate"])
        == 0
    )
    baseline = _dump_all_tables(pg_dsn)
    base_stats = json.loads((base_ans / "expected_stats.json").read_text(encoding="utf-8"))
    base_counts = (base_ans / "event_counts.csv").read_text(encoding="utf-8")

    # Confirm baseline actually contains at least one intent created late in Hour 4 whose attempt settles in Hour 5.
    h4_late = to_db_timestamp(vn_datetime(date(2025, 10, 1), 4) + timedelta(minutes=55))
    h5_utc = to_db_timestamp(vn_datetime(date(2025, 10, 1), 5))
    with psycopg.connect(pg_dsn) as conn:
        crossing_pids = [
            r[0]
            for r in conn.execute(
                "SELECT payment_id FROM payment_intent "
                "WHERE created_at >= %s AND created_at < %s AND modified_at >= %s",
                [h4_late, h5_utc, h5_utc],
            ).fetchall()
        ]
    assert crossing_pids, "expected at least one Hour 4 -> Hour 5 boundary-crossing order"

    _truncate_db(pg_dsn)
    orig_flush = PostgresSink.flush
    flush_calls = 0

    def crash_on_hour5(self):
        nonlocal flush_calls
        flush_calls += 1
        if flush_calls == 6:  # Hours 0..4 (5 flushes) committed; crash mid-Hour 5
            raise RuntimeError("simulated crash mid Hour 5")
        return orig_flush(self)

    monkeypatch.setattr(PostgresSink, "flush", crash_on_hour5)
    res_ans = tmp_path / "res_ans"
    with pytest.raises(RuntimeError, match="simulated crash mid Hour 5"):
        cli_main(["backfill", "--seed", "42", "--config", str(cfg_path), "--dsn", pg_dsn, "--answers-dir", str(res_ans)])

    monkeypatch.setattr(PostgresSink, "flush", orig_flush)

    # Verify uncommitted Hour 5 rolled back and boundary-crossing Hour 5 update did NOT leak into Hour 4.
    with psycopg.connect(pg_dsn) as conn:
        max_mod = conn.execute(
            "SELECT greatest("
            "(SELECT max(modified_at) FROM payment_intent),"
            "(SELECT max(modified_at) FROM payment_attempt),"
            "(SELECT max(modified_at) FROM captures),"
            "(SELECT max(modified_at) FROM refund),"
            "(SELECT max(modified_at) FROM dispute),"
            "(SELECT max(modified_at) FROM customers),"
            "(SELECT max(modified_at) FROM address)"
            ")"
        ).fetchone()[0]
        assert max_mod is not None and max_mod < h5_utc
        cross_state = conn.execute(
            "SELECT modified_at FROM payment_intent WHERE payment_id = %s", [crossing_pids[0]]
        ).fetchone()[0]
        assert cross_state < h5_utc

    assert (
        cli_main(["backfill", "--resume", "--seed", "42", "--config", str(cfg_path), "--dsn", pg_dsn, "--answers-dir", str(res_ans)])
        == 0
    )
    assert _dump_all_tables(pg_dsn) == baseline
    assert json.loads((res_ans / "expected_stats.json").read_text(encoding="utf-8")) == base_stats
    assert (res_ans / "event_counts.csv").read_text(encoding="utf-8") == base_counts


def test_resume_equivalence_case_c_crash_mid_world_init(
    pg_dsn: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ca (c): exception mid write_world_init rolls back all init writes; clean rerun matches baseline."""
    cfg_path = _write_test_config(tmp_path / "cfg_c.yaml", window_end=date(2025, 10, 2))
    base_ans = tmp_path / "base_ans"
    assert (
        cli_main(["backfill", "--seed", "42", "--config", str(cfg_path), "--dsn", pg_dsn, "--answers-dir", str(base_ans), "--truncate"])
        == 0
    )
    baseline = _dump_all_tables(pg_dsn)

    _truncate_db(pg_dsn)
    orig_write_init = write_world_init

    def crash_during_init(conn, events):
        broken_conn_calls = {"n": 0}
        orig_exec = conn.execute

        class _ProxyConn:
            def execute(self, statement, params=None):
                broken_conn_calls["n"] += 1
                if broken_conn_calls["n"] == 4:
                    raise RuntimeError("simulated crash mid world init")
                return orig_exec(statement, params)

            def commit(self):
                return conn.commit()

            def rollback(self):
                return conn.rollback()

        with pytest.raises(RuntimeError, match="simulated crash mid world init"):
            orig_write_init(_ProxyConn(), events)
        raise RuntimeError("aborted init")

    import tohaku_sim.cli as cli_mod

    monkeypatch.setattr(cli_mod, "write_world_init", crash_during_init)
    res_ans = tmp_path / "res_ans"
    with pytest.raises(RuntimeError, match="aborted init"):
        cli_main(["backfill", "--seed", "42", "--config", str(cfg_path), "--dsn", pg_dsn, "--answers-dir", str(res_ans)])

    monkeypatch.setattr(cli_mod, "write_world_init", orig_write_init)

    with psycopg.connect(pg_dsn) as conn:
        assert world_initialized(conn) is False
        assert all(v == 0 for v in count_rows(conn).values())

    assert (
        cli_main(["backfill", "--seed", "42", "--config", str(cfg_path), "--dsn", pg_dsn, "--answers-dir", str(res_ans)])
        == 0
    )
    assert _dump_all_tables(pg_dsn) == baseline
