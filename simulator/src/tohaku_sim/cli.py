"""Command line: `tohaku-sim backfill`, `check` and `trace`."""
from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import date
from pathlib import Path

import psycopg

from tohaku_sim.behavior.paths import classify
from tohaku_sim.checks.report import format_report, run_checks
from tohaku_sim.checks.summary import build_summary
from tohaku_sim.config import DEFAULT_CONFIG_PATH, load_config
from tohaku_sim.engine import build_world, run_backfill
from tohaku_sim.trace import db_final_states, find_order, format_trace, read_run_info, resimulate
from tohaku_sim.writers.answers import OrdersIndex, write_answers
from tohaku_sim.writers.postgres import PostgresSink, count_rows, truncate


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="tohaku-sim", description="Fake data generator for the tohaku PSP POC.")
    sub = parser.add_subparsers(dest="command", required=True)

    def common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--config", type=Path, default=DEFAULT_CONFIG_PATH)
        p.add_argument("--dsn", default=os.environ.get("TOHAKU_OLTP_DSN"),
                       help="Postgres DSN of the OLTP (default: $TOHAKU_OLTP_DSN)")
        p.add_argument("--answers-dir", type=Path, default=Path(".data/answers"))

    backfill = sub.add_parser("backfill", help="Generate history for a window into the OLTP")
    common(backfill)
    backfill.add_argument("--seed", type=int, default=42)
    backfill.add_argument("--from", dest="run_from", type=date.fromisoformat, help="first day (default: window start)")
    backfill.add_argument("--to", dest="run_to", type=date.fromisoformat, help="day after the last (default: window end)")
    backfill.add_argument("--truncate", action="store_true", help="empty the OLTP tables first")

    check = sub.add_parser("check", help="Self-check generated data against the configuration")
    common(check)

    trace = sub.add_parser("trace", help="Explain one order: a payment_id or demo:<path>")
    common(trace)
    trace.add_argument("ref", help="payment_id, or demo:<path> (see answers/demo_orders.csv)")
    return parser


# Answer files of a previous run; removed so an interrupted run never leaves them beside a partial index.
_STALE_ANSWER_FILES = ("run_info.csv", "expected_stats.json", "demo_orders.csv", "summary.md")


def _backfill(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    cfg = load_config(args.config)
    run_from = args.run_from or cfg.window_start
    run_to = args.run_to or cfg.window_end_exclusive
    if not (cfg.window_start <= run_from < run_to <= cfg.window_end_exclusive):
        parser.error(f"--from/--to must be non-empty and inside {cfg.window_start}..{cfg.window_end_exclusive}")
    with psycopg.connect(args.dsn) as conn:
        counts = count_rows(conn)
        if any(counts.values()):
            if not args.truncate:
                print(f"OLTP is not empty ({counts}); rerun with --truncate to regenerate from scratch",
                      file=sys.stderr)
                return 2
            truncate(conn)
        for name in _STALE_ANSWER_FILES:
            (args.answers_dir / name).unlink(missing_ok=True)
        started = time.monotonic()
        with OrdersIndex(args.answers_dir) as index, conn.pipeline():
            stats = run_backfill(cfg, args.seed, run_from, run_to, PostgresSink(conn),
                                 on_day_done=lambda d: print(f"done {d}", file=sys.stderr, flush=True),
                                 on_order=index.add)
    write_answers(args.answers_dir, cfg, args.seed, run_from, run_to, stats, build_world(cfg, args.seed).card_world)
    print(f"backfill {run_from}..{run_to}: {stats.orders} orders in {time.monotonic() - started:.0f}s")
    return 0


def _check(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    with psycopg.connect(args.dsn) as conn:
        results = run_checks(conn, cfg, args.answers_dir)
        summary = build_summary(conn, args.answers_dir, results)
    (args.answers_dir / "summary.md").write_text(summary, encoding="utf-8")
    print(format_report(results))
    print(f"summary written to {args.answers_dir / 'summary.md'}")
    return 0 if all(r.passed for r in results) else 1


def _trace(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    info = read_run_info(args.answers_dir)
    if info["config_hash"] != cfg.config_hash():
        print("config changed since the backfill; trace would not reproduce it", file=sys.stderr)
        return 2
    try:
        payment_id, hour_index, k, path = find_order(args.answers_dir, args.ref)
    except KeyError as exc:
        print(exc.args[0], file=sys.stderr)
        return 1
    seed = int(info["seed"])
    _, plan, notes = resimulate(cfg, build_world(cfg, seed), seed, hour_index, k)
    if plan.payment_id != payment_id or classify(plan) != path:
        print(f"re-simulation gave {plan.payment_id} ({classify(plan)}), expected {payment_id} ({path})",
              file=sys.stderr)
        return 1
    db_states = None
    if args.dsn:
        with psycopg.connect(args.dsn) as conn:
            db_states = db_final_states(conn, payment_id)
    report = format_trace(plan, path, notes, date.fromisoformat(info["run_to_exclusive"]), db_states)
    print(report)
    return 1 if "MISMATCH" in report else 0


def main(argv: list[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    if args.command == "trace":
        return _trace(args)
    if not args.dsn:
        parser.error("no database: pass --dsn or set TOHAKU_OLTP_DSN")
    if args.command == "backfill":
        return _backfill(args, parser)
    return _check(args)


if __name__ == "__main__":
    sys.exit(main())
