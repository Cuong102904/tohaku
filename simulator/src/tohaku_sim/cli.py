"""Command line: `tohaku-sim backfill`, `money-log`, `settle`, `check`, `trace` and `count`."""
from __future__ import annotations

import argparse
import csv
import json
import os
import shutil
import sys
import time
from datetime import date, timedelta
from pathlib import Path

import psycopg

from tohaku_sim.behavior.paths import classify
from tohaku_sim.checks.report import format_report, run_checks
from tohaku_sim.checks.summary import build_summary
from tohaku_sim.clock import vn_datetime
from tohaku_sim.config import DEFAULT_CONFIG_PATH, load_config
from tohaku_sim.engine import _NoopSink, build_world, run_backfill
from tohaku_sim.ledger.money_events import LEDGER_DIR, LedgerWriter, read_days
from tohaku_sim.rng import Domain, rng_for
from tohaku_sim.settle.faults import apply_d3, build_files
from tohaku_sim.settle.fraud import build_fraud_files, collect_payments, label_all
from tohaku_sim.settle.plan import (
    assert_no_test_merchant_ibis,
    first_event_date,
    plan_settlement,
    read_ledger_events,
)
from tohaku_sim.trace import db_final_states, find_order, format_trace, read_run_info, resimulate
from tohaku_sim.world.fx_rate import backfill_vcb_rates
from tohaku_sim.world.init_events import build_init_events
from tohaku_sim.world.mcc import load_or_fetch_mcc
from tohaku_sim.writers.answers import (
    DuplicateCharges,
    EventCounter,
    OrdersIndex,
    count_events,
    read_run_identity,
    settle_answers_dir,
    write_answers,
    write_fraud_answers,
    write_run_identity,
    write_settle_answers,
)
from tohaku_sim.writers.fraud_report import FRAUD_DIR, write_fraud_files
from tohaku_sim.writers.ibis_stl import render_stl, stl_file_name
from tohaku_sim.writers.landing import export_reference, export_source3_reference, write_atomic
from tohaku_sim.writers.postgres import (
    PostgresSink,
    count_rows,
    resume_point,
    truncate,
    world_initialized,
    write_world_init,
)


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
    mode = backfill.add_mutually_exclusive_group()
    mode.add_argument("--truncate", action="store_true", help="empty the OLTP tables first")
    mode.add_argument("--resume", action="store_true",
                      help="continue an earlier run of the same seed/config/--from up to --to")

    check = sub.add_parser("check", help="Self-check generated data against the configuration")
    common(check)

    trace = sub.add_parser("trace", help="Explain one order: a payment_id or demo:<path>")
    common(trace)
    trace.add_argument("ref", help="payment_id, or demo:<path> (see answers/demo_orders.csv)")

    count = sub.add_parser("count", help="Generated statements per table for days [--from, --to)")
    count.add_argument("--answers-dir", type=Path, default=Path(".data/answers"))
    count.add_argument("--from", dest="day_from", type=date.fromisoformat, required=True)
    count.add_argument("--to", dest="day_to", type=date.fromisoformat, required=True)

    settle = sub.add_parser(
        "settle", help="Generate Ibis STL files, reference CSVs, and settlement answers from the money ledger"
    )
    settle.add_argument("--config", type=Path, default=DEFAULT_CONFIG_PATH)
    settle.add_argument("--answers-dir", type=Path, default=Path(".data/answers"))
    settle.add_argument("--landing-dir", type=Path, default=Path(".data/landing"))
    settle.add_argument("--seed", type=int, default=42)
    settle.add_argument("--truncate", action="store_true",
                        help="delete landing/ibis, landing/fraud_reports and answers/settle/ibis first (landing/reference is kept)")
    settle.add_argument("--all-deliveries", action="store_true",
                        help="keep every delivery under ibis/dNNNN_<kind>/ so colliding filenames are not overwritten")

    money_log = sub.add_parser("money-log", help="Rebuild the money event ledger without touching the OLTP")
    money_log.add_argument("--config", type=Path, default=DEFAULT_CONFIG_PATH)
    money_log.add_argument("--answers-dir", type=Path, default=Path(".data/answers"))
    money_log.add_argument("--seed", type=int, default=42)
    money_log.add_argument("--to", dest="run_to", type=date.fromisoformat,
                           help="day after the last (default: run_to_exclusive of run_info.csv, else window end)")

    reference = sub.add_parser("reference", help="Fetch/generate Source 3 reference CSVs into landing/reference/")
    common(reference)
    reference.add_argument("--landing-dir", type=Path, default=Path(".data/landing"))
    reference.add_argument("--cache-dir", type=Path, default=Path(".data/vendor"))
    reference.add_argument("--as-of", type=date.fromisoformat, help="delivery date (default: window_start)")
    return parser


# Answer files of a previous run; removed so an interrupted run never leaves them beside a partial index.
# run_identity.json stays: a resume after a crash needs it.
_STALE_ANSWER_FILES = ("run_info.csv", "expected_stats.json", "demo_orders.csv", "summary.md", "event_counts.csv")


def _backfill(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    cfg = load_config(args.config)
    identity = read_run_identity(args.answers_dir) if args.resume else None
    if args.resume and identity is None:
        print(f"no run_identity.json in {args.answers_dir}; cannot resume", file=sys.stderr)
        return 2
    default_from = date.fromisoformat(identity["run_from"]) if identity else cfg.window_start
    run_from = args.run_from or default_from
    run_to = args.run_to or cfg.window_end_exclusive
    if not (cfg.window_start <= run_from < run_to <= cfg.window_end_exclusive):
        parser.error(f"--from/--to must be non-empty and inside {cfg.window_start}..{cfg.window_end_exclusive}")
    world = build_world(cfg, args.seed)
    with psycopg.connect(args.dsn) as conn:
        counts = count_rows(conn)
        write_from = None
        if args.resume:
            ours = {"seed": args.seed, "config_hash": cfg.config_hash(), "run_from": run_from.isoformat()}
            differ = [k for k, v in ours.items() if identity.get(k) != v]
            if differ:
                print(f"run_identity.json differs on {', '.join(differ)}; cannot resume", file=sys.stderr)
                return 2
            if not world_initialized(conn):
                print("OLTP is empty; run backfill without --resume", file=sys.stderr)
                return 2
            write_from = resume_point(conn)
            has_transactional = any(
                counts.get(t, 0) > 0
                for t in ("payment_intent", "payment_attempt", "captures", "refund", "dispute", "customers", "address")
            )
            if write_from is None or (not has_transactional and write_from < vn_datetime(run_from)):
                write_from = vn_datetime(run_from)
            elif write_from < vn_datetime(run_from):
                print(f"OLTP data ends at {write_from}, before --from {run_from}; cannot resume", file=sys.stderr)
                return 2
            if write_from >= vn_datetime(run_to):
                print(f"nothing to resume: OLTP already holds events up to {write_from}")
                return 0
        elif any(counts.values()):
            if not args.truncate:
                print(f"OLTP is not empty ({counts}); rerun with --truncate to regenerate from scratch",
                      file=sys.stderr)
                return 2
            truncate(conn)
        for name in _STALE_ANSWER_FILES:
            (args.answers_dir / name).unlink(missing_ok=True)
        if not args.resume:
            write_run_identity(args.answers_dir, args.seed, cfg.config_hash(), run_from)
        init_events = build_init_events(
            cfg,
            world.merchants,
            world.test_merchants,
            world.sandbox_accounts,
            world.initial_blocklist,
        )
        if not world_initialized(conn):
            write_world_init(conn, init_events)
        counter = EventCounter()
        for ev in init_events:
            counter.add(ev)
        ledger = _fresh_ledger(args.answers_dir, world)
        duplicates = DuplicateCharges()
        started = time.monotonic()

        def on_event(ev):
            counter.add(ev)
            ledger.on_event(ev)

        def on_order(arrival, plan, path):
            index.add(arrival, plan, path)
            duplicates.add(arrival, plan)

        def on_day_done(d):
            ledger.on_day_done(d)
            print(f"done {d}", file=sys.stderr, flush=True)

        with OrdersIndex(args.answers_dir) as index, conn.pipeline():
            stats = run_backfill(cfg, args.seed, run_from, run_to, PostgresSink(conn),
                                 on_day_done=on_day_done, on_order=on_order, write_from=write_from,
                                 on_event=on_event)
    counter.write(args.answers_dir)
    duplicates.write(args.answers_dir)
    write_answers(args.answers_dir, cfg, args.seed, run_from, run_to, stats, world.card_world)
    resumed = f" (resumed from {write_from})" if write_from else ""
    print(f"backfill {run_from}..{run_to}: {stats.orders} orders in {time.monotonic() - started:.0f}s{resumed}")
    return 0


def _fresh_ledger(answers_dir: Path, world) -> LedgerWriter:
    """A ledger writer over an empty ledger folder: the whole window is rewritten on every run."""
    shutil.rmtree(answers_dir / LEDGER_DIR, ignore_errors=True)
    return LedgerWriter(answers_dir, (s.merchant_connector_id for s in world.sandbox_accounts))


def _money_log(args: argparse.Namespace) -> int:
    """Re-run the engine without a database and write only the ledger (for .data made before it existed)."""
    cfg = load_config(args.config)
    identity = read_run_identity(args.answers_dir)
    if identity is None:
        print(f"no run_identity.json in {args.answers_dir}; run backfill first", file=sys.stderr)
        return 2
    ours = {"seed": args.seed, "config_hash": cfg.config_hash()}
    differ = [k for k, v in ours.items() if identity.get(k) != v]
    if differ:
        print(f"run_identity.json differs on {', '.join(differ)}; the ledger would not match the OLTP",
              file=sys.stderr)
        return 2
    run_from = date.fromisoformat(identity["run_from"])
    run_to = args.run_to or _recorded_run_to(args.answers_dir) or cfg.window_end_exclusive
    world = build_world(cfg, args.seed)
    ledger = _fresh_ledger(args.answers_dir, world)
    duplicates = DuplicateCharges()
    started = time.monotonic()
    run_backfill(cfg, args.seed, run_from, run_to, _NoopSink(), on_day_done=ledger.on_day_done,
                 on_order=lambda a, p, _path: duplicates.add(a, p), on_event=ledger.on_event)
    duplicates.write(args.answers_dir)
    print(f"money-log {run_from}..{run_to}: {ledger.rows_written} rows in {time.monotonic() - started:.0f}s")
    return 0


def _recorded_run_to(answers_dir: Path) -> date | None:
    path = answers_dir / "run_info.csv"
    if not path.exists():
        return None
    with open(path, newline="", encoding="utf-8") as f:
        row = next(csv.DictReader(f), None)
    return date.fromisoformat(row["run_to_exclusive"]) if row else None


def _count(args: argparse.Namespace) -> int:
    print(json.dumps(count_events(args.answers_dir, args.day_from, args.day_to), indent=2))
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
    _, plan, notes = resimulate(
        cfg,
        build_world(cfg, seed),
        seed,
        hour_index,
        k,
        run_from=date.fromisoformat(info["run_from"]),
    )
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


def _settle(args: argparse.Namespace) -> int:
    """Settlement files and answers from the money ledger only; never opens the OLTP (decisions/012)."""
    cfg = load_config(args.config)
    assert_no_test_merchant_ibis(cfg)
    ibis_dir = args.landing_dir / "ibis"
    fraud_dir = args.landing_dir / FRAUD_DIR
    for out_dir in (ibis_dir, fraud_dir):
        if not args.truncate and out_dir.exists() and any(p.is_file() for p in out_dir.rglob("*")):
            print(f"{out_dir} is not empty; rerun with --truncate to regenerate", file=sys.stderr)
            return 2

    events = read_ledger_events(args.answers_dir, "ibis")
    rng = rng_for(args.seed, Domain.SETTLE)
    planned, d3_late = apply_d3(plan_settlement(events), rng)
    specs, breaks, file_events = build_files(planned, rng, protected=d3_late)

    if args.truncate:
        shutil.rmtree(ibis_dir, ignore_errors=True)
        shutil.rmtree(settle_answers_dir(args.answers_dir, "ibis"), ignore_errors=True)
        shutil.rmtree(fraud_dir, ignore_errors=True)

    ref_as_of = first_event_date(planned) or cfg.window_start
    ref_paths = export_reference(args.landing_dir, ref_as_of)

    ibis_dir.mkdir(parents=True, exist_ok=True)
    for seq, spec in enumerate(specs, start=1):
        data = render_stl(
            spec.settlement_date,
            spec.part,
            spec.lines,
            truncate_after=spec.truncate_after,
        )
        fname = stl_file_name(spec.settlement_date, spec.part)
        target = ibis_dir / f"d{seq:04d}_{spec.kind}" / fname if args.all_deliveries else ibis_dir / fname
        write_atomic(target, data, spec.delivered_at)

    write_settle_answers(args.answers_dir, breaks, file_events, specs, planned, d3_late=sorted(d3_late))

    labels = label_all(collect_payments(read_days(args.answers_dir)), cfg.fraud, args.seed)
    fraud_files = build_fraud_files(labels, args.seed)
    write_fraud_files(args.landing_dir, fraud_files, all_deliveries=args.all_deliveries)
    write_fraud_answers(args.answers_dir, labels, fraud_files)
    print(
        f"settle ibis: {len(planned)} money events, {len(specs)} deliveries, "
        f"{len(breaks)} breaks, {len(d3_late)} D3 late lines, {len(ref_paths)} reference files; "
        f"fraud: {sum(lab.has_report for lab in labels)} reports in {len(fraud_files)} deliveries"
    )
    return 0


def _reference(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    as_of = args.as_of or cfg.window_start
    fx_start = cfg.window_start - timedelta(days=10)
    fx_rows = backfill_vcb_rates(fx_start, cfg.window_end_exclusive, args.cache_dir / "fx_rate")
    mcc_rows = load_or_fetch_mcc(args.cache_dir / "mcc")
    paths = export_source3_reference(args.landing_dir, cfg, as_of, fx_rows, mcc_rows)
    print(f"reference: wrote {len(paths)} files ({len(fx_rows)} fx_rate, {len(mcc_rows)} mcc)")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    if args.command == "trace":
        return _trace(args)
    if args.command == "count":
        return _count(args)
    if args.command == "reference":
        return _reference(args)
    if args.command == "money-log":
        return _money_log(args)
    if args.command == "settle":
        return _settle(args)
    if not args.dsn:
        parser.error("no database: pass --dsn or set TOHAKU_OLTP_DSN")
    if args.command == "backfill":
        return _backfill(args, parser)
    return _check(args)


if __name__ == "__main__":
    sys.exit(main())
