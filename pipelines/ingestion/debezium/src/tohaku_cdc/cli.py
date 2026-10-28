"""Command line entry point for the CDC tooling."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

import httpx

from tohaku_cdc.benchmark import BenchmarkConfig, run_benchmark
from tohaku_cdc.bootstrap import bootstrap_source
from tohaku_cdc.connect_api import ConnectClient
from tohaku_cdc.connector import connector_owns_slot, register, render_connector
from tohaku_cdc.policy import load_policy
from tohaku_cdc.settings import CdcError, Settings, load_settings
from tohaku_cdc.source import SourceReport, inspect_source
from tohaku_cdc.status import ConnectorStatus, read_status, wait_ready

DEFAULT_POLICY = Path(__file__).resolve().parents[2] / "connectors" / "column-policy.yaml"

# Exit codes: 0 success, 2 bad input/config/schema/ownership, 3 dependency unreachable,
# 4 timeout/FAILED/lost WAL. Codes not listed here are treated as 2.
EXIT_CONFIG = 2
EXIT_CODES = {
    "SOURCE_UNREACHABLE": 3,
    "CONNECT_UNREACHABLE": 3,
    "CONNECT_TIMEOUT": 3,
    "CONNECT_ERROR": 3,
    "CONNECT_REBALANCE": 4,
    "READY_TIMEOUT": 4,
    "CONNECTOR_FAILED": 4,
}


def _check_config(path: Path) -> int:
    policy = load_policy(path)
    for table, rules in policy.tables.items():
        kept = sum(1 for r in rules if r.include)
        print(f"{table}: {len(rules)} columns, {kept} included")
    return 0


def _print_report(report: SourceReport) -> int:
    for check in report.checks:
        print(f"{'OK  ' if check.ok else 'FAIL'} {check.code}: {check.message}")
    return 0 if report.ok else EXIT_CONFIG


def make_client(settings: Settings) -> ConnectClient:
    return ConnectClient(settings.connect_url, httpx.Client())


def _print_status(status: ConnectorStatus) -> int:
    def show(value):
        return "n/a" if value is None else value

    print(f"connector: {status.connector_state}")
    print(f"tasks: {', '.join(status.task_states) or 'none'}")
    print(f"snapshot_running: {show(status.snapshot_running)}")
    print(f"stream_connected: {show(status.stream_connected)}")
    print(f"source_lag_ms: {show(status.source_lag_ms)}")
    print(f"caught_up: {show(status.caught_up)}")
    if status.reason:
        print(f"note: {status.reason}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tohaku-cdc", description="Debezium CDC tooling")
    commands = parser.add_subparsers(dest="command", required=True)

    def add(name: str, help_text: str) -> argparse.ArgumentParser:
        sub = commands.add_parser(name, help=help_text)
        sub.add_argument("--policy", type=Path, default=DEFAULT_POLICY)
        return sub

    add("check-config", "validate the column manifest offline")
    preflight = add("preflight", "check that the source is ready for CDC (read-only)")
    preflight.add_argument("--phase", choices=["prepare", "ready"], required=True)
    add("bootstrap", "create the role, publication, heartbeat table and slot on the source (re-runnable)")
    add("render", "print the connector configuration (secrets stay as references)")
    add("register", "preflight, validate and create or update the connector without resetting progress")
    add("status", "show connector, task and snapshot state (read-only)")
    wait = add("wait-ready", "wait until the connector has caught up with the source")
    wait.add_argument("--timeout", type=float, default=300)
    bench = add("benchmark", "measure snapshot or streaming speed on a TEST source (writes only to its own rows)")
    bench.add_argument("--mode", choices=["snapshot", "stream"], required=True)
    bench.add_argument("--output", type=Path, default=None)
    bench.add_argument("--rates", default="10,100,500", help="comma-separated changes per second")
    bench.add_argument("--warmup", type=int, default=30)
    bench.add_argument("--duration", type=int, default=120)
    bench.add_argument("--catchup-timeout", type=int, default=300)

    args = parser.parse_args(argv)
    try:
        if args.command == "check-config":
            return _check_config(args.policy)
        settings, policy = load_settings(os.environ), load_policy(args.policy)
        if args.command == "preflight":
            return _print_report(inspect_source(settings, policy, phase=args.phase))
        if args.command == "bootstrap":
            api = make_client(settings)
            return _print_report(bootstrap_source(
                settings, policy, slot_owner_verified=lambda: connector_owns_slot(settings, api)))
        if args.command == "render":
            print(json.dumps(render_connector(settings, policy), indent=2, sort_keys=True))
            return 0
        if args.command == "register":
            report = inspect_source(settings, policy, phase="ready")
            if not report.ok:
                _print_report(report)
                return EXIT_CONFIG
            print(register(settings, policy, make_client(settings)))
            return 0
        if args.command == "status":
            return _print_status(read_status(settings, make_client(settings)))
        if args.command == "benchmark":
            config = BenchmarkConfig(mode=args.mode, rates=tuple(int(r) for r in args.rates.split(",")),
                                     warmup_s=args.warmup, duration_s=args.duration, catchup_timeout_s=args.catchup_timeout)
            output = args.output or Path(".data/cdc/benchmarks") / (settings.test_run_id or "run")
            result = run_benchmark(settings, config, output)
            for level in result["levels"]:
                print(" ".join(f"{k}={v}" for k, v in level.items() if not isinstance(v, (dict, list))))
            return 0 if all(level.get("complete", True) for level in result["levels"]) else EXIT_CONFIG
        if args.command == "wait-ready":
            return _print_status(wait_ready(settings, make_client(settings), timeout_s=args.timeout))
    except CdcError as error:
        print(f"{error.code}: {error.public_message}", file=sys.stderr)
        return EXIT_CODES.get(error.code, EXIT_CONFIG)
    return EXIT_CONFIG
