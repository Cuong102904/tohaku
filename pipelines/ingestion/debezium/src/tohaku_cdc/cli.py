"""Command line entry point for the CDC tooling."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from tohaku_cdc.bootstrap import bootstrap_source
from tohaku_cdc.policy import load_policy
from tohaku_cdc.settings import CdcError, load_settings
from tohaku_cdc.source import SourceReport, inspect_source

DEFAULT_POLICY = Path(__file__).resolve().parents[2] / "connectors" / "column-policy.yaml"

# Exit codes: 0 success, 2 bad input/config/schema/ownership, 3 dependency unreachable,
# 4 timeout/FAILED/lost WAL. Codes not listed here are treated as 2.
EXIT_CONFIG = 2
EXIT_CODES = {"SOURCE_UNREACHABLE": 3}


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

    args = parser.parse_args(argv)
    try:
        if args.command == "check-config":
            return _check_config(args.policy)
        settings, policy = load_settings(os.environ), load_policy(args.policy)
        if args.command == "preflight":
            return _print_report(inspect_source(settings, policy, phase=args.phase))
        if args.command == "bootstrap":
            return _print_report(bootstrap_source(settings, policy))
    except CdcError as error:
        print(f"{error.code}: {error.public_message}", file=sys.stderr)
        return EXIT_CODES.get(error.code, EXIT_CONFIG)
    return EXIT_CONFIG
