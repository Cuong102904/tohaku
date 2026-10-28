"""Command line entry point for the CDC tooling."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from tohaku_cdc.policy import load_policy
from tohaku_cdc.settings import CdcError

DEFAULT_POLICY = Path(__file__).resolve().parents[2] / "connectors" / "column-policy.yaml"

# Exit codes: 0 success, 2 bad input/config/schema/ownership, 3 dependency unreachable,
# 4 timeout/FAILED/lost WAL. Only 2 is produced by the commands that exist so far.
EXIT_CONFIG = 2


def _check_config(path: Path) -> int:
    policy = load_policy(path)
    for table, rules in policy.tables.items():
        kept = sum(1 for r in rules if r.include)
        print(f"{table}: {len(rules)} columns, {kept} included")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tohaku-cdc", description="Debezium CDC tooling")
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("check-config", help="validate the column manifest offline")
    check.add_argument("--policy", type=Path, default=DEFAULT_POLICY)
    args = parser.parse_args(argv)
    try:
        if args.command == "check-config":
            return _check_config(args.policy)
    except CdcError as error:
        print(f"{error.code}: {error.public_message}", file=sys.stderr)
        return EXIT_CONFIG
    return EXIT_CONFIG
