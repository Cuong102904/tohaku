"""CDC command dispatch without secret-bearing tracebacks."""
import argparse
import os
from pathlib import Path
from .settings import CdcError, load_settings
from .policy import load_policy

_BUNDLED_POLICY = Path(__file__).with_name("column-policy.yaml")
_DEFAULT_POLICY = (_BUNDLED_POLICY if _BUNDLED_POLICY.exists() else
                   Path(__file__).resolve().parents[2] / "connectors/column-policy.yaml")

def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tohaku-cdc")
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("check-config", help="Validate settings and reviewed policy offline")
    check.add_argument("--policy", type=Path, default=_DEFAULT_POLICY)
    args = parser.parse_args(argv)
    try:
        if args.command == "check-config":
            load_settings(os.environ)
            load_policy(args.policy)
            print("Configuration valid")
        return 0
    except CdcError as exc:
        print(f"{exc.code}: {exc.public_message}")
        return 3 if exc.code == "DEPENDENCY" else 4 if exc.code in {"TIMEOUT", "FAILED", "WAL_LOST"} else 2
