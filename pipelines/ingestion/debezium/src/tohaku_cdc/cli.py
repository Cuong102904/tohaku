"""CDC command dispatch without secret-bearing tracebacks."""

import argparse
import os
from pathlib import Path

from .policy import load_policy
from .settings import CdcError, load_settings

_BUNDLED_POLICY = Path(__file__).with_name("column-policy.yaml")
_DEFAULT_POLICY = (
    _BUNDLED_POLICY
    if _BUNDLED_POLICY.exists()
    else Path(__file__).resolve().parents[2] / "connectors/column-policy.yaml"
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tohaku-cdc")
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser(
        "check-config", help="Validate settings and reviewed policy offline"
    )
    check.add_argument("--policy", type=Path, default=_DEFAULT_POLICY)
    preflight = commands.add_parser("preflight", help="Inspect the existing PostgreSQL source")
    preflight.add_argument("--phase", choices=("prepare", "ready"), required=True)
    preflight.add_argument("--policy", type=Path, default=_DEFAULT_POLICY)
    bootstrap = commands.add_parser(
        "bootstrap", help="Prepare CDC resources on the existing source"
    )
    bootstrap.add_argument("--policy", type=Path, default=_DEFAULT_POLICY)
    for command in ("render", "register", "status", "wait-ready"):
        sub = commands.add_parser(command)
        sub.add_argument("--policy", type=Path, default=_DEFAULT_POLICY)
        if command == "wait-ready":
            sub.add_argument("--timeout", type=float, default=300)
    metrics = commands.add_parser("metrics", help="Serve REST-only Connect status metrics")
    metrics.add_argument("--port", type=int, default=9405)
    monitoring = commands.add_parser(
        "render-monitoring", help="Render postgres_exporter slot queries"
    )
    monitoring.add_argument("--output", type=Path, required=True)
    bench = commands.add_parser(
        "benchmark", help="Benchmark on the guarded test namespace TOHAKU_BENCH_RUN_ID"
    )
    bench.add_argument("--mode", choices=("snapshot", "stream", "recovery"), required=True)
    bench.add_argument("--output", type=Path, required=True)
    bench.add_argument("--rates", default="10,100,500")
    bench.add_argument("--warmup", type=int, default=30)
    bench.add_argument("--duration", type=int, default=120)
    bench.add_argument("--policy", type=Path, default=_DEFAULT_POLICY)
    reconcile = commands.add_parser(
        "reconcile", help="Compare the final Kafka state with PostgreSQL row by row"
    )
    reconcile.add_argument(
        "--expect", type=Path, required=True, help="JSON {reads, changes} expected counts"
    )
    reconcile.add_argument("--output", type=Path, required=True)
    reconcile.add_argument("--policy", type=Path, default=_DEFAULT_POLICY)
    reset = commands.add_parser(
        "reset", help="Drop connector, offsets, slot, publication, topics and TRUNCATE oltp_test"
    )
    reset.add_argument(
        "--confirm", required=True, help="the source database name, typed by the operator"
    )
    reset.add_argument("--policy", type=Path, default=_DEFAULT_POLICY)
    meta = commands.add_parser(
        "registry-meta", help="Write id/version metadata next to a registry backup"
    )
    meta.add_argument("--output", type=Path, required=True)
    fresh = commands.add_parser(
        "registry-freshness", help="Fail when the registry has schemas newer than the backup"
    )
    fresh.add_argument("--meta", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "metrics":
            # Needs only the Connect URL and connector name, never source credentials.
            from .metrics import load_status_settings, serve_status

            serve_status(load_status_settings(os.environ), args.port)
        elif args.command == "render-monitoring":
            from .metrics import render_pg_queries

            args.output.write_text(
                render_pg_queries(os.environ.get("TOHAKU_SLOT_NAME") or "tohaku_payments_cdc")
            )
        elif args.command in {"registry-meta", "registry-freshness"}:
            # Needs only the registry URL, never source credentials.
            import httpx

            from .registry import backup_is_stale, write_backup_meta

            url = os.environ.get("TOHAKU_REGISTRY_URL") or "http://registry:8080"
            with httpx.Client(base_url=url, timeout=10) as client:
                if args.command == "registry-meta":
                    print(f"Registry metadata written: {write_backup_meta(client, args.output)}")
                elif backup_is_stale(client, args.meta):
                    print("STALE: the registry has schema versions newer than the backup")
                    return 2
                else:
                    print("FRESH: the backup holds every registered schema version")
        elif args.command == "benchmark":
            from .benchmark import BenchmarkConfig, run_benchmark, run_namespace

            try:
                rates = tuple(int(rate) for rate in args.rates.split(","))
            except ValueError:
                raise CdcError("CONFIG", "Rates must be comma-separated integers") from None
            config = BenchmarkConfig(args.mode, rates, args.warmup, args.duration)
            run_id = os.environ.get("TOHAKU_BENCH_RUN_ID", "")
            settings = run_namespace(load_settings(os.environ), run_id)
            result = run_benchmark(settings, config, args.output, load_policy(args.policy))
            print(f"Benchmark evidence written to {args.output}")
            levels = result.get("levels", [])
            snapshot = result.get("snapshot", {"complete": True})
            return 0 if snapshot["complete"] and all(level["complete"] for level in levels) else 4
        elif args.command == "reconcile":
            import json

            from .reconcile import run_reconcile

            try:
                expect = json.loads(args.expect.read_text())
            except (OSError, ValueError):
                raise CdcError("CONFIG", "Cannot read expectation file") from None
            result = run_reconcile(
                load_settings(os.environ), load_policy(args.policy), expect, args.output
            )
            for table, r in result["tables"].items():
                print(
                    f"{table}: kafka {r['kafka_rows']} pg {r['pg_rows']} missing {r['missing']} "
                    f"extra {r['extra']} mismatched {r['mismatched']} ops {r['ops']} duplicates {r['duplicates']}"
                )
            for line in result["findings"]:
                print(f"FINDING: {line}")
            for line in result["fail_reasons"]:
                print(f"FAIL: {line}")
            print("PASS" if result["passed"] else "FAIL")
            return 0 if result["passed"] else 4
        elif args.command == "reset":
            import httpx

            from .connect_api import ConnectClient
            from .reset import reset_source

            settings = load_settings(os.environ)
            with httpx.Client(timeout=10) as client:
                for step in reset_source(
                    settings,
                    load_policy(args.policy),
                    ConnectClient(settings.connect_url, client),
                    args.confirm,
                ):
                    print(f"done: {step}")
        elif args.command == "check-config":
            load_settings(os.environ)
            load_policy(args.policy)
            print("Configuration valid")
        elif args.command in {"preflight", "bootstrap"}:
            from .bootstrap import bootstrap_source
            from .source import inspect_source

            settings, policy = load_settings(os.environ), load_policy(args.policy)
            from .registry import check_registry, make_client

            with make_client(settings) as registry_client:
                if args.command == "bootstrap":
                    report = bootstrap_source(settings, policy, registry_client)
                else:
                    report = inspect_source(settings, policy, phase=args.phase)
                checks = (
                    (*report.checks, check_registry(registry_client, settings.topic_prefix))
                    if (args.command == "bootstrap" or args.phase == "ready")
                    else report.checks
                )
            for check in checks:
                print(f"{check.code}: {'OK' if check.ok else 'FAIL'} {check.message}")
            return 0 if report.ok and all(c.ok for c in checks) else 2
        elif args.command in {"render", "register", "status", "wait-ready"}:
            import json
            from dataclasses import asdict

            import httpx

            from .connect_api import ConnectClient
            from .connector import register, render_connector
            from .status import read_status, wait_ready

            settings = load_settings(os.environ, validate_password=args.command != "render")
            if args.command == "render":
                print(json.dumps(render_connector(settings, load_policy(args.policy)), indent=2))
            else:
                with httpx.Client(timeout=10) as client:
                    api = ConnectClient(settings.connect_url, client)
                    if args.command == "register":
                        print(register(settings, load_policy(args.policy), api))
                    else:
                        status = (
                            read_status(settings, api)
                            if args.command == "status"
                            else wait_ready(settings, api, args.timeout)
                        )
                        print(json.dumps(asdict(status)))
                        if "FAILED" in status.task_states or status.connector_state == "FAILED":
                            return 4
        return 0
    except CdcError as exc:
        print(f"{exc.code}: {exc.public_message}")
        return (
            3
            if exc.code == "DEPENDENCY"
            else 4
            if exc.code in {"TIMEOUT", "FAILED", "WAL_LOST"}
            else 2
        )
