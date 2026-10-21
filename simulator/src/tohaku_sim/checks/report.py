"""Self-checks on generated data (docs/05 §15), the subset that applies to slice 1."""
from __future__ import annotations

import csv
import json
from dataclasses import dataclass
from pathlib import Path

import psycopg

from tohaku_sim.config import SimConfig

APPROVED = ["charged", "authorized", "capture_initiated", "capture_failed", "void_initiated", "voided"]
DECLINED = ["failure", "authorization_failed"]
# \y word boundaries: the digit run must stand alone, so hex ids (fingerprint_id) are not mistaken for PANs.
PAN_PATTERN = r"\y[0-9]([ -]?[0-9]){12,18}\y"
NETWORK_FROM_LABEL = {"Visa": "visa", "Mastercard": "mastercard", "JCB": "jcb", "Napas": "napas"}


@dataclass(frozen=True)
class CheckResult:
    name: str
    expected: float
    actual: float
    tolerance: float

    @property
    def passed(self) -> bool:
        return abs(self.actual - self.expected) <= self.tolerance


def _shares(counts: dict[str, int]) -> dict[str, float]:
    total = sum(counts.values())
    return {k: n / total for k, n in counts.items()} if total else {}


def _share_checks(prefix: str, actual: dict[str, float], expected: dict[str, float], tol: float) -> list[CheckResult]:
    return [CheckResult(f"{prefix}:{k}", v, actual.get(k, 0.0), tol) for k, v in sorted(expected.items())]


def run_checks(conn: psycopg.Connection, cfg: SimConfig, answers_dir: Path) -> list[CheckResult]:
    stats = json.loads((answers_dir / "expected_stats.json").read_text(encoding="utf-8"))
    tol = cfg.checks
    results = []

    orders = conn.execute("SELECT count(*) FROM payment_intent").fetchone()[0]
    expected_orders = stats["expected_orders"]
    results.append(CheckResult("orders", expected_orders, orders, tol.orders_rel_tolerance * expected_orders))

    currencies = dict(conn.execute("SELECT currency::text, count(*) FROM payment_intent GROUP BY 1").fetchall())
    results += _share_checks("currency_share", _shares(currencies), tol.currency_shares, tol.share_tolerance)

    by_connector: dict[str, int] = {}
    by_network: dict[str, int] = {}
    for connector, label, n in conn.execute(
        "SELECT connector, card_network, count(*) FROM payment_attempt "
        "WHERE attempt_id = payment_id || '_1' GROUP BY 1, 2"
    ).fetchall():
        by_connector[connector] = by_connector.get(connector, 0) + n
        network = NETWORK_FROM_LABEL[label]
        by_network[network] = by_network.get(network, 0) + n
    results += _share_checks("connector_first_share", _shares(by_connector), tol.connector_first_shares,
                             tol.share_tolerance)
    results += _share_checks("network_share", _shares(by_network), tol.network_shares, tol.share_tolerance)

    for connector, approved, declined in sorted(conn.execute(
        "SELECT connector, count(*) FILTER (WHERE status::text = ANY(%s)), "
        "count(*) FILTER (WHERE status::text = ANY(%s)) FROM payment_attempt GROUP BY connector",
        [APPROVED, DECLINED],
    ).fetchall()):
        if approved + declined:
            results.append(CheckResult(f"approve_rate:{connector}", stats["expected_approve_rate"][connector],
                                       approved / (approved + declined), tol.approve_tolerance))

    with open(answers_dir / "bins.csv", encoding="utf-8") as f:
        known = {row["bin"] for row in csv.DictReader(f)}
    seen = {r[0] for r in conn.execute(
        "SELECT DISTINCT payment_method_data -> 'card' ->> 'card_isin' FROM payment_attempt").fetchall()}
    results.append(CheckResult("unknown_bins", 0, len(seen - known), 0))
    # docs/05 §4.5: every error carries all five error columns.
    incomplete_errors = conn.execute(
        "SELECT count(*) FROM payment_attempt WHERE status::text = ANY(%s) AND (error_code IS NULL "
        "OR error_message IS NULL OR unified_code IS NULL OR unified_message IS NULL OR error_details IS NULL)",
        [DECLINED + ["authentication_failed"]],
    ).fetchone()[0]
    results.append(CheckResult("incomplete_error_columns", 0, incomplete_errors, 0))
    # Whole-row scan of both tables; also catches PANs written with spaces or dashes.
    full_numbers = sum(
        conn.execute(f"SELECT count(*) FROM {table} t WHERE row_to_json(t)::text ~ %s", [PAN_PATTERN]).fetchone()[0]
        for table in ("payment_attempt", "payment_intent")
    )
    results.append(CheckResult("full_card_numbers", 0, full_numbers, 0))
    return results


def format_report(results: list[CheckResult]) -> str:
    lines = [f"{'':5} {'check':32} {'expected':>12} {'actual':>12} {'tolerance':>10}"]
    for r in results:
        lines.append(f"{'PASS' if r.passed else 'FAIL':5} {r.name:32} {r.expected:12.4f} {r.actual:12.4f} {r.tolerance:10.4f}")
    return "\n".join(lines)
