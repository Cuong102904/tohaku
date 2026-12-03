"""Self-checks on generated data (docs/05 §15): Layer 1 exact integrity + Layer 2 distribution checks."""
from __future__ import annotations

import csv
import json
import math
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import psycopg

from tohaku_sim.clock import to_db_timestamp, vn_datetime
from tohaku_sim.config import SimConfig
from tohaku_sim.world.merchants import build_merchants

APPROVED = ["charged", "authorized", "capture_initiated", "capture_failed", "void_initiated", "voided"]
DECLINED = ["failure", "authorization_failed"]
# \y word boundaries: the digit run must stand alone, so hex ids (fingerprint_id) are not mistaken for PANs.
PAN_PATTERN = r"\y[0-9]([ -]?[0-9]){12,18}\y"
NETWORK_FROM_LABEL = {"Visa": "visa", "Mastercard": "mastercard", "JCB": "jcb", "Napas": "napas"}

_PROD_INTENT_JOIN = (
    "FROM payment_intent pi "
    "LEFT JOIN payment_attempt pa ON pi.active_attempt_id = pa.attempt_id "
    "LEFT JOIN merchant_connector_account mca ON pa.merchant_connector_id = mca.merchant_connector_id "
    "WHERE NOT (pi.merchant_id = ANY(%s::text[])) AND COALESCE(mca.test_mode, false) = false"
)
_PROD_ATTEMPT_JOIN = (
    "FROM payment_attempt a "
    "LEFT JOIN merchant_connector_account mca ON a.merchant_connector_id = mca.merchant_connector_id "
    "WHERE NOT (a.merchant_id = ANY(%s::text[])) AND COALESCE(mca.test_mode, false) = false"
)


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


def _mcc_weighted_refund_rate(cfg: SimConfig) -> float:
    prod_merchants = build_merchants(cfg, 0)
    total_w = sum(m.base_share for m in prod_merchants)
    if total_w <= 0:
        return cfg.refunds.base_rate
    return (
        sum(
            m.base_share * cfg.refunds.base_rate * cfg.refunds.mcc_multipliers.get(m.mcc, 1.0)
            for m in prod_merchants
        )
        / total_w
    )


def _read_run_to(answers_dir: Path, cfg: SimConfig) -> date:
    run_info_path = answers_dir / "run_info.csv"
    if not run_info_path.exists():
        return cfg.window_end_exclusive
    with open(run_info_path, encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    return date.fromisoformat(rows[-1]["run_to_exclusive"]) if rows else cfg.window_end_exclusive


def run_checks(conn: psycopg.Connection, cfg: SimConfig, answers_dir: Path) -> list[CheckResult]:
    stats = json.loads((answers_dir / "expected_stats.json").read_text(encoding="utf-8"))
    tol = cfg.checks
    results = []
    test_ids = [m.merchant_id for m in cfg.test_merchants]
    double_charges = int(stats.get("double_charges", 0))

    prod_intents = conn.execute(f"SELECT count(*) {_PROD_INTENT_JOIN}", [test_ids]).fetchone()[0]
    orders = prod_intents - double_charges
    expected_orders = stats["expected_orders"]
    results.append(CheckResult("orders", expected_orders, orders, tol.orders_rel_tolerance * expected_orders))

    # Layer 1: exact write integrity (tolerance = 0)
    results.append(
        CheckResult(
            "layer1:prod_intents",
            stats["orders"] + double_charges,
            prod_intents,
            0,
        )
    )
    results.append(
        CheckResult(
            "layer1:captures",
            stats.get("captures", 0),
            conn.execute("SELECT count(*) FROM captures").fetchone()[0],
            0,
        )
    )
    results.append(
        CheckResult(
            "layer1:refunds",
            stats.get("refunds", 0),
            conn.execute("SELECT count(*) FROM refund").fetchone()[0],
            0,
        )
    )
    results.append(
        CheckResult(
            "layer1:disputes",
            stats.get("disputes", 0),
            conn.execute("SELECT count(*) FROM dispute").fetchone()[0],
            0,
        )
    )
    results.append(
        CheckResult(
            "layer1:blocklist_total",
            cfg.initial_blocklist_count + stats.get("blocklist_added", 0),
            conn.execute("SELECT count(*) FROM blocklist").fetchone()[0],
            0,
        )
    )

    currencies = dict(
        conn.execute(f"SELECT pi.currency::text, count(*) {_PROD_INTENT_JOIN} GROUP BY 1", [test_ids]).fetchall()
    )
    results += _share_checks("currency_share", _shares(currencies), tol.currency_shares, tol.share_tolerance)

    by_connector: dict[str, int] = {}
    by_network: dict[str, int] = {}
    for connector, label, n in conn.execute(
        f"SELECT a.connector, a.card_network, count(*) {_PROD_ATTEMPT_JOIN} "
        "AND a.attempt_id = a.payment_id || '_1' GROUP BY 1, 2",
        [test_ids],
    ).fetchall():
        by_connector[connector] = by_connector.get(connector, 0) + n
        network = NETWORK_FROM_LABEL[label]
        by_network[network] = by_network.get(network, 0) + n
    results += _share_checks("connector_first_share", _shares(by_connector), tol.connector_first_shares,
                             tol.share_tolerance)
    results += _share_checks("network_share", _shares(by_network), tol.network_shares, tol.share_tolerance)

    for connector, approved, declined in sorted(conn.execute(
        f"SELECT a.connector, count(*) FILTER (WHERE a.status::text = ANY(%s)), "
        f"count(*) FILTER (WHERE a.status::text = ANY(%s)) {_PROD_ATTEMPT_JOIN} GROUP BY a.connector",
        [APPROVED, DECLINED, test_ids],
    ).fetchall()):
        if approved + declined:
            results.append(CheckResult(f"approve_rate:{connector}", stats["expected_approve_rate"][connector],
                                       approved / (approved + declined), tol.approve_tolerance))

    # Layer 2: distribution accuracy vs config on mature cohorts + double charge & test/sandbox presence
    window_end_utc = to_db_timestamp(vn_datetime(_read_run_to(answers_dir, cfg)))
    p_dc = cfg.anomalies.double_charge_rate

    cutoff_ref = window_end_utc - timedelta(days=cfg.refunds.late_delay_days[1], hours=4)
    n_mature_ref = conn.execute(
        f"SELECT count(*) {_PROD_INTENT_JOIN} AND pi.status = 'succeeded' AND pi.created_at < %s",
        [test_ids, cutoff_ref],
    ).fetchone()[0]
    if n_mature_ref > 0:
        actual_ref_orders = conn.execute(
            "SELECT count(DISTINCT r.payment_id) FROM refund r "
            "JOIN payment_intent pi ON r.payment_id = pi.payment_id "
            "LEFT JOIN payment_attempt pa ON pi.active_attempt_id = pa.attempt_id "
            "LEFT JOIN merchant_connector_account mca ON pa.merchant_connector_id = mca.merchant_connector_id "
            "WHERE NOT (pi.merchant_id = ANY(%s::text[])) AND COALESCE(mca.test_mode, false) = false "
            "AND pi.status = 'succeeded' AND pi.created_at < %s",
            [test_ids, cutoff_ref],
        ).fetchone()[0]
        expected_ref_rate = (
            _mcc_weighted_refund_rate(cfg) + p_dc * cfg.refunds.double_charge_refund_share
        ) / (1.0 + p_dc)
        ref_tol = max(0.015, 4.0 * math.sqrt(expected_ref_rate * (1.0 - expected_ref_rate) / n_mature_ref))
        results.append(
            CheckResult("layer2:refund_rate", expected_ref_rate, actual_ref_orders / n_mature_ref, ref_tol)
        )

    dsp_max_delay = max(cfg.disputes.open_delay_days[1], cfg.disputes.double_charge_open_delay_days[1])
    cutoff_dsp = window_end_utc - timedelta(days=dsp_max_delay, hours=4)
    n_mature_dsp = conn.execute(
        f"SELECT count(*) {_PROD_INTENT_JOIN} AND pi.status = 'succeeded' AND pi.created_at < %s",
        [test_ids, cutoff_dsp],
    ).fetchone()[0]
    if n_mature_dsp > 0:
        actual_dsp_orders = conn.execute(
            "SELECT count(DISTINCT d.payment_id) FROM dispute d "
            "JOIN payment_intent pi ON d.payment_id = pi.payment_id "
            "LEFT JOIN payment_attempt pa ON pi.active_attempt_id = pa.attempt_id "
            "LEFT JOIN merchant_connector_account mca ON pa.merchant_connector_id = mca.merchant_connector_id "
            "WHERE NOT (pi.merchant_id = ANY(%s::text[])) AND COALESCE(mca.test_mode, false) = false "
            "AND pi.status = 'succeeded' AND pi.created_at < %s",
            [test_ids, cutoff_dsp],
        ).fetchone()[0]
        expected_dsp = n_mature_dsp * (
            cfg.disputes.rate + p_dc * cfg.disputes.double_charge_dispute_share
        ) / (1.0 + p_dc)
        dsp_tol = max(5.0, 4.0 * math.sqrt(max(expected_dsp, 1.0)))
        results.append(CheckResult("layer2:dispute_orders", expected_dsp, actual_dsp_orders, dsp_tol))

    n_succ = conn.execute(
        f"SELECT count(*) {_PROD_INTENT_JOIN} AND pi.status = 'succeeded'",
        [test_ids],
    ).fetchone()[0]
    n_primary_cap = max(0, n_succ - double_charges)
    expected_dc = n_primary_cap * p_dc
    dc_tol = max(5.0, 4.0 * math.sqrt(max(expected_dc, 1.0)))
    results.append(CheckResult("layer2:double_charges", expected_dc, double_charges, dc_tol))

    if test_ids:
        n_test = conn.execute(
            "SELECT count(*) FROM payment_intent WHERE merchant_id = ANY(%s::text[])", [test_ids]
        ).fetchone()[0]
        results.append(CheckResult("test_merchant_present", 1, 1 if n_test > 0 else 0, 0))
    if cfg.sandbox_accounts:
        n_sb = conn.execute(
            "SELECT count(*) FROM payment_attempt a "
            "JOIN merchant_connector_account mca ON a.merchant_connector_id = mca.merchant_connector_id "
            "WHERE mca.test_mode = true"
        ).fetchone()[0]
        results.append(CheckResult("sandbox_present", 1, 1 if n_sb > 0 else 0, 0))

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
