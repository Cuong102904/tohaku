"""S10 acceptance against the simulator's independent answers (plan 2026-12-10-perf-analytics, Task 10).

Same world as the fee end-to-end test: ``tohaku-sim backfill`` writes the OLTP rows and, from the
plan of every order, ``perf_attempt_expected.csv`` and ``perf_order_expected.csv``; the pipeline
loads the OLTP rows through the real sink and builds the performance marts. The marts must equal
the answer files exactly, and each KPI view must equal the formula recomputed here from the answers
(never from the marts).
"""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path

import pytest
import test_dbt_fee_answers as fee_answers
from test_dbt_fee_answers import _load_world, _read_csv
from test_dbt_recon import _dbt
from test_recon_ibis_e2e import SETTINGS, e2e_world  # noqa: F401  (e2e_world is a pytest fixture)

from tohaku_lake import trino
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake


def _fact(lake, table: str) -> str:
    return qualified("marts", table, lake.prefix)


def _q(sql: str) -> list[tuple]:
    return trino.query(sql, SETTINGS.trino_url)


# 14 days (the e2e window is 45): enough orders for every path (about 48,000), and a third of the
# volume the shared RustFS of the local stack has to absorb.
_WORLD_FROM, _WORLD_TO = "2026-04-01", "2026-04-15"


def _build_perf_world(e2e_world, tmp_path: Path, monkeypatch):  # noqa: F811
    """Load a 14-day simulator world into the lake and build the performance marts once."""
    monkeypatch.setattr(fee_answers, "_WINDOW_FROM", _WORLD_FROM)
    monkeypatch.setattr(fee_answers, "_WINDOW_TO", _WORLD_TO)
    dsn, producer, sink, lake = e2e_world
    answers_dir = _load_world(dsn, producer, sink, lake, tmp_path, source3=True)
    meta = json.loads((answers_dir / "perf_meta.json").read_text(encoding="utf-8"))
    target = tmp_path / "dbt_target"
    _dbt(
        lake,
        target,
        "build",
        "--select",
        "tag:perf",
        variables={
            "as_of": meta["as_of"],
            "ci_guards": True,
            "three_ds_timeout_minutes": meta["three_ds_timeout_minutes"],
        },
    )
    return lake, answers_dir


def _check_facts_match_simulator_answers(lake, answers_dir: Path) -> None:
    attempts = {
        tuple(
            r[c]
            for c in (
                "date_vn",
                "connector",
                "merchant_id",
                "currency",
                "card_network",
                "status_class",
                "error_group",
                "error_hardness",
                "three_ds_outcome",
                "retry_type",
            )
        ): (int(r["n_attempts"]), int(r["amount_minor"]))
        for r in _read_csv(answers_dir / "perf_attempt_expected.csv")
    }
    orders = {
        tuple(
            r[c]
            for c in (
                "date_vn",
                "merchant_id",
                "currency",
                "first_sent_connector",
                "first_sent_class",
                "attempts_sent",
                "is_converted",
                "is_rescued",
                "rescue_kind",
            )
        ): (int(r["n_orders"]), int(r["amount_minor"]))
        for r in _read_csv(answers_dir / "perf_order_expected.csv")
    }
    assert attempts and orders, "the answer files must not be empty"
    assert {k[5] for k in attempts} >= {"approved", "declined", "blocked", "processing"}
    assert {k[6] for k in attempts} >= {"unclassified", "psp_blocked", "issuer", "customer_card"}
    assert {k[8] for k in attempts} >= {"abandoned", "passed", "failed", "none"}
    assert {k[8] for k in orders} >= {"auto_retry"} and any(k[7] == "true" for k in orders)

    actual_attempts = {
        (
            str(day),
            connector,
            merchant,
            currency,
            network,
            klass,
            group,
            hardness,
            outcome,
            retry,
        ): (int(n), int(amount))
        for day, connector, merchant, currency, network, klass, group, hardness, outcome, retry, n, amount in _q(
            "SELECT CAST(date_vn AS varchar), connector, merchant_id, currency, "
            "COALESCE(card_network, ''), status_class, COALESCE(error_group, ''), "
            "COALESCE(error_hardness, ''), three_ds_outcome, COALESCE(retry_type, ''), "
            "count(*), sum(amount_minor) "
            f"FROM {_fact(lake, 'fct_payment_attempt')} GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10"
        )
    }
    only_expected = sorted(set(attempts) - set(actual_attempts))
    only_actual = sorted(set(actual_attempts) - set(attempts))
    assert not only_expected and not only_actual, (only_expected[:5], only_actual[:5])
    diffs = [
        (k, attempts[k], actual_attempts[k])
        for k in sorted(attempts)
        if attempts[k] != actual_attempts[k]
    ]
    assert not diffs, f"{len(diffs)} attempt groups differ, first: {diffs[:5]}"

    actual_orders = {
        (
            str(day),
            merchant,
            currency,
            connector,
            first,
            str(sent),
            str(conv).lower(),
            str(resc).lower(),
            kind,
        ): (int(n), int(amount))
        for day, merchant, currency, connector, first, sent, conv, resc, kind, n, amount in _q(
            "SELECT CAST(date_vn AS varchar), merchant_id, currency, first_sent_connector, "
            "first_sent_status, attempts_sent, is_converted, is_rescued, COALESCE(rescue_kind, ''), "
            f"count(*), sum(amount_minor) FROM {_fact(lake, 'fct_payment_order')} "
            "GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9"
        )
    }
    assert set(orders) == set(actual_orders), sorted(set(orders) ^ set(actual_orders))[:5]
    diffs = [
        (k, orders[k], actual_orders[k]) for k in sorted(orders) if orders[k] != actual_orders[k]
    ]
    assert not diffs, f"{len(diffs)} order groups differ, first: {diffs[:5]}"


def _sum_by(rows: list[dict], key: tuple[str, ...], pick) -> dict[tuple, int]:
    out: dict[tuple, int] = defaultdict(int)
    for r in rows:
        out[tuple(r[k] for k in key)] += pick(r)
    return dict(out)


def _view_totals(lake, view: str, keys: str, num: str = "numerator", den: str = "denominator"):
    return {
        tuple(str(v) for v in row[:-2]): (int(row[-2]), int(row[-1]))
        for row in _q(
            f"SELECT {keys}, sum({num}), sum({den}) FROM {_fact(lake, view)} "
            f"GROUP BY {', '.join(str(i + 1) for i in range(keys.count(',') + 1))}"
        )
    }


def _check_kpi_views_match_recomputed_formula(lake, answers_dir: Path) -> None:
    att = _read_csv(answers_dir / "perf_attempt_expected.csv")
    orders = _read_csv(answers_dir / "perf_order_expected.csv")
    n = lambda r: int(r["n_attempts"])  # noqa: E731
    o = lambda r: int(r["n_orders"])  # noqa: E731
    day3 = ("date_vn", "connector", "merchant_id")

    # PERF-01: approved / (approved + declined)
    num = _sum_by([r for r in att if r["status_class"] == "approved"], day3, n)
    den = _sum_by([r for r in att if r["status_class"] in ("approved", "declined")], day3, n)
    expected = {k: (num.get(k, 0), v) for k, v in den.items()}
    assert (
        _view_totals(lake, "kpi_perf_01", "CAST(date_vn AS varchar), connector, merchant_id")
        == expected
    )

    # PERF-02: converted orders / attempted orders, by the first connector
    key = ("date_vn", "first_sent_connector", "merchant_id")
    num = _sum_by([r for r in orders if r["is_converted"] == "true"], key, o)
    den = _sum_by(orders, key, o)
    expected = {k: (num.get(k, 0), v) for k, v in den.items()}
    got = _view_totals(lake, "kpi_perf_02", "CAST(date_vn AS varchar), connector, merchant_id")
    assert got == expected

    # PERF-03: rescued / orders whose first sent attempt was declined
    first_declined = [r for r in orders if r["first_sent_class"] == "declined"]
    num = _sum_by([r for r in first_declined if r["is_rescued"] == "true"], key, o)
    den = _sum_by(first_declined, key, o)
    expected = {k: (num.get(k, 0), v) for k, v in den.items()}
    got = _view_totals(lake, "kpi_perf_03", "CAST(date_vn AS varchar), connector, merchant_id")
    assert got == expected

    # PERF-04: declined + blocked attempts by error group (numerator), all of them (denominator)
    failed = [r for r in att if r["status_class"] in ("declined", "blocked")]
    by_group = _sum_by(failed, (*day3, "error_group"), n)
    total = _sum_by(failed, day3, n)
    expected = {k: (v, total[k[:3]]) for k, v in by_group.items()}
    rows = _q(
        "SELECT CAST(date_vn AS varchar), connector, merchant_id, error_group, "
        f"sum(numerator), max(denominator) FROM {_fact(lake, 'kpi_perf_04')} GROUP BY 1, 2, 3, 4"
    )
    assert {tuple(r[:4]): (int(r[4]), int(r[5])) for r in rows} == expected

    # PERF-05: sent attempts / attempted orders
    num = _sum_by(orders, key, lambda r: int(r["attempts_sent"]) * int(r["n_orders"]))
    den = _sum_by(orders, key, o)
    expected = {k: (num[k], v) for k, v in den.items()}
    got = _view_totals(lake, "kpi_perf_05", "CAST(date_vn AS varchar), connector, merchant_id")
    assert got == expected

    # PERF-06: 3DS attempts that failed or were abandoned / those with a final outcome
    final = [r for r in att if r["three_ds_outcome"] in ("passed", "failed", "abandoned")]
    num = _sum_by([r for r in final if r["three_ds_outcome"] != "passed"], day3, n)
    den = _sum_by(final, day3, n)
    expected = {k: (num.get(k, 0), v) for k, v in den.items()}
    got = _view_totals(lake, "kpi_perf_06", "CAST(date_vn AS varchar), connector, merchant_id")
    assert got == expected


def _check_totals_invariants(lake, answers_dir: Path) -> None:
    over_one = _q(
        f"SELECT count(*) FROM {_fact(lake, 'fct_payment_order')} WHERE approved_attempts > 1"
    )
    assert over_one == [(0,)], "double charge is a separate intent: no intent is approved twice"
    converted, approved = _q(
        f"SELECT (SELECT count(*) FROM {_fact(lake, 'fct_payment_order')} WHERE is_converted), "
        f"(SELECT count(*) FROM {_fact(lake, 'fct_payment_attempt')} WHERE is_approved)"
    )[0]
    assert converted <= approved
    assert _q(
        f"SELECT count(*) FROM {_fact(lake, 'fct_payment_order')} WHERE is_rescued AND NOT is_converted"
    ) == [(0,)]
    # Value: the sum of amounts per currency equals the answers (VND KPI by value is exact).
    expected: dict[str, int] = defaultdict(int)
    for r in _read_csv(answers_dir / "perf_attempt_expected.csv"):
        expected[r["currency"]] += int(r["amount_minor"])
    actual = dict(
        _q(
            f"SELECT currency, sum(amount_minor) FROM {_fact(lake, 'fct_payment_attempt')} GROUP BY 1"
        )
    )
    assert {k: int(v) for k, v in actual.items()} == dict(expected)
    vnd = _q(
        f"SELECT sum(amount_vnd) FILTER (WHERE is_approved), sum(amount_vnd) "
        f"FROM {_fact(lake, 'fct_payment_attempt')} WHERE currency = 'VND' AND is_sent"
    )[0]
    exp_vnd = defaultdict(int)
    for r in _read_csv(answers_dir / "perf_attempt_expected.csv"):
        if r["currency"] == "VND" and r["status_class"] in ("approved", "declined"):
            exp_vnd["all"] += int(r["amount_minor"])
            if r["status_class"] == "approved":
                exp_vnd["ok"] += int(r["amount_minor"])
    assert (int(vnd[0]), int(vnd[1])) == (exp_vnd["ok"], exp_vnd["all"])


def test_perf_marts_match_the_simulator_answers(
    e2e_world,  # noqa: F811
    tmp_path: Path,
    monkeypatch,
) -> None:
    # One world for the three checks: loading it (backfill, settle, sink, lake_dbt) takes minutes.
    lake, answers_dir = _build_perf_world(e2e_world, tmp_path, monkeypatch)
    _check_facts_match_simulator_answers(lake, answers_dir)
    _check_kpi_views_match_recomputed_formula(lake, answers_dir)
    _check_totals_invariants(lake, answers_dir)
