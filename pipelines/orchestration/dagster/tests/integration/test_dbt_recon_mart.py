"""S11 recon marts (spec 2026-12-13-recon-analytics) on a real simulator world in the lake.

One world, three recon runs:

1. ``as_of`` = the day after the contract due date of a D3 line, before its late delivery: the line is
   an open ``missing_in_file`` break aged 1 in the mart (Review Focus 2).
2. ``as_of`` + 5: every open break is aged against the report date, also keys core did not re-evaluate
   (the BLOCKER of the spec review, Review Focus 1).
3. ``as_of`` = the VN day of the last delivery: the marts are built twice (same rows, CLAUDE.md rule 7)
   and every fact row and every KPI cell is compared with the answers computed in plain Python from
   the simulator's answer files (tests/support/recon_expected.py).

The schema tests of the marts run in every ``dbt build`` (not_null VND, unique keys, report date not
before core's last evaluation).
"""

from __future__ import annotations

import csv
import gzip
from datetime import date, timedelta
from pathlib import Path

import test_dbt_fee_answers as fee_answers
from dagster import DagsterInstance, materialize
from support.lake import LakeFixture
from support.recon_expected import (
    ExpectedEvent,
    ExpectedLine,
    expected_events,
    expected_file_lines,
    expected_kpis,
    last_delivery_vn,
    load_rates,
    rollback_settled_refs,
)
from support.runid import new_run_id
from test_dbt_fee_answers import _load_world
from test_dbt_recon import _dbt
from test_recon_ibis_e2e import (  # noqa: F401
    SETTINGS,
    _dbt_recon_build,
    e2e_world,
    stream_money_tables,
)

from tohaku_lake import trino
from tohaku_lake.assets_dbt import dbt_resource, lake_dbt
from tohaku_lake.resources import LakeResource
from tohaku_lake.sources import qualified

_WORLD_FROM, _WORLD_TO = "2026-04-01", "2026-04-15"


def _q(sql: str) -> list[tuple]:
    return trino.query(sql, SETTINGS.trino_url)


def _t(lake, table: str, layer: str = "marts") -> str:
    return qualified(layer, table, lake.prefix)


def _build_marts(lake, target: Path, as_of: date) -> None:
    _dbt(
        lake,
        target,
        "build",
        "--select",
        "tag:recon_mart",
        variables={"as_of": as_of.isoformat(), "ci_guards": True},
    )


def _recon_and_marts(lake, target: Path, as_of: date) -> None:
    _dbt_recon_build(lake, target, as_of=as_of.isoformat())
    _build_marts(lake, target, as_of)


def _d3_key(answers_dir: Path) -> tuple[str, str, date, date]:
    with gzip.open(
        answers_dir / "settle" / "ibis" / "settlement_expected.csv.gz", "rt", encoding="utf-8"
    ) as f:
        for r in csv.DictReader(f):
            if r["file_name"] and r["contract_due_date"] < r["due_date"]:
                return (
                    r["event_type"],
                    r["external_ref"],
                    date.fromisoformat(r["contract_due_date"]),
                    date.fromisoformat(r["due_date"]),
                )
    raise AssertionError("the 14-day world has no D3 line; widen the window")


def _event_rows(lake) -> dict[tuple, tuple]:
    rows = _q(
        "SELECT connector, event_type, external_ref, status, diff_type, gross_vnd, break_vnd, "
        f"due_date, settlement_date, card_network FROM {_t(lake, 'fct_recon_event')}"
    )
    return {(r[0], r[1], r[2]): r[3:] for r in rows}


def _snapshot(lake) -> list[list[tuple]]:
    return [
        _q(
            f"SELECT * FROM {_t(lake, 'fct_recon_event')} ORDER BY connector, event_type, external_ref"
        ),
        _q(f"SELECT * FROM {_t(lake, 'fct_recon_file_line')} ORDER BY file_name, line_no"),
        _q(f"SELECT * FROM {_t(lake, 'recon_break_list')} ORDER BY 1, 2, 3, 4, 5, 6, 7"),
    ]


def _diff(name: str, expected: dict, actual: dict) -> list[str]:
    out = [f"{name} missing {k}: expected {v}" for k, v in expected.items() if k not in actual]
    out += [f"{name} extra {k}: {v}" for k, v in actual.items() if k not in expected]
    out += [
        f"{name} {k}: expected {v}, got {actual[k]}"
        for k, v in expected.items()
        if k in actual and actual[k] != v
    ]
    return out


# Pre-existing gaps of core / the simulator (not of the marts), found by this test on 2026-12-13 and
# reported in the S11 PR: allowed only in exactly these shapes, counted, and printed.
#  * snapshot_rollback: a planted Heron status rollback (docs/05 §4.7: charged, then authorized). The
#    harness streams the final OLTP row only, so core never sees `charged` and reports the file line
#    `missing_internal`; real CDC carries both versions. Allowed only for keys the answers mark so.
#  * snapshot_downgrade: same cause. With one (final) attempt version core's authorized_at equals the
#    capture time, so the "capture > 48 h after authorize" condition of fee_downgrade never holds and
#    a planted downgrade is labelled `fee`. The three conditions are tested on CDC history in
#    test_dbt_recon.py::test_fee_downgrade_needs_all_three_conditions.
def _known_gap(key, exp, got, file_only: set, rollbacks: set) -> str | None:
    if got is None:
        return "snapshot_rollback" if key in file_only and key in rollbacks else None
    if key[0] != "kestrel":
        return None
    e_status, e_diff, e_gross, e_break, *e_rest = exp
    g_status, g_diff, g_gross, g_break, *g_rest = got
    if e_gross != g_gross or e_rest != g_rest:
        return None
    if (
        e_status == g_status == "matched_with_diff"
        and (e_diff, g_diff) == ("fee_downgrade", "fee")
        and abs((e_break or 0) - (g_break or 0)) <= 300
    ):
        return "snapshot_downgrade"
    if (
        e_status == g_status == "matched_with_diff"
        and e_diff == g_diff
        and abs((e_break or 0) - (g_break or 0)) <= 300
    ):
        # USD rows: core brings its rounded USD fee to VND, the simulator rounds once from exact.
        return "kestrel_fee_rounding"
    return None


def _view_cells(lake) -> dict[str, dict]:
    k01 = _q(
        "SELECT due_date, connector, event_type, sum(matched_count), sum(due_count), sum(matched_vnd), "
        f"sum(due_vnd) FROM {_t(lake, 'kpi_recon_01')} GROUP BY 1, 2, 3"
    )
    k02 = _q(f"SELECT connector, break_kind, amount_vnd FROM {_t(lake, 'kpi_recon_02')}")
    k03 = _q(f"SELECT connector, age_band, break_count, amount_vnd FROM {_t(lake, 'kpi_recon_03')}")
    k04 = _q(
        f"SELECT report_day, connector, break_kind, break_count, amount_vnd FROM {_t(lake, 'kpi_recon_04')}"
    )
    return {
        "recon_01": {tuple(r[:3]): tuple(r[3:]) for r in k01},
        "recon_02": {(r[0], r[1]): r[2] for r in k02 if r[2] is not None},
        "recon_03": {(r[0], r[1]): (r[2], r[3]) for r in k03},
        "recon_04": {tuple(r[:3]): (r[3], r[4]) for r in k04},
    }


def _check_kpi_05(lake, expected: dict, connectors: set) -> list[str]:
    rows = _q(
        "SELECT month, connector, COALESCE(card_network, ''), matched_count, avg_days, p90_days, "
        f"avg_commit_days, late_rate FROM {_t(lake, 'kpi_recon_05')}"
    )
    got = {(r[0], r[1], r[2]): r[3:] for r in rows if r[1] in connectors}
    errors = []
    for key, (n, avg, days, commit, late) in expected.items():
        if key[1] not in connectors:
            continue
        row = got.pop(key, None)
        if row is None:
            errors.append(f"kpi_recon_05 missing {key}")
            continue
        g_n, g_avg, g_p90, g_commit, g_late = row
        # approx_percentile: any value between the two nearest ranks around 0.9
        lo, hi = (
            days[max(0, -(-9 * len(days) // 10) - 1)],
            days[min(len(days) - 1, 9 * len(days) // 10)],
        )
        if (g_n, round(g_avg, 6), round(g_commit, 6), round(g_late, 9)) != (
            n,
            round(avg, 6),
            round(commit, 6),
            round(late, 9),
        ) or not lo <= g_p90 <= hi:
            errors.append(
                f"kpi_recon_05 {key}: expected {(n, avg, (lo, hi), commit, late)}, got {row}"
            )
    errors += [f"kpi_recon_05 extra {k}" for k in got]
    return errors


def _only(cells: dict[str, dict], connectors: set) -> dict[str, dict]:
    pos = {"recon_01": 1, "recon_02": 0, "recon_03": 0, "recon_04": 1}
    return {
        name: {k: v for k, v in c.items() if k[pos[name]] in connectors}
        for name, c in cells.items()
    }


def _check_against_answers(
    lake, answers_dir: Path, landing_dir: Path, as_of: date
) -> dict[str, int]:
    """Facts by key and KPI cells against the independent answers. Returns the known-gap counts."""
    rates = load_rates(landing_dir)
    settle = answers_dir / "settle"
    events = expected_events(settle, as_of, rates)
    lines = expected_file_lines(settle, as_of, rates)
    errors: list[str] = []
    gaps: dict[str, int] = {}

    actual = _event_rows(lake)
    file_only = {
        tuple(r)
        for r in _q(
            "SELECT connector, event_type, external_ref "
            f"FROM {_t(lake, 'fct_recon_file_line')} WHERE status = 'missing_internal'"
        )
    }
    rollbacks = rollback_settled_refs(answers_dir)
    clean_events, gap_keys = [], set()
    for e in events:
        key = (e.connector, e.event_type, e.external_ref)
        exp = (
            e.status,
            e.diff_type,
            e.gross_vnd,
            e.break_vnd if e.is_open_break else None,
            e.due_date,
            e.settlement_date if e.status in ("matched", "matched_with_diff") else None,
            e.card_network or None,
        )
        got = actual.get(key)
        if got is not None and tuple(got) == exp:
            clean_events.append(e)
            continue
        gap = _known_gap(key, exp, None if got is None else tuple(got), file_only, rollbacks)
        if gap is None:
            errors.append(f"fct_recon_event {key}: expected {exp}, got {got}")
        else:
            gaps[gap] = gaps.get(gap, 0) + 1
            gap_keys.add(key)
    expected_keys = {(e.connector, e.event_type, e.external_ref) for e in events}
    errors += [
        f"fct_recon_event extra {k}: {v}" for k, v in actual.items() if k not in expected_keys
    ]

    # A snapshot_rollback event is a missing_internal line on the file side, as core reports it.
    by_key = {(e.connector, e.event_type, e.external_ref): e for e in events}
    for key in gap_keys:
        if key in file_only:
            e = by_key[key]
            lines.append(
                ExpectedLine(
                    e.connector,
                    e.event_type,
                    e.external_ref,
                    "",
                    "missing_internal",
                    e.settlement_date,
                    e.settlement_date,
                    e.gross_vnd,
                )
            )
    file_rows = _q(
        "SELECT connector, status, event_type, external_ref, count(*) "
        f"FROM {_t(lake, 'fct_recon_file_line')} WHERE status <> 'matched' GROUP BY 1, 2, 3, 4"
    )
    exp_lines: dict[tuple, int] = {}
    for ln in lines:
        k = (ln.connector, ln.status, ln.event_type, ln.external_ref)
        exp_lines[k] = exp_lines.get(k, 0) + 1
    errors += _diff("fct_recon_file_line", exp_lines, {tuple(r[:4]): r[4] for r in file_rows})

    # KPI cells: against the answers for ibis and heron, and for every connector against the same
    # formulas recomputed in Python from the fact rows. Kestrel facts are checked key by key above;
    # its snapshot_downgrade / rounding gaps shift KPI-02..04 cells, so its cells use the facts.
    strict = {"ibis", "heron"}
    answer_lines = [ln for ln in lines if ln.connector in strict]
    k = expected_kpis(
        [
            e
            for e in events
            if e.connector in strict and (e.connector, e.event_type, e.external_ref) not in gap_keys
        ],
        answer_lines,
        as_of,
    )
    views = _view_cells(lake)
    for name in ("recon_01", "recon_02", "recon_03", "recon_04"):
        exp = {
            kk: v
            for kk, v in k[name].items()
            if not (name == "recon_02" and v == 0 and kk not in views[name])
        }
        errors += _diff(f"kpi_{name} vs answers", exp, _only(views, strict)[name])
    errors += _check_kpi_05(lake, k["recon_05"], strict)

    fact_events, fact_lines = _fact_as_expected(lake)
    f = expected_kpis(fact_events, fact_lines, as_of)
    for name in ("recon_01", "recon_02", "recon_03", "recon_04"):
        exp = {
            kk: v
            for kk, v in f[name].items()
            if not (name == "recon_02" and v == 0 and kk not in views[name])
        }
        errors += _diff(f"kpi_{name} vs facts", exp, views[name])
    errors += _check_kpi_05(lake, f["recon_05"], {"ibis", "heron", "kestrel"})

    print(f"known pre-existing gaps (not mart defects): {gaps}")
    assert not errors, f"{len(errors)} mismatches, first 20:\n" + "\n".join(errors[:20])
    return gaps


def _fact_as_expected(lake):
    """The fact rows as ExpectedEvent / ExpectedLine, to recompute the KPI formulas in Python."""
    ev = [
        ExpectedEvent(
            r[0], r[1], r[2], r[3] or "", r[4], r[5], r[6], r[7], r[8], r[9], r[10], r[11], r[12]
        )
        for r in _q(
            "SELECT connector, event_type, external_ref, card_network, currency, event_date_vn, due_date, "
            "settlement_date, status, diff_type, gross_vnd, amount_diff_abs_vnd, fee_diff_abs_vnd "
            f"FROM {_t(lake, 'fct_recon_event')}"
        )
    ]
    ln = [
        ExpectedLine(r[0], r[1], r[2], r[3], r[4], r[5], r[6], r[7])
        for r in _q(
            "SELECT connector, event_type, external_ref, file_name, status, settlement_date, delivered_date_vn, "
            f"gross_vnd FROM {_t(lake, 'fct_recon_file_line')} WHERE status <> 'matched'"
        )
    ]
    return ev, ln


def test_recon_marts_end_to_end(e2e_world, tmp_path: Path, monkeypatch) -> None:  # noqa: F811
    monkeypatch.setattr(fee_answers, "_WINDOW_FROM", _WORLD_FROM)
    monkeypatch.setattr(fee_answers, "_WINDOW_TO", _WORLD_TO)
    dsn, producer, sink, lake = e2e_world
    answers_dir = _load_world(dsn, producer, sink, lake, tmp_path, source3=True)
    landing_dir = tmp_path / "landing"

    # refund, captures and dispute feed money_event: stream them too, then rebuild core.
    counts = stream_money_tables(dsn, producer)
    for table, count in counts.items():
        sink.wait_commit(table, count, timeout_s=1800)
    lake_resource = LakeResource(
        trino_url=SETTINGS.trino_url,
        kafka_bootstrap=SETTINGS.kafka_bootstrap,
        topic_prefix=sink.topic_prefix,
        sink_connector=sink.name,
        schema_prefix=lake.prefix,
        landing_dir=str(landing_dir),
        lakekeeper_url=SETTINGS.lakekeeper_url,
        warehouse=SETTINGS.warehouse,
    )
    with DagsterInstance.ephemeral() as instance:
        assert materialize(
            [lake_dbt], resources={"lake": lake_resource, "dbt": dbt_resource()}, instance=instance
        ).success
    target = tmp_path / "dbt_target"

    # 1. A D3 line before its late delivery is an open break aged against the report date.
    event_type, ref, contract_due, late_day = _d3_key(answers_dir)
    as_of_1 = contract_due + timedelta(days=1)
    assert as_of_1 < late_day
    _recon_and_marts(lake, target, as_of_1)
    row = _q(
        f"SELECT status, is_open_break, age_days, due_date FROM {_t(lake, 'fct_recon_event')} "
        f"WHERE connector = 'ibis' AND event_type = '{event_type}' AND external_ref = '{ref}'"
    )
    assert row == [("missing_in_file", True, 1, contract_due)], row
    n_core = _q(f"SELECT count(*) FROM {_t(lake, 'recon_internal', 'core')}")[0][0]
    assert _q(f"SELECT count(*) FROM {_t(lake, 'fct_recon_event')}")[0][0] == n_core

    # 2. Five days later every open break ages with the report date, also keys core left untouched.
    as_of_2 = as_of_1 + timedelta(days=5)
    _recon_and_marts(lake, target, as_of_2)
    bad = _q(
        f"SELECT count(*) FROM {_t(lake, 'fct_recon_event')} WHERE is_open_break "
        f"AND age_days <> date_diff('day', due_date, DATE '{as_of_2}')"
    )[0][0]
    assert bad == 0
    stale = _q(
        f"SELECT count(*) FROM {_t(lake, 'fct_recon_event')} WHERE is_open_break "
        f"AND last_evaluated_on < report_date"
    )[0][0]
    assert stale > 0, (
        "no open break kept an older last_evaluated_on: the case this guards did not occur"
    )

    # 3. At the last delivery: idempotent, and equal to the independent answers.
    as_of_3 = last_delivery_vn(answers_dir)
    _recon_and_marts(lake, target, as_of_3)
    first = _snapshot(lake)
    _build_marts(lake, target, as_of_3)
    assert _snapshot(lake) == first
    row = _q(
        f"SELECT status FROM {_t(lake, 'fct_recon_event')} "
        f"WHERE connector = 'ibis' AND event_type = '{event_type}' AND external_ref = '{ref}'"
    )
    assert row in ([("matched",)], [("matched_with_diff",)]), row
    gaps = _check_against_answers(lake, answers_dir, landing_dir, as_of_3)
    # The known gaps must stay what they are: a new kind of gap fails above, and Ibis has none.
    assert set(gaps) <= {"kestrel_fee_rounding", "snapshot_downgrade", "snapshot_rollback"}, gaps


def test_fct_recon_event_opposite_signs_and_missing_cross_currency_fx_rate(
    tmp_path: Path,
) -> None:
    lake = LakeFixture(new_run_id())
    lake.create_namespaces()
    target = tmp_path / "dbt_target"
    try:
        core_ns = lake.namespaces[2]
        for ddl in (
            f"CREATE TABLE iceberg.{core_ns}.recon_internal ("
            "connector varchar, event_type varchar, external_ref varchar, parent_ref varchar, "
            "event_date_vn date, due_date date, gross_minor bigint, expected_fee_minor bigint, "
            "file_gross_minor bigint, file_fee_minor bigint, status varchar, diff_type varchar, "
            "as_of date)",
            f"CREATE TABLE iceberg.{core_ns}.money_event ("
            "connector varchar, event_type varchar, external_ref varchar, merchant_id varchar, "
            "card_network varchar, currency varchar)",
            f"CREATE TABLE iceberg.{core_ns}.recon_file_line ("
            "file_name varchar, line_no integer, connector varchar, event_type varchar, "
            "external_ref varchar, settlement_date date, status varchar, as_of date)",
            f"CREATE TABLE iceberg.{core_ns}.settlement_line ("
            "file_name varchar, line_no integer, currency varchar, fee_currency varchar, "
            "fx_rate decimal(18, 8))",
            f"CREATE TABLE iceberg.{core_ns}.fx_rate ("
            "rate_date date, base_currency varchar, quote_currency varchar, rate decimal(18, 4))",
        ):
            trino.execute(ddl, SETTINGS.trino_url)

        trino.execute(
            f"INSERT INTO iceberg.{core_ns}.fx_rate VALUES "
            "(DATE '2026-04-01', 'USD', 'VND', DECIMAL '25000.0000')",
            SETTINGS.trino_url,
        )
        trino.execute(
            f"INSERT INTO iceberg.{core_ns}.recon_internal VALUES "
            "('ibis', 'refund', 'rf_sign', 'tx_1', DATE '2026-04-01', DATE '2026-04-06', "
            "-100000, 0, 100000, 0, 'matched_with_diff', 'amount', DATE '2026-04-10'), "
            "('ibis', 'settled', 'tx_fee_sign', 'tx_fee_sign', DATE '2026-04-01', "
            "DATE '2026-04-06', 100000, 3000, 100000, -3000, 'matched_with_diff', 'fee', "
            "DATE '2026-04-10')",
            SETTINGS.trino_url,
        )
        trino.execute(
            f"INSERT INTO iceberg.{core_ns}.money_event VALUES "
            "('ibis', 'refund', 'rf_sign', 'm_1', 'Visa', 'VND'), "
            "('ibis', 'settled', 'tx_fee_sign', 'm_1', 'Visa', 'VND')",
            SETTINGS.trino_url,
        )
        trino.execute(
            f"INSERT INTO iceberg.{core_ns}.recon_file_line VALUES "
            "('f1.csv', 1, 'ibis', 'refund', 'rf_sign', DATE '2026-04-02', 'matched', DATE '2026-04-10'), "
            "('f1.csv', 2, 'ibis', 'settled', 'tx_fee_sign', DATE '2026-04-02', 'matched', DATE '2026-04-10')",
            SETTINGS.trino_url,
        )
        trino.execute(
            f"INSERT INTO iceberg.{core_ns}.settlement_line VALUES "
            "('f1.csv', 1, 'VND', 'VND', NULL), "
            "('f1.csv', 2, 'VND', 'VND', NULL)",
            SETTINGS.trino_url,
        )

        _dbt(
            lake,
            target,
            "build",
            "--select",
            "fct_recon_event",
            variables={"as_of": "2026-04-10", "ci_guards": True},
        )
        rows = dict(
            (
                r[0],
                r[1:],
            )
            for r in _q(
                "SELECT external_ref, amount_diff_abs_vnd, fee_diff_abs_vnd, break_vnd "
                f"FROM {_t(lake, 'fct_recon_event')}"
            )
        )
        assert rows["rf_sign"] == (200000, 0, 200000), rows["rf_sign"]
        assert rows["tx_fee_sign"] == (0, 6000, 6000), rows["tx_fee_sign"]

        # Cross-currency matched line without file_fx_rate: break_vnd must stay NULL and fail not_null.
        trino.execute(
            f"INSERT INTO iceberg.{core_ns}.recon_internal VALUES "
            "('kestrel', 'settled', 'tx_missing_fx', 'tx_missing_fx', DATE '2026-04-01', "
            "DATE '2026-04-06', 1000, 30, 1000, 7000, 'matched_with_diff', 'fee', DATE '2026-04-10')",
            SETTINGS.trino_url,
        )
        trino.execute(
            f"INSERT INTO iceberg.{core_ns}.money_event VALUES "
            "('kestrel', 'settled', 'tx_missing_fx', 'm_1', 'Visa', 'USD')",
            SETTINGS.trino_url,
        )
        trino.execute(
            f"INSERT INTO iceberg.{core_ns}.recon_file_line VALUES "
            "('k1.csv', 1, 'kestrel', 'settled', 'tx_missing_fx', DATE '2026-04-02', 'matched', DATE '2026-04-10')",
            SETTINGS.trino_url,
        )
        trino.execute(
            f"INSERT INTO iceberg.{core_ns}.settlement_line VALUES "
            "('k1.csv', 1, 'USD', 'VND', NULL)",
            SETTINGS.trino_url,
        )

        _dbt(
            lake,
            target,
            "run",
            "--select",
            "fct_recon_event",
            variables={"as_of": "2026-04-10"},
        )
        missing_fx_row = _q(
            f"SELECT fee_diff_abs_vnd, break_vnd FROM {_t(lake, 'fct_recon_event')} "
            "WHERE external_ref = 'tx_missing_fx'"
        )
        assert missing_fx_row == [(None, None)], missing_fx_row

        test_out = _dbt(
            lake,
            target,
            "test",
            "--select",
            "fct_recon_event",
            variables={"as_of": "2026-04-10", "ci_guards": True},
            check=False,
        )
        assert "not_null_fct_recon_event_break_vnd" in test_out and "FAIL 1" in test_out, test_out
    finally:
        lake.drop_namespaces()
