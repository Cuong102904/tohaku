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
from support.recon_expected import (
    expected_events,
    expected_file_lines,
    expected_kpis,
    last_delivery_vn,
    load_rates,
)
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


def _check_against_answers(lake, answers_dir: Path, landing_dir: Path, as_of: date) -> None:
    rates = load_rates(landing_dir)
    settle = answers_dir / "settle"
    events = expected_events(settle, as_of, rates)
    lines = expected_file_lines(settle, as_of, rates)
    errors: list[str] = []

    actual = _event_rows(lake)
    expected = {
        (e.connector, e.event_type, e.external_ref): (
            e.status,
            e.diff_type,
            e.gross_vnd,
            e.break_vnd if e.is_open_break else None,
            e.due_date,
            e.settlement_date if e.status in ("matched", "matched_with_diff") else None,
            e.card_network or None,
        )
        for e in events
    }
    errors += _diff("fct_recon_event", expected, actual)

    file_rows = _q(
        "SELECT connector, status, event_type, external_ref, count(*), sum(gross_vnd) "
        f"FROM {_t(lake, 'fct_recon_file_line')} WHERE status <> 'matched' GROUP BY 1, 2, 3, 4"
    )
    exp_lines: dict[tuple, list[int]] = {}
    for ln in lines:
        cell = exp_lines.setdefault(
            (ln.connector, ln.status, ln.event_type, ln.external_ref), [0, 0]
        )
        cell[0] += 1
        cell[1] += ln.gross_vnd
    errors += _diff(
        "fct_recon_file_line",
        {k: tuple(v) for k, v in exp_lines.items()},
        {tuple(r[:4]): (r[4], r[5]) for r in file_rows},
    )

    k = expected_kpis(events, lines, as_of)
    k01 = _q(
        "SELECT due_date, connector, event_type, sum(matched_count), sum(due_count), sum(matched_vnd), "
        f"sum(due_vnd) FROM {_t(lake, 'kpi_recon_01')} GROUP BY 1, 2, 3"
    )
    errors += _diff("kpi_recon_01", k["recon_01"], {tuple(r[:3]): tuple(r[3:]) for r in k01})
    k02 = _q(f"SELECT connector, break_kind, amount_vnd FROM {_t(lake, 'kpi_recon_02')}")
    errors += _diff(
        "kpi_recon_02",
        {kk: v for kk, v in k["recon_02"].items()},
        {(r[0], r[1]): r[2] for r in k02},
    )
    k03 = _q(f"SELECT connector, age_band, break_count, amount_vnd FROM {_t(lake, 'kpi_recon_03')}")
    errors += _diff("kpi_recon_03", k["recon_03"], {(r[0], r[1]): (r[2], r[3]) for r in k03})
    k04 = _q(
        f"SELECT report_day, connector, break_kind, break_count, amount_vnd FROM {_t(lake, 'kpi_recon_04')}"
    )
    errors += _diff("kpi_recon_04", k["recon_04"], {tuple(r[:3]): (r[3], r[4]) for r in k04})

    k05 = _q(
        "SELECT month, connector, COALESCE(card_network, ''), matched_count, avg_days, p90_days, "
        f"avg_commit_days, late_rate FROM {_t(lake, 'kpi_recon_05')}"
    )
    got05 = {(r[0], r[1], r[2]): r[3:] for r in k05}
    for key, (n, avg, days, commit, late) in k["recon_05"].items():
        row = got05.get(key)
        if row is None:
            errors.append(f"kpi_recon_05 missing {key}")
            continue
        g_n, g_avg, g_p90, g_commit, g_late = row
        p90_lo, p90_hi = (
            days[max(0, int(0.9 * len(days)) - 1)],
            days[min(len(days) - 1, int(0.9 * len(days)))],
        )
        if (
            g_n != n
            or abs(g_avg - avg) > 1e-6
            or abs(g_commit - commit) > 1e-6
            or abs(g_late - late) > 1e-9
            or not (p90_lo - 1 <= g_p90 <= p90_hi + 1)
        ):
            errors.append(f"kpi_recon_05 {key}: expected {(n, avg, commit, late)}, got {row}")
    if len(got05) != len(k["recon_05"]):
        errors.append(f"kpi_recon_05 has {len(got05)} cells, expected {len(k['recon_05'])}")

    assert not errors, f"{len(errors)} mismatches, first 20:\n" + "\n".join(errors[:20])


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
    _check_against_answers(lake, answers_dir, landing_dir, as_of_3)
