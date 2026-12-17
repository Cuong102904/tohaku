"""S9 acceptance against the simulator's independent answers (specs 2026-12-08 & 2026-12-17).

Same world as the recon end-to-end test: ``tohaku-sim backfill`` and ``settle`` write OLTP rows,
landing files and answers; the pipeline loads them, builds recon and then the fee marts at
``_AS_OF_FINAL`` when every file is delivered. Verifies ``fee_cost``, ``fee_revenue``, and
``fee_margin_daily`` across ``ibis``, ``kestrel``, and ``heron`` against ``fee_expected.csv``,
``fee_variance`` against ``recon_breaks.csv`` (``fee_diff`` / ``fee_downgrade``, excluding
``is_test`` and ``fx_diff``), D5 coverage for ``merchant_1720000002``, and two-run idempotency
for all 4 ``fee_*`` tables.
"""

from __future__ import annotations

import csv
import gzip
import subprocess
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path

import psycopg2
import pytest
from dagster import DagsterInstance, RunRequest, build_sensor_context, materialize
from support.recon_expected import rollback_settled_refs
from test_dbt_recon import _dbt

# The world setup is shared with the recon end-to-end test (same simulator run, same streaming).
from test_recon_ibis_e2e import (  # noqa: F401  (e2e_world is a pytest fixture)
    _AS_OF_FINAL,
    _WINDOW_FROM,
    _WINDOW_TO,
    SETTINGS,
    _dbt_recon_build,
    _simulator_cmd,
    _stream_oltp_table,
    e2e_world,
)

from tohaku_lake import trino
from tohaku_lake.assets_dbt import dbt_resource, lake_dbt
from tohaku_lake.assets_landing import landing_ingest, landing_sensor
from tohaku_lake.resources import LakeResource
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

# Cache of the real VCB rates and the MCC list (gitignored); the simulator fetches what is missing.
_SIM_CACHE_DIR = Path(__file__).resolve().parents[5] / ".data" / "vendor"
_THRESHOLD = 1  # default var fee_variance_threshold_minor
_CONNECTORS = ("ibis", "kestrel", "heron")
_VN_TZ = timezone(timedelta(hours=7))
_D5_MERCHANT = "merchant_1720000002"


def _load_world(
    dsn,
    producer,
    sink,
    lake,
    tmp_path: Path,
    *,
    source3: bool = False,
    captures: bool = True,
) -> Path:
    """Backfill + settle, stream the CDC tables, ingest landing files, build core.

    ``source3`` adds the S8 reference files (``tohaku-sim reference``) and the merchant_account
    stream. ``captures`` streams ``captures`` monotonically alongside ``payment_attempt`` so
    ``manual_multiple`` captures align with ``fee_expected.csv``.
    """
    answers_dir = tmp_path / "answers"
    landing_dir = tmp_path / "landing"
    sim = _simulator_cmd()
    subprocess.run(
        [
            *sim,
            "backfill",
            "--dsn",
            dsn,
            "--truncate",
            "--from",
            _WINDOW_FROM,
            "--to",
            _WINDOW_TO,
            "--answers-dir",
            str(answers_dir),
        ],
        check=True,
    )
    subprocess.run(
        [
            *sim,
            "settle",
            "--truncate",
            "--all-deliveries",
            "--landing-dir",
            str(landing_dir),
            "--answers-dir",
            str(answers_dir),
        ],
        check=True,
    )
    if source3:
        subprocess.run(
            [
                *sim,
                "reference",
                "--dsn",
                dsn,
                "--landing-dir",
                str(landing_dir),
                "--cache-dir",
                str(_SIM_CACHE_DIR),
                "--answers-dir",
                str(answers_dir),
            ],
            check=True,
        )
    with psycopg2.connect(dsn) as conn:
        n_intent, lsn = _stream_oltp_table(
            conn,
            producer,
            "payment_intent",
            ("payment_id", "merchant_id"),
            "modified_at, payment_id, merchant_id",
            start_lsn=0,
        )
        n_attempt, lsn = _stream_oltp_table(
            conn,
            producer,
            "payment_attempt",
            ("attempt_id", "merchant_id"),
            "modified_at, attempt_id, merchant_id",
            start_lsn=lsn,
        )
        n_captures = 0
        if captures:
            n_captures, lsn = _stream_oltp_table(
                conn,
                producer,
                "captures",
                ("capture_id",),
                "modified_at, capture_id",
                start_lsn=lsn,
            )
        n_mca, lsn = _stream_oltp_table(
            conn,
            producer,
            "merchant_connector_account",
            ("merchant_connector_id",),
            "modified_at, merchant_connector_id",
            start_lsn=lsn,
        )
        n_merchant = 0
        if source3:
            n_merchant, _ = _stream_oltp_table(
                conn,
                producer,
                "merchant_account",
                ("merchant_id",),
                "modified_at, merchant_id",
                start_lsn=lsn + 1_000_000,
            )
    if source3:
        assert n_merchant > 0, "the simulator must have written merchant_account rows"
        sink.wait_commit("merchant_account", n_merchant, timeout_s=600)
    sink.wait_commit("payment_intent", n_intent, timeout_s=600)
    sink.wait_commit("payment_attempt", n_attempt, timeout_s=600)
    if n_captures > 0:
        sink.wait_commit("captures", n_captures, timeout_s=600)
    sink.wait_commit("merchant_connector_account", n_mca, timeout_s=600)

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
        req = landing_sensor(build_sensor_context(resources={"lake": lake_resource}))
        assert isinstance(req, RunRequest), req
        assert materialize(
            [landing_ingest], resources={"lake": lake_resource}, instance=instance
        ).success
        assert materialize(
            [lake_dbt], resources={"lake": lake_resource, "dbt": dbt_resource()}, instance=instance
        ).success
    return answers_dir


_DQ_MODELS = ("fx_rate", "mcc", "merchant_profile", "merchant_pricing", "assert_source3_dq")


def _count(lake, namespace: str, table: str, where: str = "") -> int:
    return trino.query(
        f"SELECT count(*) FROM {qualified(namespace, table, lake.prefix)} {where}",
        SETTINGS.trino_url,
    )[0][0]


def check_source3_data_quality(lake, target: Path) -> None:
    """S8 source-3 data quality on the loaded world (plan 2026-12-08-fee-margin, task 0.2).

    ``dbt test`` runs the S8 schema tests and ``assert_source3_dq`` with the production guards on
    (``ci_guards: true``): the check S9 relies on for its reference data (merchant_profile for the
    is_test exclusion, merchant_pricing for fee_revenue in S9b). Mutates core.mcc: call it last.
    """
    for namespace, table in (
        ("core", "fx_rate"),
        ("core", "mcc"),
        ("core", "merchant_profile"),
        ("core", "merchant_pricing"),
        ("core", "stg_merchant_account"),
    ):
        assert _count(lake, namespace, table) > 0, f"{namespace}.{table} is empty"
    assert _count(lake, "core", "stg_payment_attempt", "WHERE status = 'charged'") > 0

    _dbt(lake, target, "seed")  # pricing_exceptions is a seed, not part of the lake_dbt selection
    out = _dbt(lake, target, "test", "--select", *_DQ_MODELS, variables={"ci_guards": True})
    assert "ERROR=0" in out and "assert_source3_dq" in out, out[-2000:]

    # Negative control: the guard is not vacuous. A malformed MCC must make it fail.
    trino.execute(
        f"INSERT INTO {qualified('core', 'mcc', lake.prefix)} "
        "SELECT 'ab', 'bad', 'other', 'real', current_timestamp",
        SETTINGS.trino_url,
    )
    bad = _dbt(
        lake,
        target,
        "test",
        "--select",
        "assert_source3_dq",
        variables={"ci_guards": True},
        check=False,
    )
    assert "ERROR" in bad and "assert_source3_dq" in bad, bad[-2000:]


def _read_csv(path: Path) -> list[dict[str, str]]:
    with open(path, newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def _load_is_test_ranges(landing_dir: Path) -> dict[str, list[tuple[date, date | None, bool]]]:
    files = sorted((landing_dir / "reference" / "merchant_profile").glob("merchant_profile_*.csv"))
    assert files, f"no merchant_profile CSV under {landing_dir}"
    ranges: dict[str, list[tuple[date, date | None, bool]]] = defaultdict(list)
    for row in _read_csv(files[-1]):
        eff_from = date.fromisoformat(row["effective_from"])
        eff_to = date.fromisoformat(row["effective_to"]) if row["effective_to"] else None
        ranges[row["merchant_id"]].append((eff_from, eff_to, row["is_test"].lower() == "true"))
    return ranges


def _is_test_merchant(
    ranges: dict[str, list[tuple[date, date | None, bool]]], merchant_id: str, on: date
) -> bool:
    for eff_from, eff_to, is_test in ranges.get(merchant_id, ()):
        if eff_from <= on and (eff_to is None or on < eff_to):
            return is_test
    return False


def _ledger_settled_index(
    answers_dir: Path,
    profile_ranges: dict[str, list[tuple[date, date | None, bool]]],
    rollback_refs: set[tuple[str, str, str]],
) -> tuple[dict[tuple[str, str], tuple[str, date]], dict[tuple[str, str, str, str, str], int]]:
    """Return settled key -> (merchant_id, vn_date) and rollback GMV per daily group."""
    settled_meta: dict[tuple[str, str], tuple[str, date]] = {}
    rollback_gmv: dict[tuple[str, str, str, str, str], int] = defaultdict(int)
    for path in sorted((answers_dir / "money_events").glob("*.csv.gz")):
        with gzip.open(path, "rt", encoding="utf-8", newline="") as handle:
            for row in csv.DictReader(handle):
                if row["event_type"] != "settled":
                    continue
                vn_day = (
                    datetime.strptime(row["event_at_utc"], "%Y-%m-%dT%H:%M:%S.%fZ")
                    .replace(tzinfo=UTC)
                    .astimezone(_VN_TZ)
                    .date()
                )
                key = (row["connector"], row["external_ref"])
                settled_meta[key] = (row["merchant_id"], vn_day)
                if (row["connector"], "settled", row["external_ref"]) in rollback_refs:
                    if not _is_test_merchant(profile_ranges, row["merchant_id"], vn_day):
                        grp = (
                            vn_day.isoformat(),
                            row["merchant_id"],
                            row["connector"],
                            row["card_network"],
                            row["currency"],
                        )
                        rollback_gmv[grp] += int(row["amount_minor"])
    return settled_meta, dict(rollback_gmv)


def _fee_snapshot(lake) -> dict[str, list[tuple]]:
    orders = {
        "fee_cost": "connector, connector_transaction_id",
        "fee_revenue": "connector, connector_transaction_id",
        "fee_margin_daily": "event_date_vn, merchant_id, connector, COALESCE(card_network, ''), currency",
        "fee_variance": "connector, connector_transaction_id",
    }
    return {
        tbl: trino.query(
            f"SELECT * FROM {qualified('marts', tbl, lake.prefix)} ORDER BY {order}",
            SETTINGS.trino_url,
        )
        for tbl, order in orders.items()
    }


def test_fee_marts_match_simulator_answers(e2e_world, tmp_path: Path) -> None:  # noqa: F811
    dsn, producer, sink, lake = e2e_world
    answers_dir = _load_world(dsn, producer, sink, lake, tmp_path, source3=True, captures=True)
    landing_dir = tmp_path / "landing"
    target = tmp_path / "dbt_target"

    _dbt_recon_build(lake, target, as_of=_AS_OF_FINAL)  # every file is delivered by then
    _dbt(
        lake,
        target,
        "build",
        "--select",
        "tag:fee",
        variables={"as_of": _AS_OF_FINAL, "ci_guards": True},
    )

    profile_ranges = _load_is_test_ranges(landing_dir)
    rollback_refs = rollback_settled_refs(answers_dir)
    settled_meta, rollback_gmv = _ledger_settled_index(answers_dir, profile_ranges, rollback_refs)

    # 1. fee_cost, fee_revenue, and fee_margin_daily across ibis, kestrel, and heron vs fee_expected.csv.
    expected = {
        (r["date_vn"], r["merchant_id"], r["connector"], r["card_network"], r["currency"]): (
            int(r["gmv_minor"]),
            int(r["expected_cost_minor"]),
            int(r["file_cost_minor"]),
            int(r["file_attempts"]),
            r["file_cost_currency"],
            int(r["expected_revenue_minor"]),
            int(r["expected_margin_minor"]),
        )
        for c in _CONNECTORS
        for r in _read_csv(answers_dir / "settle" / c / "fee_expected.csv")
    }
    assert expected, "fee_expected.csv must not be empty"
    assert {k[2] for k in expected} == set(_CONNECTORS)

    actual_cost = {
        (str(day), merchant, conn, network, currency): (gmv, exp_cost, file_cost, n_file, file_ccy)
        for day, merchant, conn, network, currency, gmv, exp_cost, file_cost, n_file, file_ccy in trino.query(
            "SELECT event_date_vn, merchant_id, connector, card_network, currency, "
            "sum(gross_minor), sum(expected_cost_minor), coalesce(sum(file_cost_minor), 0), "
            "count(file_cost_minor), max(file_cost_currency) "
            f"FROM {qualified('marts', 'fee_cost', lake.prefix)} "
            "GROUP BY 1, 2, 3, 4, 5",
            SETTINGS.trino_url,
        )
    }
    actual_margin = {
        (str(day), merchant, conn, network, currency): (
            gmv,
            exp_cost,
            rev_orig,
            rev_orig - exp_cost if rev_orig is not None else None,
            cov,
        )
        for day, merchant, conn, network, currency, gmv, exp_cost, rev_orig, cov in trino.query(
            "SELECT event_date_vn, merchant_id, connector, card_network, currency, "
            "gmv_orig_minor, expected_cost_orig_minor, revenue_orig_minor, margin_coverage_pct "
            f"FROM {qualified('marts', 'fee_margin_daily', lake.prefix)}",
            SETTINGS.trino_url,
        )
    }
    assert set(actual_cost) == set(actual_margin)

    # Groups untouched by Heron status_rollback (100% of ibis/kestrel and non-rollback heron) match exactly.
    non_rollback_expected = {k: v for k, v in expected.items() if k not in rollback_gmv}
    non_rollback_cost = {k: v for k, v in actual_cost.items() if k not in rollback_gmv}
    assert set(non_rollback_expected) == set(non_rollback_cost), (
        sorted(set(non_rollback_expected) - set(non_rollback_cost))[:5],
        sorted(set(non_rollback_cost) - set(non_rollback_expected))[:5],
    )
    diffs = []
    for key in sorted(non_rollback_expected):
        exp_gmv, exp_cost, exp_fcost, exp_nfile, exp_fccy, exp_rev, exp_margin = (
            non_rollback_expected[key]
        )
        act_gmv, act_cost, act_fcost, act_nfile, act_fccy = actual_cost[key]
        m_gmv, m_exp_cost, m_rev, m_margin, m_cov = actual_margin[key]
        if (act_gmv, act_cost, act_fcost, act_nfile) != (
            exp_gmv,
            exp_cost,
            exp_fcost,
            exp_nfile,
        ) or (exp_nfile > 0 and act_fccy != exp_fccy):
            diffs.append(("cost", key, non_rollback_expected[key], actual_cost[key]))
        if (m_gmv, m_exp_cost, m_rev, m_margin, m_cov) != (
            exp_gmv,
            exp_cost,
            exp_rev,
            exp_margin,
            100.0,
        ):
            diffs.append(("margin", key, non_rollback_expected[key], actual_margin[key]))
    assert not diffs, f"{len(diffs)} groups differ, first: {diffs[:5]}"

    # Rollback groups only miss the exact status_rollback GMV (test harness op='r' gap).
    for key, rb_gmv in rollback_gmv.items():
        act_gmv = actual_cost[key][0] if key in actual_cost else 0
        assert act_gmv + rb_gmv == expected[key][0], (key, act_gmv, rb_gmv, expected[key][0])

    # Every capture across ibis/kestrel/heron is priced, so nothing is missing_tariff or no_cost_source.
    statuses = dict(
        trino.query(
            f"SELECT cost_status, count(*) FROM {qualified('marts', 'fee_cost', lake.prefix)} GROUP BY 1",
            SETTINGS.trino_url,
        )
    )
    assert set(statuses) <= {"actual", "estimated_missing_in_file"}, statuses

    # Settled Kestrel USD rows have cost_orig_minor and margin_orig_minor NULL, while margin_vnd is populated.
    kestrel_usd_rows = trino.query(
        "SELECT m.cost_orig_minor, m.margin_orig_minor, m.margin_vnd "
        f"FROM {qualified('marts', 'fee_margin_daily', lake.prefix)} m "
        "WHERE m.connector = 'kestrel' AND m.currency = 'USD' AND EXISTS ("
        f"  SELECT 1 FROM {qualified('marts', 'fee_cost', lake.prefix)} c "
        "  WHERE c.connector = m.connector AND c.event_date_vn = m.event_date_vn "
        "    AND c.merchant_id = m.merchant_id AND c.card_network = m.card_network "
        "    AND c.currency = m.currency AND c.cost_status = 'actual'"
        ")",
        SETTINGS.trino_url,
    )
    assert kestrel_usd_rows, "expected settled Kestrel USD rows in fee_margin_daily"
    assert all(
        c_orig is None and m_orig is None and m_vnd is not None
        for c_orig, m_orig, m_vnd in kestrel_usd_rows
    ), kestrel_usd_rows[:5]

    # D5 merchant coverage across all connectors in fee_margin_daily.
    d5_rows = trino.query(
        "SELECT connector, min(margin_coverage_pct), max(margin_coverage_pct), count(*) "
        f"FROM {qualified('marts', 'fee_margin_daily', lake.prefix)} "
        f"WHERE merchant_id = '{_D5_MERCHANT}' GROUP BY 1",
        SETTINGS.trino_url,
    )
    assert {r[0] for r in d5_rows} == set(_CONNECTORS), d5_rows
    assert all(r[1] == 100.0 and r[2] == 100.0 for r in d5_rows), d5_rows

    # 2. fee_variance == planted fee gaps (fee_diff, fee_downgrade) excluding is_test, fx_diff, and rollbacks.
    planted: dict[tuple[str, str], int] = {}
    for conn in _CONNECTORS:
        for r in _read_csv(answers_dir / "settle" / conn / "recon_breaks.csv"):
            if (
                r["event_type"] != "settled"
                or r["break_type"] not in ("fee_diff", "fee_downgrade")
                or not r["file_fee_minor"]
                or not r["expected_fee_minor"]
            ):
                continue
            ref = r["external_ref"]
            if (conn, "settled", ref) in rollback_refs:
                continue
            merchant_id, vn_day = settled_meta[(conn, ref)]
            if _is_test_merchant(profile_ranges, merchant_id, vn_day):
                continue
            gap = int(r["file_fee_minor"]) - int(r["expected_fee_minor"])
            if abs(gap) > _THRESHOLD:
                planted[(conn, ref)] = gap
    assert planted, "the simulator must plant at least one fee gap"
    variance = {
        (conn, ref): var_minor
        for conn, ref, var_minor in trino.query(
            "SELECT connector, external_ref, variance_minor "
            f"FROM {qualified('marts', 'fee_variance', lake.prefix)}",
            SETTINGS.trino_url,
        )
    }
    assert variance == planted

    # 3. Two-run idempotency (AGENTS.md rule 7) across all 4 fee_* tables.
    snap_first = _fee_snapshot(lake)
    assert all(snap_first.values())
    _dbt(
        lake,
        target,
        "build",
        "--select",
        "tag:fee",
        variables={"as_of": _AS_OF_FINAL, "ci_guards": True},
    )
    snap_second = _fee_snapshot(lake)
    for tbl in snap_first:
        assert snap_second[tbl] == snap_first[tbl], f"{tbl} changed on second identical run"

    # Last: the negative control in the source-3 check writes a bad row into core.mcc.
    check_source3_data_quality(lake, target)
