"""S9a acceptance against the simulator's independent answers (plan 2026-12-08-fee-margin, task 6.3).

Same world as the recon end-to-end test: ``tohaku-sim backfill`` and ``settle`` write OLTP rows,
landing files and the answers; the pipeline loads them, builds recon and then the fee marts at a
date when every file is delivered. ``fee_cost`` grouped per VN day x merchant x network x currency
must equal ``fee_expected.csv`` exactly (GMV, tariff cost, file cost, attempts in file), and
``fee_variance`` must hold exactly the planted fee gaps above the threshold of ``recon_breaks.csv``.
"""

from __future__ import annotations

import csv
import subprocess
from pathlib import Path

import psycopg2
import pytest
from dagster import DagsterInstance, RunRequest, build_sensor_context, materialize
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


def _load_world(dsn, producer, sink, lake, tmp_path: Path, *, source3: bool = False) -> Path:
    """Backfill + settle, stream the CDC tables, ingest landing files, build core.

    ``source3`` adds the S8 reference files (``tohaku-sim reference``) and the merchant_account
    stream, which the S8 data-quality test (plan task 0.2) needs on top of the S9a world.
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
            "--dsn",
            dsn,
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
        n_mca, _ = _stream_oltp_table(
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


def _read_csv(path: Path) -> list[dict[str, str]]:
    with open(path, newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def test_fee_marts_match_simulator_answers(e2e_world, tmp_path: Path) -> None:  # noqa: F811
    dsn, producer, sink, lake = e2e_world
    answers_dir = _load_world(dsn, producer, sink, lake, tmp_path)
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

    # fee_cost per day x merchant x network x currency == fee_expected.csv (exact).
    expected = {
        (r["date_vn"], r["merchant_id"], r["card_network"], r["currency"]): (
            int(r["gmv_minor"]),
            int(r["expected_cost_minor"]),
            int(r["file_cost_minor"]),
            int(r["file_attempts"]),
        )
        for r in _read_csv(answers_dir / "settle" / "ibis" / "fee_expected.csv")
    }
    assert expected, "fee_expected.csv must not be empty"
    actual = {
        (str(day), merchant, network, currency): (gmv, exp_cost, file_cost, n_file)
        for day, merchant, network, currency, gmv, exp_cost, file_cost, n_file in trino.query(
            "SELECT event_date_vn, merchant_id, card_network, currency, sum(gross_minor), "
            "sum(expected_cost_minor), coalesce(sum(file_cost_minor), 0), count(file_cost_minor) "
            f"FROM {qualified('marts', 'fee_cost', lake.prefix)} WHERE connector = 'ibis' "
            "GROUP BY 1, 2, 3, 4",
            SETTINGS.trino_url,
        )
    }
    only_expected = sorted(set(expected) - set(actual))
    only_actual = sorted(set(actual) - set(expected))
    assert not only_expected and not only_actual, (only_expected[:5], only_actual[:5])
    diffs = [(k, expected[k], actual[k]) for k in sorted(expected) if expected[k] != actual[k]]
    assert not diffs, f"{len(diffs)} groups differ, first: {diffs[:5]}"

    # Every Ibis capture is priced, so nothing may be flagged missing_tariff or no_cost_source.
    statuses = dict(
        trino.query(
            f"SELECT cost_status, count(*) FROM {qualified('marts', 'fee_cost', lake.prefix)} "
            "WHERE connector = 'ibis' GROUP BY 1",
            SETTINGS.trino_url,
        )
    )
    assert set(statuses) <= {"actual", "estimated_missing_in_file"}, statuses

    # fee_variance == planted fee gaps above the threshold (recon_breaks.csv), per capture.
    planted = {
        r["connector_transaction_id"]: int(r["file_fee_minor"]) - int(r["expected_fee_minor"])
        for r in _read_csv(answers_dir / "settle" / "ibis" / "recon_breaks.csv")
        if r["event_type"] == "settled"  # connector cost is charged on settled events only
        and r["file_fee_minor"]
        and r["expected_fee_minor"]
        and abs(int(r["file_fee_minor"]) - int(r["expected_fee_minor"])) > _THRESHOLD
    }
    assert planted, "the simulator must plant at least one fee gap"
    variance = dict(
        trino.query(
            f"SELECT connector_transaction_id, variance_minor "
            f"FROM {qualified('marts', 'fee_variance', lake.prefix)}",
            SETTINGS.trino_url,
        )
    )
    assert variance == planted
