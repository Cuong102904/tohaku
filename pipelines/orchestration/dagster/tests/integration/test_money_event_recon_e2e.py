"""Long end-to-end test of Lát A (spec 2026-12-10 Lát A §8): 9 months, every money event type.

Opt-in (``TOHAKU_RUN_LONG_E2E=1``, nightly ``lake-integration``): the backfill and the CDC fixture
stream take hours at the default volume. The PR-sized check is ``test_recon_ibis_e2e.py``.

Flow: backfill 2026-01-01 -> 2026-09-30, ``settle``, stream the money tables, ingest landing,
``lake_dbt`` + ``fraud_dbt``, then ``recon_dbt`` incrementally at each month end up to 2026-10-31
(plus 2026-05-15 and the ``unit_x100`` days), asserting against the simulator answers.
"""

from __future__ import annotations

import csv
import os
import subprocess
import time
from pathlib import Path

import pytest
from dagster import DagsterInstance, materialize
from integration.test_recon_ibis_e2e import (
    _assert_a10_breaks,
    _assert_file_events,
    _assert_matches_full_refresh,
    _assert_settlement_expected,
    _dbt_recon_build,
    _simulator_cmd,
    breaks_by_event_key,
    e2e_world,  # noqa: F401 - pytest fixture
    settle_answers,
    stream_money_tables,
)
from support.lake import LakeFixture

from tohaku_lake import trino
from tohaku_lake.assets_dbt import dbt_resource, fraud_dbt, lake_dbt
from tohaku_lake.assets_landing import landing_ingest
from tohaku_lake.resources import LakeResource
from tohaku_lake.settings import Settings
from tohaku_lake.sources import qualified

pytestmark = [
    pytest.mark.lake,
    pytest.mark.skipif(
        os.environ.get("TOHAKU_RUN_LONG_E2E") != "1",
        reason="9-month e2e; set TOHAKU_RUN_LONG_E2E=1 (nightly lake-integration)",
    ),
]

SETTINGS = Settings.from_env()
WINDOW_FROM, WINDOW_TO = "2026-01-01", "2026-09-30"
X100_DAY, X100_FIX = "2026-08-07", "2026-08-08"
AS_OFS = (
    "2026-01-31", "2026-02-28", "2026-03-31", "2026-04-30", "2026-05-15", "2026-05-31",
    "2026-06-30", "2026-07-31", X100_DAY, X100_FIX, "2026-08-31", "2026-09-30", "2026-10-31",
)  # fmt: skip


def _csv(path: Path) -> list[dict]:
    with open(path, newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def _assert_unit_x100(lake: LakeFixture, as_of: str, fixed: bool) -> None:
    rows = trino.query(
        f"SELECT ri.status, ri.diff_type, count(*) "
        f"FROM {qualified('core', 'recon_internal', lake.prefix)} ri "
        f"JOIN {qualified('core', 'settlement_line', lake.prefix)} sl "
        "ON sl.connector = ri.connector AND sl.event_type = ri.event_type "
        "AND sl.external_ref = ri.external_ref "
        f"WHERE sl.settlement_date = DATE '{X100_DAY}' AND sl.event_type <> 'payout' "
        "GROUP BY 1, 2",
        SETTINGS.trino_url,
    )
    by_status = {(r[0], r[1]): r[2] for r in rows}
    if fixed:
        assert ("matched_with_diff", "amount") not in by_status, (as_of, by_status)
    else:
        assert by_status.get(("matched_with_diff", "amount"), 0) > 0, (as_of, by_status)


def _assert_scope(lake: LakeFixture) -> None:
    sandbox = trino.query(
        f"SELECT count(*) FROM {qualified('core', 'money_event', lake.prefix)} m "
        f"JOIN {qualified('core', 'stg_payment_attempt', lake.prefix)} a "
        "ON a.merchant_id = m.merchant_id AND a.attempt_id = m.attempt_id "
        f"JOIN {qualified('core', 'stg_merchant_connector_account', lake.prefix)} mca "
        "ON mca.merchant_connector_id = a.merchant_connector_id WHERE mca.test_mode",
        SETTINGS.trino_url,
    )[0][0]
    assert sandbox == 0
    others = trino.query(
        f"SELECT count(*) FROM {qualified('core', 'recon_internal', lake.prefix)} "
        "WHERE connector <> 'ibis'",
        SETTINGS.trino_url,
    )[0][0]
    assert others == 0  # Kestrel, Heron have no tariff before Lát B


def _assert_d3_and_double_charges(lake: LakeFixture, answers_dir: Path, answers: Path) -> None:
    status = dict(
        ((r[0], r[1]), r[2])
        for r in trino.query(
            f"SELECT event_type, external_ref, status "
            f"FROM {qualified('core', 'recon_internal', lake.prefix)} WHERE connector = 'ibis'",
            SETTINGS.trino_url,
        )
    )
    d3 = [
        (r["event_type"], r["external_ref"])
        for r in _csv(answers / "scenarios.csv")
        if r["scenario"] == "D3"
    ]
    assert d3, "scenarios.csv has no D3 line"
    late_not_matched = [k for k in d3 if status.get(k) != "matched"]
    assert not late_not_matched, f"D3 lines not matched at the end: {late_not_matched[:10]}"

    pairs = _csv(answers_dir / "duplicate_charges.csv")
    settled_by_payment: dict[str, list[str]] = {}
    for payment_id, _ref, st in trino.query(
        f"SELECT payment_id, external_ref, ri.status FROM {qualified('core', 'money_event', lake.prefix)} m "
        f"JOIN {qualified('core', 'recon_internal', lake.prefix)} ri USING (connector, event_type, external_ref) "
        "WHERE m.connector = 'ibis' AND m.event_type = 'settled'",
        SETTINGS.trino_url,
    ):
        settled_by_payment.setdefault(payment_id, []).append(st)
    checked = 0
    for pair in pairs:
        for pid in (pair["payment_id"], pair["duplicate_payment_id"]):
            if pid in settled_by_payment:
                checked += 1
                assert set(settled_by_payment[pid]) == {"matched"}, (pid, settled_by_payment[pid])
    print(f"DOUBLE_CHARGE_PAYMENTS_CHECKED={checked}")


def _assert_fraud(lake: LakeFixture, answers_dir: Path) -> None:
    fraud = answers_dir / "fraud"
    expected = {
        r["report_id"]: (r["connector_transaction_id"], r["report_date"], int(r["amount"]))
        for r in _csv(fraud / "fraud_reports_expected.csv")
    }
    actual = {
        r[0]: (r[1], r[2].isoformat(), r[3])
        for r in trino.query(
            f"SELECT report_id, connector_transaction_id, report_date, amount_minor "
            f"FROM {qualified('core', 'fraud_report', lake.prefix)}",
            SETTINGS.trino_url,
        )
    }
    assert actual == expected
    landing = trino.query(
        f"SELECT file_name, status, bad_row_count FROM {qualified('raw', 'landing_file', lake.prefix)} "
        "WHERE kind = 'fraud_report'",
        SETTINGS.trino_url,
    )
    by_name: dict[str, list[tuple]] = {}
    for name, st, bad in landing:
        by_name.setdefault(name, []).append((st, bad))
    for ev in _csv(fraud / "file_events.csv"):
        rows = by_name.get(ev["file_name"], [])
        assert (ev["expected_outcome"], int(ev["quarantined_rows"])) in rows, (ev, rows)
    labels = [r for r in _csv(fraud / "fraud_labels.csv") if r["has_report"] == "true"]
    share = sum(r["has_dispute"] == "false" for r in labels) / len(labels)
    print(f"FRAUD_REPORT_NO_DISPUTE_SHARE={share:.4f} reports={len(labels)}")
    assert 0.25 <= share <= 0.35


def test_money_event_recon_nine_months(e2e_world, tmp_path: Path) -> None:  # noqa: F811
    dsn, producer, sink, lake = e2e_world
    answers_dir, landing_dir, target_dir = (
        tmp_path / "answers",
        tmp_path / "landing",
        tmp_path / "t",
    )
    sim = _simulator_cmd()
    subprocess.run(
        [*sim, "backfill", "--dsn", dsn, "--truncate", "--from", WINDOW_FROM, "--to", WINDOW_TO,
         "--answers-dir", str(answers_dir)],
        check=True,
    )  # fmt: skip
    subprocess.run(
        [*sim, "settle", "--truncate", "--all-deliveries", "--landing-dir", str(landing_dir),
         "--answers-dir", str(answers_dir)],
        check=True,
    )  # fmt: skip
    for table, count in stream_money_tables(dsn, producer).items():
        sink.wait_commit(table, count, timeout_s=7200)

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
        resources = {"lake": lake_resource, "dbt": dbt_resource()}
        assert materialize(
            [landing_ingest], resources={"lake": lake_resource}, instance=instance
        ).success
        assert materialize([lake_dbt], resources=resources, instance=instance).success
        assert materialize([fraud_dbt], resources=resources, instance=instance).success

    answers = settle_answers(answers_dir)
    breaks = breaks_by_event_key(answers)
    for as_of in AS_OFS:
        started = time.monotonic()
        out = _dbt_recon_build(lake, target_dir, as_of=as_of)
        print(f"RECON_RUN as_of={as_of} seconds={time.monotonic() - started:.0f}")
        if as_of == X100_DAY:
            assert "gross_median_within_ratio" in out and "WARN" in out
            _assert_unit_x100(lake, as_of, fixed=False)
        if as_of == X100_FIX:
            _assert_unit_x100(lake, as_of, fixed=True)
        if as_of == "2026-05-15":
            _assert_matches_full_refresh(lake, as_of=as_of)
            _assert_settlement_expected(
                lake, answers, breaks, as_of=as_of, event_types=("settled", "refund")
            )

    final = AS_OFS[-1]
    _assert_matches_full_refresh(lake, as_of=final)
    _assert_settlement_expected(lake, answers, breaks, as_of=final)
    _assert_file_events(lake, answers)
    recall, fp_rate = _assert_a10_breaks(lake, answers)
    _assert_scope(lake)
    _assert_d3_and_double_charges(lake, answers_dir, answers)
    _assert_fraud(lake, answers_dir)
    print(f"LAT_A_E2E recall={recall:.6f} fp_rate={fp_rate:.6f}")
