"""Integration tests for the S12 refund and dispute marts (spec 2026-12-15-disp-analytics, §5.2-5.3).

Hand-made world: refund and dispute versions written one by one into the events tables (the
PerfWorld helpers of test_dbt_perf.py), a merchant profile through the real landing path. Expected
values are written out here, not computed with the model's own SQL.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from support.lake import LakeFixture
from support.runid import new_run_id
from test_dbt_perf import PerfWorld, _profile
from test_dbt_perf_current import create_events_table
from test_dbt_recon import SETTINGS, _dbt

from tohaku_lake import trino
from tohaku_lake.landing.store import ensure_tables, rest_catalog
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

_T0 = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)  # 10:00 VN on 2026-04-01


class DispWorld(PerfWorld):
    def refund(self, refund_id: str, at: datetime, **over) -> None:
        values = {
            "refund_id": refund_id,
            "merchant_id": "m_1",
            "payment_id": "p1",
            "attempt_id": "p1_1",
            "connector": "ibis",
            "merchant_connector_id": "mca_1",
            "currency": "VND",
            "refund_amount": 40000,
            "total_amount": 100000,
            "refund_status": "pending",
            "refund_reason": "customer_request",
            "created_at": _T0,
            "modified_at": at,
        }
        self._write("refund", {**values, **over}, at=at)

    def dispute(self, dispute_id: str, at: datetime, **over) -> None:
        values = {
            "dispute_id": dispute_id,
            "connector_dispute_id": f"cd_{dispute_id}",
            "merchant_id": "m_1",
            "payment_id": "p1",
            "attempt_id": "p1_1",
            "connector": "ibis",
            "merchant_connector_id": "mca_1",
            "dispute_currency": "VND",
            "dispute_amount": 100000,
            "currency": "VND",
            "amount": "100000",
            "dispute_stage": "dispute",
            "dispute_status": "dispute_opened",
            "connector_reason_code": "IB_FRAUD_01",
            "challenge_required_by": _T0 + timedelta(days=10),
            "created_at": _T0,
            "modified_at": at,
        }
        self._write("dispute", {**values, **over}, at=at)

    def build_disp(
        self, as_of: str, fee_lines: list[tuple] = (), settled: list[tuple] = ()
    ) -> None:
        """Build the inputs, optionally add chargeback_fee settlement lines (connector, external_ref,
        batch_id, line_no, fee_minor, delivered_at) to core.settlement_line and settled money events
        (event_date_vn, count, amount_minor, card_network) to a hand-made core.money_event, then build
        tag:disp."""
        _dbt(
            self.lake,
            self.target,
            "run",
            "--select",
            "merchant_profile",
            "fx_rate",
            "stg_merchant_connector_account",
            "stg_payment_attempt",
            "stg_refund",
            "stg_dispute",
            "+settlement_line",
            variables={"as_of": as_of},
        )
        for connector, ref, batch, line_no, fee, delivered in fee_lines:
            at = delivered.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")
            trino.execute(
                f"INSERT INTO {qualified('core', 'settlement_line', self.lake.prefix)} "
                "(connector, settlement_date, batch_id, part, event_type, external_ref, "
                "fee_total_minor, fee_currency, file_name, line_no, delivered_at) VALUES "
                f"('{connector}', DATE '{delivered.date()}', '{batch}', 1, 'chargeback_fee', '{ref}', "
                f"{fee}, 'VND', 'STL-{batch}-{at}', {line_no}, "
                f"CAST('{at} UTC' AS timestamp(6) with time zone))",
                SETTINGS.trino_url,
            )
        # money_event is a recon model with its own inputs: a table with the columns the views read
        # stands in for it, one settled row per attempt.
        money_event = qualified("core", "money_event", self.lake.prefix)
        trino.execute(
            f"CREATE TABLE IF NOT EXISTS {money_event} (connector varchar, event_type varchar, "
            "external_ref varchar, attempt_id varchar, merchant_id varchar, card_network varchar, "
            "amount_minor bigint, currency varchar, event_date_vn date)",
            SETTINGS.trino_url,
        )
        for day, count, amount, network in settled:
            net = "NULL" if network is None else f"'{network}'"
            trino.execute(
                f"INSERT INTO {money_event} SELECT 'ibis', 'settled', 'st_{day}_' || CAST(a AS varchar), 'a_{day}_' || CAST(a AS varchar), "
                f"'m_1', {net}, {amount}, 'VND', DATE '{day}' "
                f"FROM UNNEST(sequence(1, {count})) AS t(a)",
                SETTINGS.trino_url,
            )
        _dbt(
            self.lake,
            self.target,
            "build",
            "--select",
            "tag:disp",
            variables={"as_of": as_of, "ci_guards": True},
        )


@pytest.fixture
def world(tmp_path: Path) -> Iterator[DispWorld]:
    lake = LakeFixture(new_run_id())
    lake.create_namespaces()
    catalog = rest_catalog(settings=SETTINGS)
    ensure_tables(catalog, lake.raw_namespace)
    for table in ("payment_attempt", "merchant_connector_account", "refund", "dispute"):
        create_events_table(lake, table)
    w = DispWorld(lake, catalog, tmp_path / "landing", tmp_path / "dbt_target")
    w.profiles(_profile("m_1", False, "2025-09-30"))
    w.connector_account()
    w.attempt("p1", 1, status="charged")
    try:
        yield w
    finally:
        lake.drop_namespaces()


def test_fct_dispute_milestones_and_cutoff(world: DispWorld) -> None:
    t_open = _T0 + timedelta(hours=1)
    t_stage = datetime(2026, 4, 3, 2, 0, tzinfo=UTC)
    t_chal = datetime(2026, 4, 5, 2, 0, tzinfo=UTC)
    t_won = datetime(2026, 4, 10, 2, 0, tzinfo=UTC)
    world.dispute("d1", t_open, dispute_stage="pre_dispute")
    due = t_stage + timedelta(days=7)  # reset when the dispute reaches stage dispute
    world.dispute("d1", t_stage, challenge_required_by=due)
    world.dispute("d1", t_chal, dispute_status="dispute_challenged", challenge_required_by=due)
    world.dispute("d1", t_won, dispute_status="dispute_won", challenge_required_by=due)
    later = t_won + timedelta(days=1)  # a later touch keeps the first closing time
    world.dispute("d1", later, dispute_status="dispute_won", challenge_required_by=due)
    cols = (
        "dispute_id, dispute_stage, dispute_status, opened_at, dispute_stage_at, closed_at, "
        "chargeback_month_vn, is_chargeback, reason_category, is_fraud, card_network, "
        "fee_status, chargeback_fee_minor, dispute_amount_vnd, challenge_required_by"
    )

    world.build_disp("2026-04-12")
    (row,) = world.rows("fct_dispute", cols)
    naive = lambda t: t.replace(tzinfo=None)  # noqa: E731
    assert row == (
        "d1",
        "dispute",
        "dispute_won",
        naive(t_open),
        naive(t_stage),
        naive(t_won),
        date(2026, 4, 1),
        True,
        "fraud",
        True,
        "Visa",
        "pending_file",
        None,
        100000,
        naive(t_stage + timedelta(days=7)),
    )

    world.build_disp("2026-04-07")  # before won: still challenged, not closed
    (row,) = world.rows("fct_dispute", "dispute_status, closed_at, closed_date_vn")
    assert row == ("dispute_challenged", None, None)


def test_fct_dispute_never_chargeback_is_not_applicable(world: DispWorld) -> None:
    world.dispute("d2", _T0, dispute_stage="pre_dispute")
    world.dispute(
        "d2",
        _T0 + timedelta(days=1),
        dispute_stage="pre_dispute",
        dispute_status="dispute_cancelled",
    )
    world.build_disp("2026-04-05")
    assert world.rows("fct_dispute", "is_chargeback, fee_status, closed_date_vn") == [
        (False, "not_applicable", date(2026, 4, 2))
    ]


def test_fct_refund_first_success_date(world: DispWorld) -> None:
    world.refund("r1", _T0)
    world.refund("r1", _T0 + timedelta(hours=2), refund_status="success")
    world.refund("r1", _T0 + timedelta(days=1), refund_status="success")  # later UPDATE
    world.refund("r2", _T0, refund_amount=10000)  # still pending
    world.build_disp("2026-04-05")
    assert world.rows(
        "fct_refund",
        "refund_id, refund_status, created_date_vn, refund_date_vn, refund_amount_minor, "
        "refund_amount_vnd, mcc, card_network",
    ) == [
        ("r1", "success", date(2026, 4, 1), date(2026, 4, 1), 40000, 40000, "5411", "Visa"),
        ("r2", "pending", date(2026, 4, 1), None, 10000, 10000, "5411", "Visa"),
    ]


def test_second_run_unchanged(world: DispWorld) -> None:
    world.refund("r1", _T0)
    world.refund("r1", _T0 + timedelta(hours=2), refund_status="success")
    world.dispute("d1", _T0)
    world.dispute("d1", _T0 + timedelta(days=1), dispute_status="dispute_lost")
    snaps = []
    for _ in range(2):
        world.build_disp("2026-04-05")
        snaps.append([world.rows(t, "*", order="1, 2") for t in ("fct_refund", "fct_dispute")])
    assert [len(t) for t in snaps[0]] == [1, 1]
    assert snaps[0] == snaps[1]


def test_fct_dispute_sums_distinct_fee_lines(world: DispWorld) -> None:
    world.dispute("d1", _T0)
    first = datetime(2026, 4, 2, 1, 0, tzinfo=UTC)
    resent = first + timedelta(hours=5)  # same file again: line 1 must count once
    world.build_disp(
        "2026-04-05",
        fee_lines=[
            ("ibis", "cd_d1", "B1", 1, 15000, first),
            ("ibis", "cd_d1", "B1", 2, 5000, first),
            ("ibis", "cd_d1", "B1", 1, 15000, resent),
            ("ibis", "cd_other", "B1", 3, 9999, first),
        ],
    )
    assert world.rows("fct_dispute", "fee_status, chargeback_fee_minor, fee_currency") == [
        ("from_file", 20000, "VND")
    ]


def test_kpi04_uses_reset_deadline(world: DispWorld) -> None:
    as_of = "2026-04-05"
    cutoff = datetime(2026, 4, 5, 17, 0, tzinfo=UTC)  # 00:00 VN on 2026-04-06
    world.dispute(
        "d1", _T0, dispute_stage="pre_dispute", challenge_required_by=cutoff + timedelta(days=1)
    )
    # reaching stage dispute resets the deadline outside the 3-day window
    world.dispute("d1", _T0 + timedelta(days=1), challenge_required_by=cutoff + timedelta(days=9))
    world.dispute("d2", _T0, challenge_required_by=cutoff + timedelta(days=2, hours=1))
    world.dispute("d3", _T0, challenge_required_by=cutoff + timedelta(days=3))  # just outside
    world.dispute("d4", _T0, challenge_required_by=cutoff - timedelta(seconds=1))  # already past
    world.build_disp(as_of)
    assert world.rows("dispute_work_list", "dispute_id, dispute_stage, days_left") == [
        ("d2", "dispute", 3)
    ]
    assert world.rows("kpi_disp_04", "as_of, due_in_3d_count, expired_count") == [
        (date(2026, 4, 5), 1, 0)
    ]


def test_kpi01_zero_gmv_is_null(world: DispWorld) -> None:
    world.refund("r1", _T0)
    world.refund("r1", _T0 + timedelta(hours=2), refund_status="success")
    world.refund("r2", datetime(2026, 4, 2, 3, 0, tzinfo=UTC), refund_status="success")
    world.build_disp("2026-04-05", settled=[("2026-04-02", 2, 50000, "Visa")])
    assert world.rows(
        "kpi_disp_01",
        "refund_date_vn, refund_amount_minor, gmv_minor, refund_rate, refund_count, capture_count",
    ) == [
        (date(2026, 4, 1), 40000, None, None, 1, None),
        (date(2026, 4, 2), 40000, 100000, 0.4, 1, 2),
    ]


def test_kpi02_level(world: DispWorld) -> None:
    stage_at = datetime(2026, 4, 3, 2, 0, tzinfo=UTC)
    settled = [("2026-04-02", 1000, 100000, "Visa"), ("2026-04-02", 50, 100000, None)]
    for i in range(7):
        world.dispute(f"d{i}", stage_at)
    world.build_disp("2026-04-20", settled=settled)
    cols = "chargeback_month_vn, card_network, chargeback_count, capture_count, level"
    assert world.rows("kpi_disp_02", cols) == [(date(2026, 4, 1), "Visa", 7, 1000, "warning")]
    for i in range(7, 10):
        world.dispute(f"d{i}", stage_at)
    world.build_disp("2026-04-20")  # money_event rows from the first build stay
    assert world.rows("kpi_disp_02", cols) == [(date(2026, 4, 1), "Visa", 10, 1000, "breach")]


def test_kpi05_flags_pending_fee(world: DispWorld) -> None:
    lost_at = datetime(2026, 4, 4, 2, 0, tzinfo=UTC)
    for d in ("d1", "d2"):
        world.dispute(d, _T0)
        world.dispute(d, lost_at, dispute_status="dispute_lost")
    world.dispute("d3", _T0)
    world.dispute("d3", lost_at, dispute_status="dispute_won")  # won: no loss
    fee_at = datetime(2026, 4, 5, 1, 0, tzinfo=UTC)
    world.build_disp(
        "2026-04-10",
        fee_lines=[
            ("ibis", "cd_d1", "B1", 1, 20000, fee_at),
            ("ibis", "cd_d3", "B1", 2, 7000, fee_at),
        ],
    )
    assert world.rows(
        "kpi_disp_05",
        "closed_month_vn, reason_category, lost_amount_vnd, chargeback_fee_vnd, fee_pending_count, "
        "dispute_count",
    ) == [(date(2026, 4, 1), "fraud", 220000, 20000, 1, 2)]
    assert world.rows("kpi_disp_03", "won_count, lost_count, closed_count, win_rate") == [
        (1, 2, 3, 1 / 3)
    ]


def test_kpi_views_second_run_unchanged(world: DispWorld) -> None:
    world.refund("r1", _T0)
    world.refund("r1", _T0 + timedelta(hours=2), refund_status="success")
    world.dispute("d1", _T0)
    world.dispute("d1", _T0 + timedelta(days=1), dispute_status="dispute_lost")
    world.dispute("d2", _T0, challenge_required_by=datetime(2026, 4, 6, 3, 0, tzinfo=UTC))
    views = (
        "kpi_disp_01",
        "kpi_disp_02",
        "kpi_disp_03",
        "kpi_disp_04",
        "kpi_disp_05",
        "dispute_work_list",
    )
    snaps = []
    world.build_disp("2026-04-05", settled=[("2026-04-01", 3, 50000, "Visa")])
    for _ in range(2):
        snaps.append([world.rows(v, "*") for v in views])
        world.build_disp("2026-04-05")
    snaps.append([world.rows(v, "*") for v in views])
    assert all(snaps[0])
    assert snaps[0] == snaps[1] == snaps[2]
