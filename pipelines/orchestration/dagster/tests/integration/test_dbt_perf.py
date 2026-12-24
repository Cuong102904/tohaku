"""Integration tests for the S10 performance marts (spec 2026-12-10-perf-analytics, sections 5.1-5.3).

``fct_payment_attempt``, ``fct_payment_order`` and the six ``kpi_perf_NN`` views are built over the
current-state tables with a hand-made world: events written version by version, a merchant profile
and an fx file through the real landing path, and the ``perf_error_group`` seed. Expected values
are written out here (the five-order day of the spec), not computed with the model's own SQL.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from support.lake import LakeFixture
from support.runid import new_run_id
from test_dbt_perf_current import (
    attempt_values,
    create_events_table,
    insert_version,
    intent_values,
)
from test_dbt_recon import SETTINGS, _dbt, _write_file

from tohaku_lake import trino
from tohaku_lake.landing.ingest import ingest_file
from tohaku_lake.landing.store import ensure_tables, rest_catalog
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

_AS_OF = "2026-04-01"  # cut-off: 00:00 VN on 2026-04-02 = 2026-04-01 17:00 UTC
_T0 = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)
_PROFILE_HEADER = (
    "merchant_id,display_name,mcc,segment,onboarded_on,is_test,effective_from,effective_to,"
    "data_origin\n"
)
_FX_HEADER = "rate_date,base_currency,quote_currency,rate,source,data_origin\n"


def _profile(merchant: str, is_test: bool, start: str, end: str = "") -> str:
    flag = "true" if is_test else "false"
    return f"{merchant},Name {merchant},5411,large,2025-10-01,{flag},{start},{end},simulated"


class PerfWorld:
    def __init__(self, lake: LakeFixture, catalog: object, root: Path, target: Path) -> None:
        self.lake, self.catalog, self.root, self.target = lake, catalog, root, target
        self._lsn = 0
        self._snapshot = 0

    # -- reference data ------------------------------------------------------------------------

    def ingest(self, kind: str, filename: str, content: str, delivered_at: datetime) -> None:
        path = _write_file(
            self.root / "reference" / kind / filename, content.encode("utf-8"), delivered_at
        )
        res = ingest_file(
            self.catalog,
            self.lake.raw_namespace,
            self.root,
            path,
            delivered_at,
            delivered_at=delivered_at,
        )
        assert res.status == "loaded", res

    def profiles(self, *rows: str, delivered_at: datetime = _T0) -> None:
        stamp = f"{delivered_at:%Y%m%d%H%M}"
        self.ingest(
            "merchant_profile",
            f"merchant_profile_{stamp}.csv",
            _PROFILE_HEADER + "\n".join(rows) + "\n",
            delivered_at,
        )

    def fx(self, *rows: str, delivered_at: datetime) -> None:
        stamp = f"{delivered_at:%Y%m%d%H%M}"
        self.ingest(
            "fx_rate", f"fx_rate_{stamp}.csv", _FX_HEADER + "\n".join(rows) + "\n", delivered_at
        )

    def connector_account(self, mca_id: str = "mca_1", test_mode: bool = False) -> None:
        self._write(
            "merchant_connector_account",
            {
                "merchant_connector_id": mca_id,
                "merchant_id": "m_1",
                "connector_name": "ibis",
                "test_mode": test_mode,
            },
        )

    # -- events ----------------------------------------------------------------------------------

    def _write(
        self, table: str, values: dict, *, is_deleted: bool = False, at: datetime | None = None
    ) -> None:
        self._lsn += 1
        self._snapshot += 1
        stamp = at or (_T0 + timedelta(seconds=self._lsn))
        insert_version(
            self.lake,
            table,
            values,
            source_lsn=self._lsn,
            kafka_ts=stamp,
            raw_committed_at=stamp,
            raw_snapshot_id=self._snapshot,
            is_deleted=is_deleted,
        )

    def intent(self, pid: str, at: datetime = _T0, **over) -> None:
        self._write("payment_intent", intent_values(pid, created_at=at, modified_at=at, **over))

    def attempt(self, pid: str, n: int, at: datetime = _T0, **over) -> None:
        over.setdefault("merchant_connector_id", "mca_1")
        self._write(
            "payment_attempt",
            attempt_values(f"{pid}_{n}", payment_id=pid, created_at=at, modified_at=at, **over),
        )

    def delete_attempt(self, pid: str, n: int, at: datetime = _T0) -> None:
        self._write(
            "payment_attempt",
            attempt_values(f"{pid}_{n}", payment_id=pid, created_at=at),
            is_deleted=True,
        )

    # -- builds and reads --------------------------------------------------------------------------

    def build(self, as_of: str = _AS_OF, **variables) -> None:
        _dbt(
            self.lake,
            self.target,
            "run",
            "--select",
            "merchant_profile",
            "fx_rate",
            "stg_merchant_connector_account",
            variables={"as_of": as_of},
        )
        _dbt(
            self.lake,
            self.target,
            "build",
            "--select",
            "tag:perf",
            variables={"as_of": as_of, "ci_guards": True, **variables},
        )

    def rows(self, table: str, columns: str, where: str = "", order: str = "1") -> list[tuple]:
        return trino.query(
            f"SELECT {columns} FROM {qualified('marts', table, self.lake.prefix)} {where} "
            f"ORDER BY {order}",
            SETTINGS.trino_url,
        )

    def five_orders(self) -> None:
        """The five-order day of the spec: approved at once; declined then auto-retried with 3DS and
        approved; declined; blocked by the PSP; 3DS abandoned."""
        for pid in ("p1", "p2", "p3", "p4", "p5"):
            self.intent(pid)
        self.attempt("p1", 1, status="charged")
        self.attempt("p2", 1, status="failure", error_code="05")
        later = _T0 + timedelta(seconds=10)
        self.attempt(
            "p2",
            2,
            later,
            status="charged",
            connector="heron",
            retry_type="auto_retry",
            authentication_type="three_ds",
        )
        self.attempt("p3", 1, status="failure", error_code="51")
        self.attempt("p4", 1, status="router_declined", authentication_type="three_ds")
        self.attempt("p5", 1, status="authentication_pending", authentication_type="three_ds")


@pytest.fixture
def world(tmp_path: Path) -> Iterator[PerfWorld]:
    lake = LakeFixture(new_run_id())
    lake.create_namespaces()
    catalog = rest_catalog(settings=SETTINGS)
    ensure_tables(catalog, lake.raw_namespace)
    for table in ("payment_attempt", "payment_intent", "merchant_connector_account"):
        create_events_table(lake, table)
    perf = PerfWorld(lake, catalog, tmp_path / "landing", tmp_path / "dbt_target")
    perf.profiles(_profile("m_1", False, "2025-09-30"))
    perf.connector_account()
    try:
        yield perf
    finally:
        lake.drop_namespaces()


# -- fct_payment_attempt ---------------------------------------------------------------------------


def test_status_classes(world: PerfWorld) -> None:
    classes = {
        "charged": "approved",
        "authorized": "approved",
        "voided": "approved",
        "capture_failed": "approved",
        "failure": "declined",
        "authorization_failed": "declined",
        "authentication_failed": "declined",
        "router_declined": "blocked",
        "integrity_failure": "anomalous",
        "started": "processing",
        "authorizing": "processing",
        "pending": "processing",
        "authentication_pending": "processing",
    }
    for i, status in enumerate(classes):
        world.intent(f"c{i}")
        world.attempt(f"c{i}", 1, status=status, error_code="05")
    world.build()
    got = dict(world.rows("fct_payment_attempt", "status, status_class"))
    assert got == classes
    sent = dict(world.rows("fct_payment_attempt", "status, is_sent"))
    assert {s for s, flag in sent.items() if flag} == {
        s for s, c in classes.items() if c in ("approved", "declined")
    }


def test_vn_date_boundary(world: PerfWorld) -> None:
    before = datetime(2026, 4, 1, 16, 59, 59, tzinfo=UTC)  # 23:59:59 VN on the 1st
    after = before + timedelta(seconds=1)  # 00:00:00 VN on the 2nd
    for pid, at in (("a", before), ("b", after)):
        world.intent(pid, at)
        world.attempt(pid, 1, at, status="charged")
    world.build(as_of="2026-04-02")
    got = world.rows("fct_payment_attempt", "attempt_id, date_vn, hour_vn")
    assert got == [("a_1", date(2026, 4, 1), 23), ("b_1", date(2026, 4, 2), 0)]


def test_merchant_becomes_test(world: PerfWorld) -> None:
    world.profiles(
        _profile("m_1", False, "2025-09-30", "2026-04-03"),
        _profile("m_1", True, "2026-04-03"),
        delivered_at=_T0 + timedelta(hours=1),
    )
    for pid, day in (("old", 2), ("new", 4)):
        at = datetime(2026, 4, day, 3, 0, tzinfo=UTC)
        world.intent(pid, at)
        world.attempt(pid, 1, at, status="charged")
    world.build(as_of="2026-04-05")
    assert world.rows("fct_payment_attempt", "attempt_id") == [("old_1",)]


def test_test_mode_connector_excluded(world: PerfWorld) -> None:
    world.connector_account("mca_test", test_mode=True)
    world.intent("real")
    world.attempt("real", 1, status="charged")
    world.intent("sandbox")
    world.attempt("sandbox", 1, status="charged", merchant_connector_id="mca_test")
    world.build()
    assert world.rows("fct_payment_attempt", "attempt_id") == [("real_1",)]


def test_usd_with_and_without_fx_rate(world: PerfWorld) -> None:
    world.intent("u", currency="USD", amount=2500)
    world.attempt("u", 1, status="charged", currency="USD", amount=2500)
    world.build()
    assert world.rows("fct_payment_attempt", "amount_vnd, amount_band") == [(None, "unknown")]
    world.fx("2026-04-01,USD,VND,25000.0000,vcb,simulated", delivered_at=_T0 + timedelta(hours=1))
    world.build()
    assert world.rows("fct_payment_attempt", "amount_vnd, amount_band") == [(625000, "100k-1m")]


def test_unknown_error_code(world: PerfWorld) -> None:
    for pid, code in (("known", "05"), ("unknown", "ZZ"), ("unmapped", "77")):
        world.intent(pid)
        world.attempt(pid, 1, status="failure", error_code=code)
    world.build()
    got = world.rows("fct_payment_attempt", "payment_id, error_group, error_hardness")
    assert got == [
        ("known", "issuer", "soft"),
        ("unknown", "unclassified", "unknown"),
        ("unmapped", "unclassified", "unknown"),
    ]


def test_three_ds_outcomes_and_timeout_variable(world: PerfWorld) -> None:
    cases = {
        "failed": (datetime(2026, 4, 1, 5, 0, tzinfo=UTC), "authentication_failed"),
        "passed": (datetime(2026, 4, 1, 5, 0, tzinfo=UTC), "charged"),
        "old_pending": (datetime(2026, 4, 1, 5, 0, tzinfo=UTC), "authentication_pending"),
        # 10 minutes before the cut-off (17:00 UTC)
        "young_pending": (datetime(2026, 4, 1, 16, 50, tzinfo=UTC), "authentication_pending"),
    }
    for pid, (at, status) in cases.items():
        world.intent(pid, at)
        world.attempt(pid, 1, at, status=status, authentication_type="three_ds")
    world.build()
    got = dict(world.rows("fct_payment_attempt", "payment_id, three_ds_outcome"))
    assert got == {
        "failed": "failed",
        "passed": "passed",
        "old_pending": "abandoned",
        "young_pending": "pending",
    }
    world.build(three_ds_timeout_minutes=5)  # a smaller timeout abandons the younger one too
    got = dict(world.rows("fct_payment_attempt", "payment_id, three_ds_outcome"))
    assert got["young_pending"] == "abandoned"
    world.build(as_of="2026-03-31")  # an earlier cut-off: nothing is old enough yet
    got = dict(world.rows("fct_payment_attempt", "payment_id, three_ds_outcome"))
    assert got["old_pending"] == "pending"


def test_three_ds_integrity_failure_and_processing_statuses(world: PerfWorld) -> None:
    for pid, status in (
        ("anom", "integrity_failure"),
        ("unres", "unresolved"),
        ("authz", "authorizing"),
    ):
        world.intent(pid)
        world.attempt(pid, 1, status=status, authentication_type="three_ds")
    world.build()
    got = dict(world.rows("fct_payment_attempt", "payment_id, three_ds_outcome"))
    assert got == {
        "anom": "none",
        "unres": "pending",
        "authz": "passed",
    }
    # integrity_failure is 'none' and unresolved is 'pending': only authorizing counts in kpi_perf_06.
    assert world.rows("kpi_perf_06", "sum(numerator), sum(denominator)") == [(0, 1)]


def test_tombstone_excluded(world: PerfWorld) -> None:
    world.intent("gone")
    world.attempt("gone", 1, status="charged")
    world.delete_attempt("gone", 1)
    world.intent("kept")
    world.attempt("kept", 1, status="charged")
    world.build()
    assert world.rows("fct_payment_attempt", "attempt_id") == [("kept_1",)]


def test_run_twice_gives_the_same_rows(world: PerfWorld) -> None:
    world.five_orders()
    world.build()
    columns = "attempt_id, status_class, error_group, three_ds_outcome, amount_vnd, date_vn"
    first = world.rows("fct_payment_attempt", columns)
    first_orders = world.rows("fct_payment_order", "payment_id, attempts_sent, rescue_kind")
    world.build()
    assert world.rows("fct_payment_attempt", columns) == first and first
    assert world.rows("fct_payment_order", "payment_id, attempts_sent, rescue_kind") == first_orders


# -- fct_payment_order and the six KPI views ---------------------------------------------------------


def test_five_orders_example_orders(world: PerfWorld) -> None:
    world.five_orders()
    world.build()
    got = world.rows(
        "fct_payment_order",
        "payment_id, attempts_sent, first_sent_connector, is_converted, is_rescued, rescue_kind",
    )
    assert got == [
        ("p1", 1, "ibis", True, False, None),
        ("p2", 2, "ibis", True, True, "auto_retry"),
        ("p3", 1, "ibis", False, False, None),
    ]  # p4 (blocked) and p5 (3DS abandoned) never reached a connector


def test_five_orders_example_kpis(world: PerfWorld) -> None:
    world.five_orders()
    world.build()

    def total(view: str, extra: str = "") -> tuple:
        return world.rows(view, f"sum(numerator), sum(denominator){extra}", order="1")[0][:2]

    assert total("kpi_perf_01") == (2, 4)
    assert total("kpi_perf_02") == (2, 3)
    assert total("kpi_perf_03") == (1, 2)
    assert total("kpi_perf_05") == (4, 3)
    assert total("kpi_perf_06") == (1, 2)  # p2_2 passed, p5_1 abandoned
    by_group = dict(world.rows("kpi_perf_04", "error_group, numerator"))
    assert by_group == {"issuer": 1, "customer_card": 1, "psp_blocked": 1}
    assert world.rows("kpi_perf_04", "DISTINCT denominator, unclassified_share") == [(3, 0.0)]
    rate = world.rows("kpi_perf_05", "rate")[0][0]
    assert abs(rate - 4 / 3) < 1e-9
    split = world.rows("kpi_perf_03", "sum(rescued_auto), sum(rescued_manual), sum(rescued_mixed)")
    assert split == [(1, 0, 0)]
    failed_abandoned = world.rows("kpi_perf_06", "sum(failed_n), sum(abandoned_n)")
    assert failed_abandoned == [(0, 1)]


def test_rescue_kind_mixed(world: PerfWorld) -> None:
    world.intent("m")
    world.attempt("m", 1, status="failure", error_code="05")
    world.attempt(
        "m",
        2,
        _T0 + timedelta(seconds=30),
        status="failure",
        error_code="51",
        retry_type="manual_retry",
    )
    world.attempt("m", 3, _T0 + timedelta(seconds=60), status="charged", retry_type="auto_retry")
    world.build()
    assert world.rows("fct_payment_order", "attempts_sent, is_rescued, rescue_kind") == [
        (3, True, "mixed")
    ]


def test_order_spans_days(world: PerfWorld) -> None:
    start = datetime(2026, 4, 1, 16, 0, tzinfo=UTC)  # 23:00 VN on the 1st
    world.intent("span", start)
    world.attempt("span", 1, start, status="failure", error_code="05")
    world.attempt(
        "span", 2, start + timedelta(hours=2), status="charged", retry_type="manual_retry"
    )
    world.build(as_of="2026-04-02")
    assert world.rows("fct_payment_order", "date_vn") == [(date(2026, 4, 1),)]
    assert world.rows("fct_payment_attempt", "date_vn", order="attempt_id") == [
        (date(2026, 4, 1),),
        (date(2026, 4, 2),),
    ]


def test_order_without_sent_attempt_is_absent(world: PerfWorld) -> None:
    world.intent("blocked")
    world.attempt("blocked", 1, status="router_declined")
    world.build()
    assert world.rows("fct_payment_order", "payment_id") == []


def test_double_approved_attempts_are_counted(world: PerfWorld) -> None:
    world.intent("dbl")
    world.attempt("dbl", 1, status="charged")
    world.attempt(
        "dbl", 2, _T0 + timedelta(seconds=20), status="charged", retry_type="manual_retry"
    )
    world.build()
    assert world.rows("fct_payment_order", "approved_attempts, is_converted, is_rescued") == [
        (2, True, False)
    ]


def test_rescue_kind_null_when_all_retry_types_null(world: PerfWorld) -> None:
    world.intent("r_null")
    world.attempt("r_null", 1, status="failure", error_code="05")
    world.attempt("r_null", 2, _T0 + timedelta(seconds=20), status="charged", retry_type=None)
    world.build()
    assert world.rows("fct_payment_order", "is_rescued, rescue_kind") == [(True, None)]
    assert world.rows("kpi_perf_03", "sum(numerator), sum(rescued_mixed)") == [(1, 0)]
