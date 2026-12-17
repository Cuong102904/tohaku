"""Integration tests for the S12 refund and dispute marts (spec 2026-12-15-disp-analytics, §5.2-5.3).

Hand-made world: refund and dispute versions written one by one into the events tables (the
PerfWorld helpers of test_dbt_perf.py), a merchant profile through the real landing path. Expected
values are written out here, not computed with the model's own SQL.
"""

from __future__ import annotations

import csv
import gzip
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import psycopg2
import pytest
import test_dbt_fee_answers as fee_answers
from dagster import DagsterInstance, materialize
from support.disp_expected import _read, _ts, expected_facts, expected_kpis
from support.lake import LakeFixture
from support.runid import new_run_id
from test_dbt_fee_answers import _load_world
from test_dbt_perf import PerfWorld, _profile
from test_dbt_perf_current import create_events_table
from test_dbt_recon import SETTINGS, _dbt
from test_recon_ibis_e2e import (  # noqa: F401  (e2e_world is a pytest fixture)
    _avro_fields,
    _dbt_recon_build,
    _key_fields,
    _stream_oltp_table,
    _to_epoch_us,
    e2e_world,
)

from tohaku_lake import trino
from tohaku_lake.assets_dbt import dbt_resource, lake_dbt
from tohaku_lake.landing.store import ensure_tables, rest_catalog
from tohaku_lake.resources import LakeResource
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
        self,
        as_of: str,
        fee_lines: list[tuple] = (),
        settled: list[tuple] = (),
        fee_currency: str = "VND",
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
                f"{fee}, '{fee_currency}', 'STL-{batch}-{at}', {line_no}, "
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
    # a challenged dispute inside the window is no work for the team
    world.dispute(
        "d5",
        _T0,
        dispute_status="dispute_challenged",
        challenge_required_by=cutoff + timedelta(days=1),
    )
    # expired in the as_of VN month (April) counts; expired in March does not
    world.dispute("d6", _T0)
    world.dispute("d6", datetime(2026, 4, 3, 2, 0, tzinfo=UTC), dispute_status="dispute_expired")
    world.dispute("d7", _T0)
    world.dispute("d7", datetime(2026, 3, 30, 2, 0, tzinfo=UTC), dispute_status="dispute_expired")
    world.build_disp(as_of)
    assert world.rows("dispute_work_list", "dispute_id, dispute_stage, days_left") == [
        ("d2", "dispute", 3)
    ]
    assert world.rows("kpi_disp_04", "as_of, due_in_3d_count, expired_count") == [
        (date(2026, 4, 5), 1, 1)
    ]


def test_fee_fx_guard_fails_without_rate(world: DispWorld) -> None:
    lost_at = datetime(2026, 4, 4, 2, 0, tzinfo=UTC)
    world.dispute("d1", _T0)
    world.dispute("d1", lost_at, dispute_status="dispute_lost")
    # a USD fee from a file and no USD rate for 2026-04-04 (the fx_rate table is empty here)
    with pytest.raises(AssertionError, match="assert_disp_fee_fx_present"):
        world.build_disp(
            "2026-04-10", fee_lines=[("ibis", "cd_d1", "B1", 1, 20000, lost_at)], fee_currency="USD"
        )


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


# --- Acceptance against the simulator's answers (plan 2026-12-16-disp-analytics, Task 7) -------------

# The 45-day e2e window: disputes open 15-120 days after capture (docs/05), a 14-day world has none.
_WORLD_FROM, _WORLD_TO = "2026-03-16", "2026-04-30"
_DISP_VIEWS = (
    "kpi_disp_01",
    "kpi_disp_02",
    "kpi_disp_03",
    "kpi_disp_04",
    "kpi_disp_05",
    "dispute_work_list",
)


def _stream_disp_history(dsn: str, producer, answers_dir: Path) -> dict[str, int]:
    """Emit every version of refund and dispute as CDC events, in version order.

    The harness reads Postgres, which holds only the final row; the milestones of fct_refund and
    fct_dispute need the history a real Debezium feed carries (S2 is BLOCKED). The version files list
    each version's tracked columns and time; the other columns come from the final OLTP row.
    """
    files = {"refund": "disp_refund_versions.csv", "dispute": "disp_dispute_versions.csv"}
    renamed = {"challenge_required_by_utc": "challenge_required_by"}
    counts: dict[str, int] = {}
    kafka = producer._kafka()
    with psycopg2.connect(dsn) as conn:
        for table, name in files.items():
            fields = _avro_fields(table)
            keys = _key_fields(table)
            with conn.cursor() as cur:
                cols = ", ".join(f'"{f}"' for f in fields)
                cur.execute(f'SELECT {cols} FROM "{table}"')
                final = {
                    tuple(row[fields.index(k)] for k in keys): dict(zip(fields, row, strict=True))
                    for row in cur
                }
            # type of each column from the non-None final cells (a None final cell has no type to copy)
            types = {c: type(x) for rec in final.values() for c, x in rec.items() if x is not None}
            seen: set[tuple] = set()
            last: dict[tuple, dict] = {}
            lsn = 0
            tracked: list[str] = []
            for v in _read(answers_dir / name):
                tracked = [renamed.get(c, c) for c in v if c not in ("schema_version", "at_utc")]
                key = tuple(v[k] for k in keys)
                record = dict(final[key])
                for col, cell in v.items():
                    col = renamed.get(col, col)
                    if col in ("schema_version", "at_utc") or col not in record:
                        continue
                    kind = types.get(col, str)
                    if cell == "":
                        record[col] = None
                    elif kind is datetime:
                        record[col] = _ts(cell)
                    elif kind is bool:
                        record[col] = cell.lower() in ("true", "t", "1")
                    elif kind is str:
                        record[col] = cell
                    else:
                        record[col] = kind(cell)
                record["modified_at"] = _ts(v["at_utc"])
                last[key] = record
                out = {
                    c: _to_epoch_us(x) if isinstance(x, datetime) else x for c, x in record.items()
                }
                lsn += 1
                while True:
                    try:
                        producer.emit(
                            table,
                            "u" if key in seen else "c",
                            {k: out[k] for k in keys},
                            None,
                            out,
                            lsn=lsn,
                            txid=lsn,
                            ts_ms=out["modified_at"] // 1000,
                        )
                        break
                    except BufferError:
                        kafka.poll(0.1)
                seen.add(key)
            # the replayed history must end on the row Postgres holds
            assert lsn, f"{table}: the versions file is empty"
            drift = [
                (k, c)
                for k, rec in last.items()
                for c in tracked
                if c in rec and _naive(rec[c]) != _naive(final[k][c])
            ]
            assert not drift, f"{table}: last version differs from the OLTP row: {drift[:5]}"
            assert set(last) == set(final), f"{table}: OLTP rows without a version"
            counts[table] = lsn
    producer.flush()
    return counts


def _naive(value):
    # Postgres and Trino give naive UTC; the answers are aware
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(UTC).replace(tzinfo=None)
    return value


def _multiset(rows: list[tuple]) -> list[tuple]:
    return sorted(rows, key=repr)


def _check_disp_against_answers(lake, answers_dir: Path, as_of: date) -> dict[str, int]:
    def q(sql: str) -> list[tuple]:
        return trino.query(sql, SETTINGS.trino_url)

    errors: list[str] = []
    refunds, disputes = expected_facts(answers_dir, as_of)
    # Known harness gap (as in S11 snapshot_rollback): payment_attempt is streamed as its final row,
    # so a planted charged -> authorized rollback never reaches money_event as settled.
    with gzip.open(answers_dir / "orders_index.csv.gz", "rt", encoding="utf-8", newline="") as fh:
        rollbacks = frozenset(
            r["payment_id"] for r in csv.DictReader(fh) if r["path"] == "status_rollback"
        )
    kpis = expected_kpis(answers_dir, as_of, skip_payments=rollbacks)
    print(
        f"as_of {as_of}: {len(rollbacks)} planted status-rollback payments left out of the ledger GMV"
    )
    tables = {"fct_refund": refunds, "fct_dispute": disputes, **kpis}
    for table, rows in tables.items():
        if not rows:
            got = q(f"SELECT count(*) FROM {qualified('marts', table, lake.prefix)}")[0][0]
            if got:
                errors.append(f"{table}: expected no row, got {got}")
            continue
        cols = list(rows[0])
        exp = _multiset([tuple(_naive(r[c]) for c in cols) for r in rows])
        got = _multiset(
            q(f"SELECT {', '.join(cols)} FROM {qualified('marts', table, lake.prefix)}")
        )
        if exp != got:
            only_e = [r for r in exp if r not in got]
            only_g = [r for r in got if r not in exp]
            errors.append(
                f"{table} (as_of {as_of}): {len(only_e)} expected rows missing, {len(only_g)} extra; "
                f"first missing {only_e[:3]}, first extra {only_g[:3]}"
            )
    assert not errors, "\n".join(errors)
    return {t: len(r) for t, r in tables.items()}


def test_disp_marts_match_the_simulator_answers(e2e_world, tmp_path: Path, monkeypatch) -> None:  # noqa: F811
    monkeypatch.setattr(fee_answers, "_WINDOW_FROM", _WORLD_FROM)
    monkeypatch.setattr(fee_answers, "_WINDOW_TO", _WORLD_TO)
    dsn, producer, sink, lake = e2e_world
    answers_dir = _load_world(dsn, producer, sink, lake, tmp_path, source3=True)

    counts = _stream_disp_history(dsn, producer, answers_dir)
    with psycopg2.connect(dsn) as conn:
        counts["captures"], _ = _stream_oltp_table(
            conn, producer, "captures", ("capture_id",), "modified_at, capture_id", 0
        )
    for table, count in counts.items():
        sink.wait_commit(table, count, timeout_s=1800)
    lake_resource = LakeResource(
        trino_url=SETTINGS.trino_url,
        kafka_bootstrap=SETTINGS.kafka_bootstrap,
        topic_prefix=sink.topic_prefix,
        sink_connector=sink.name,
        schema_prefix=lake.prefix,
        landing_dir=str(tmp_path / "landing"),
        lakekeeper_url=SETTINGS.lakekeeper_url,
        warehouse=SETTINGS.warehouse,
    )
    with DagsterInstance.ephemeral() as instance:
        assert materialize(
            [lake_dbt], resources={"lake": lake_resource, "dbt": dbt_resource()}, instance=instance
        ).success

    target = tmp_path / "dbt_target"
    last = date.fromisoformat(_WORLD_TO)
    work_rows, fee_statuses = 0, set()
    for as_of in (last - timedelta(days=5), last):  # recon is incremental: forward in time only
        _dbt_recon_build(lake, target, as_of=as_of.isoformat())
        snaps = []
        for _ in range(2):
            _dbt(
                lake,
                target,
                "build",
                "--select",
                "tag:disp",
                variables={"as_of": as_of.isoformat(), "ci_guards": True},
            )
            snaps.append(
                [
                    trino.query(
                        f"SELECT * FROM {qualified('marts', t, lake.prefix)}", SETTINGS.trino_url
                    )
                    for t in ("fct_refund", "fct_dispute", *_DISP_VIEWS)
                ]
            )
        assert [_multiset(s) for s in snaps[0]] == [_multiset(s) for s in snaps[1]]
        n = _check_disp_against_answers(lake, answers_dir, as_of)
        print(f"as_of {as_of}: rows {n}")
        work_rows += n["dispute_work_list"]
        fee_counts = trino.query(
            f"SELECT fee_status, count(*) FROM {qualified('marts', 'fct_dispute', lake.prefix)} "
            "GROUP BY 1",
            SETTINGS.trino_url,
        )
        print(f"as_of {as_of}: fee_status counts {dict(fee_counts)}")
        fee_statuses |= {
            r[0]
            for r in trino.query(
                f"SELECT DISTINCT fee_status FROM {qualified('marts', 'fct_dispute', lake.prefix)}",
                SETTINGS.trino_url,
            )
        }
    assert work_rows > 0, "no dispute due within 3 days at either as_of: the check is empty"
    assert {"from_file", "pending_file"} <= fee_statuses, fee_statuses
