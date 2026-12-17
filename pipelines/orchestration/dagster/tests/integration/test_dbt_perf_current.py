"""Integration tests for core.attempt_current and core.intent_current (S10 Task 3; spec
2026-12-10-perf-analytics, section 5.0).

The events tables are written by hand so each test controls the Iceberg snapshot
(``raw_committed_at``), ``kafka_ts`` and ``source_lsn`` of every version independently; the shared
``_insert_attempt`` helper of the recon tests ties them together, which is exactly what these tests
must not do.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml
from support.lake import LakeFixture
from support.runid import new_run_id
from test_dbt_recon import DBT_PROJECT, SETTINGS, _dbt, _sql_literal

from tohaku_lake import trino
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

_TZ_COLUMNS = {"kafka_ts", "raw_committed_at", "events_loaded_at"}
_T0 = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)


def _type_map(table: str) -> list[dict]:
    path = DBT_PROJECT / "type_maps" / f"{table}.yml"
    return yaml.safe_load(path.read_text(encoding="utf-8"))["sources"][0]["tables"][0]["meta"][
        "type_map"
    ]


def create_events_table(lake: LakeFixture, table: str) -> None:
    cols = [f'"{c["name"]}" {c["target_type"]}' for c in _type_map(table)]
    cols += [
        '"op" varchar',
        '"is_deleted" boolean',
        '"source_lsn" bigint',
        '"source_ts" timestamp(6)',
        '"source_txid" bigint',
        '"source_snapshot" varchar',
        '"kafka_offset" bigint',
        '"kafka_ts" timestamp(6) with time zone',
        '"raw_snapshot_id" bigint',
        '"raw_committed_at" timestamp(6) with time zone',
        '"events_loaded_at" timestamp(6) with time zone',
    ]
    trino.execute(
        f"CREATE TABLE IF NOT EXISTS iceberg.{lake.namespaces[1]}.{table} ({', '.join(cols)})",
        SETTINGS.trino_url,
    )


def _literal(column: str, value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, datetime):
        utc = value.astimezone(UTC).replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S.%f")
        if column in _TZ_COLUMNS:
            return f"CAST('{utc} UTC' AS timestamp(6) with time zone)"
        return f"TIMESTAMP '{utc}'"
    return _sql_literal(str(value))


def insert_version(
    lake: LakeFixture,
    table: str,
    values: dict,
    *,
    source_lsn: int,
    kafka_ts: datetime,
    raw_committed_at: datetime,
    raw_snapshot_id: int = 1,
    kafka_offset: int | None = None,
    is_deleted: bool = False,
) -> None:
    """One CDC version of a row, with its snapshot and delivery stamps set independently."""
    row = {
        **values,
        "op": "d" if is_deleted else "u",
        "is_deleted": is_deleted,
        "source_lsn": source_lsn,
        "source_ts": kafka_ts,
        "source_txid": 1,
        "source_snapshot": "false",
        # a message delivered later has a higher offset (one key is one partition)
        "kafka_offset": int(kafka_ts.timestamp()) if kafka_offset is None else kafka_offset,
        "kafka_ts": kafka_ts,
        "raw_snapshot_id": raw_snapshot_id,
        "raw_committed_at": raw_committed_at,
        "events_loaded_at": raw_committed_at,
    }
    names = ", ".join(row)
    literals = ", ".join(_literal(k, v) for k, v in row.items())
    trino.execute(
        f"INSERT INTO iceberg.{lake.namespaces[1]}.{table} ({names}) VALUES ({literals})",
        SETTINGS.trino_url,
    )


def attempt_values(attempt_id: str, **over) -> dict:
    base = {
        "attempt_id": attempt_id,
        "merchant_id": "m_1",
        "payment_id": f"pay_{attempt_id}",
        "status": "started",
        "amount": 100000,
        "currency": "VND",
        "connector": "ibis",
        "merchant_connector_id": "mca_1",
        "created_at": _T0,
        "modified_at": _T0,
        "authentication_type": "no_three_ds",
        "payment_method": "card",
        "card_network": "Visa",
    }
    return {**base, **over}


def intent_values(payment_id: str, **over) -> dict:
    base = {
        "payment_id": payment_id,
        "merchant_id": "m_1",
        "status": "requires_payment_method",
        "amount": 100000,
        "currency": "VND",
        "created_at": _T0,
        "modified_at": _T0,
        "attempt_count": 1,
        "session_expiry": _T0 + timedelta(minutes=15),
    }
    return {**base, **over}


@pytest.fixture
def perf_env(tmp_path: Path) -> Iterator[tuple[LakeFixture, Path]]:
    lake = LakeFixture(new_run_id())
    lake.create_namespaces()
    create_events_table(lake, "payment_attempt")
    create_events_table(lake, "payment_intent")
    target = tmp_path / "dbt_target"
    try:
        yield lake, target
    finally:
        lake.drop_namespaces()


def _run_current(lake: LakeFixture, target: Path, *extra: str) -> None:
    _dbt(lake, target, "run", "--select", "attempt_current", "intent_current", *extra)


def _current(lake: LakeFixture, table: str = "attempt_current") -> dict[str, tuple]:
    rows = trino.query(
        "SELECT attempt_id, status, source_lsn, COALESCE(is_deleted, false), last_raw_committed_at "
        f"FROM {qualified('core', table, lake.prefix)} ORDER BY 1",
        SETTINGS.trino_url,
    )
    return {r[0]: r[1:] for r in rows}


def _seed_three(lake: LakeFixture) -> None:
    for i, (attempt, status, lsn) in enumerate(
        [("a1", "started", 1), ("a1", "charged", 5), ("a2", "started", 2), ("a3", "failure", 3)]
    ):
        at = _T0 + timedelta(minutes=i)
        insert_version(
            lake,
            "payment_attempt",
            attempt_values(attempt, status=status),
            source_lsn=lsn,
            kafka_ts=at,
            raw_committed_at=at,
            raw_snapshot_id=100 + i,
        )


def test_current_equals_stg_with_window(perf_env) -> None:
    lake, target = perf_env
    _seed_three(lake)
    _dbt(lake, target, "run", "--select", "stg_payment_attempt")
    _run_current(lake, target)
    expected = {
        r[0]: (r[1], r[2])
        for r in trino.query(
            "SELECT attempt_id, status, source_lsn FROM ("
            "SELECT *, row_number() OVER (PARTITION BY attempt_id, merchant_id "
            "ORDER BY source_lsn DESC) AS rn "
            f"FROM {qualified('core', 'stg_payment_attempt', lake.prefix)}) WHERE rn = 1",
            SETTINGS.trino_url,
        )
    }
    got = {k: (v[0], v[1]) for k, v in _current(lake).items()}
    assert got == expected == {"a1": ("charged", 5), "a2": ("started", 2), "a3": ("failure", 3)}


def test_incremental_run_only_touches_changed_keys(perf_env) -> None:
    lake, target = perf_env
    _seed_three(lake)
    _run_current(lake, target)
    before = _current(lake)
    later = _T0 + timedelta(hours=2)
    insert_version(
        lake,
        "payment_attempt",
        attempt_values("a2", status="charged"),
        source_lsn=9,
        kafka_ts=later,
        raw_committed_at=later,
        raw_snapshot_id=200,
    )
    _run_current(lake, target)
    after = _current(lake)
    assert after["a2"][:2] == ("charged", 9)
    assert after["a1"] == before["a1"] and after["a3"] == before["a3"]
    assert after["a2"][3] > before["a2"][3]  # last_raw_committed_at advanced


def test_delete_tombstone(perf_env) -> None:
    lake, target = perf_env
    insert_version(
        lake,
        "payment_attempt",
        attempt_values("a1"),
        source_lsn=1,
        kafka_ts=_T0,
        raw_committed_at=_T0,
    )
    t1 = _T0 + timedelta(minutes=5)
    insert_version(
        lake,
        "payment_attempt",
        attempt_values("a1"),
        source_lsn=2,
        kafka_ts=t1,
        raw_committed_at=t1,
        is_deleted=True,
    )
    _run_current(lake, target)
    assert _current(lake)["a1"][2] is True  # tombstone kept, consumers filter it
    t2 = _T0 + timedelta(minutes=10)
    insert_version(
        lake,
        "payment_attempt",
        attempt_values("a1", status="charged"),
        source_lsn=3,
        kafka_ts=t2,
        raw_committed_at=t2,
    )
    _run_current(lake, target)
    row = _current(lake)["a1"]
    assert row[0] == "charged" and row[2] is False  # re-created with a higher lsn


def test_same_lsn_two_snapshots(perf_env) -> None:
    lake, target = perf_env
    first, second = _T0, _T0 + timedelta(minutes=5)
    insert_version(
        lake,
        "payment_attempt",
        attempt_values("a1", status="authorizing"),
        source_lsn=7,
        kafka_ts=first,
        raw_committed_at=first,
        raw_snapshot_id=1,
    )
    _run_current(lake, target)
    insert_version(
        lake,
        "payment_attempt",
        attempt_values("a1", status="charged"),
        source_lsn=7,
        kafka_ts=second,
        raw_committed_at=second,
        raw_snapshot_id=2,
    )
    _run_current(lake, target)
    rows = trino.query(
        f"SELECT status FROM {qualified('core', 'attempt_current', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert rows == [("authorizing",)]  # one row; the version delivered first wins, like cdc_dedup


def test_late_commit_old_kafka_ts(perf_env) -> None:
    lake, target = perf_env
    insert_version(
        lake,
        "payment_attempt",
        attempt_values("a1"),
        source_lsn=1,
        kafka_ts=_T0,
        raw_committed_at=_T0,
        raw_snapshot_id=1,
    )
    _run_current(lake, target)
    # The sink commits late: an old kafka_ts (before the first version) in a newer snapshot.
    committed = _T0 + timedelta(hours=1)
    insert_version(
        lake,
        "payment_attempt",
        attempt_values("a1", status="charged"),
        source_lsn=4,
        kafka_ts=_T0 - timedelta(minutes=30),
        raw_committed_at=committed,
        raw_snapshot_id=2,
    )
    _run_current(lake, target)
    assert _current(lake)["a1"][0] == "charged"


def test_empty_target_then_data(perf_env) -> None:
    lake, target = perf_env
    _run_current(lake, target)  # events are empty: an empty table
    assert _current(lake) == {}
    _seed_three(lake)
    _run_current(lake, target)  # a NULL watermark must read everything, not nothing forever
    assert set(_current(lake)) == {"a1", "a2", "a3"}


def test_run_twice_is_idempotent(perf_env) -> None:
    lake, target = perf_env
    _seed_three(lake)
    insert_version(
        lake,
        "payment_intent",
        intent_values("pay_a1"),
        source_lsn=1,
        kafka_ts=_T0,
        raw_committed_at=_T0,
    )
    _run_current(lake, target)
    sql = "SELECT * FROM {t} ORDER BY 1, 2"
    first = [
        trino.query(sql.format(t=qualified("core", t, lake.prefix)), SETTINGS.trino_url)
        for t in ("attempt_current", "intent_current")
    ]
    _run_current(lake, target)
    second = [
        trino.query(sql.format(t=qualified("core", t, lake.prefix)), SETTINGS.trino_url)
        for t in ("attempt_current", "intent_current")
    ]
    assert first == second and first[0] and first[1]
