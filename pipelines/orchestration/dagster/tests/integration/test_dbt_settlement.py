"""Integration tests for dbt settlement_line, reference tables, and fee_minor macro (Task 9)."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import subprocess
import sys
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from support.lake import LakeFixture
from support.runid import new_run_id

from tohaku_lake import trino
from tohaku_lake.landing.ibis import SB_FIELDS
from tohaku_lake.landing.ingest import ingest_file
from tohaku_lake.landing.store import append_rows, ensure_tables, rest_catalog
from tohaku_lake.settings import Settings
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

SETTINGS = Settings.from_env()
REPO = Path(__file__).resolve().parents[5]
DBT_PROJECT = REPO / "pipelines" / "transform" / "dbt"
DBT_PROFILES = REPO / "pipelines" / "orchestration" / "dagster" / "dbt_profiles"

# Fixed table of cases matching simulator/tests/unit/test_connector_cost.py::test_fee_minor_rounds_half_up
FEE_CASES: tuple[tuple[int, str, int, int], ...] = (
    (1, "2.5000", 0, 0),
    (20, "2.5000", 0, 1),
    (60, "2.5000", 0, 2),
    (1000, "2.0000", 25, 45),
    (0, "2.0000", 25, 25),
    (150000, "1.8500", 500, 3275),
    (50, "0.9999", 0, 0),
    (50, "1.0001", 0, 1),
    (1999999999, "2.6000", 1500, 52001500),
)


def _sb_line(
    tx_id: str,
    *,
    event_code: str = "I0001",
    direction: str = "CR",
    gross: str = "10000",
    currency: str = "VND",
    fee: str = "200",
    completed_at: str = "2026-04-01T01:00:00Z",
    parent_ref: str = "",
) -> str:
    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_NONNUMERIC, lineterminator="")
    writer.writerow(
        [
            "SB",
            tx_id,
            "",
            parent_ref,
            "TXN" if parent_ref else "",
            event_code,
            "2026-04-01T00:00:00Z",
            completed_at,
            direction,
            gross,
            currency,
            "DR",
            fee,
            currency,
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
        ]
    )
    return buf.getvalue()


def _make_stl(
    *,
    batch_id: str,
    part: int,
    sb_raw_lines: list[str],
    sf: tuple[int, int, int],
    sc: int | None = None,
    truncate_lines: int | None = None,
) -> bytes:
    file_name = f"STL-{batch_id}.{part:02d}.002.CSV"
    batch_date = f"{batch_id[:4]}-{batch_id[4:6]}-{batch_id[6:8]}"
    part_str = f"{part:02d}"
    count = len(sb_raw_lines) if sc is None else sc

    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_NONNUMERIC, lineterminator="\n")
    writer.writerow(["RH", batch_date, "ibis", "STL", "002"])
    writer.writerow(["FH", file_name, part_str, batch_date])
    writer.writerow(["SH", batch_date, part_str])
    writer.writerow(["CH", *SB_FIELDS])
    emitted = sb_raw_lines if truncate_lines is None else sb_raw_lines[:truncate_lines]
    for raw in emitted:
        buf.write(raw + "\n")
    writer.writerow(["SF", *sf])
    writer.writerow(["SC", count])
    writer.writerow(["RF", *sf])
    writer.writerow(["RC", count])
    writer.writerow(["FF", count])
    return buf.getvalue().encode("utf-8")


def _write_file(path: Path, data: bytes, delivered_at: datetime) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    ts = delivered_at.astimezone(UTC).timestamp()
    os.utime(path, (ts, ts))
    return path


def _dbt(
    lake: LakeFixture,
    target_dir: Path,
    *args: str,
    variables: dict | None = None,
    include_schema_prefix: bool = True,
    check: bool = True,
) -> str:
    merged_vars: dict = dict(variables or {})
    if include_schema_prefix:
        merged_vars.setdefault("schema_prefix", lake.prefix)
    cmd = [
        str(Path(sys.executable).parent / "dbt"),
        *args,
        "--project-dir",
        str(DBT_PROJECT),
        "--profiles-dir",
        str(DBT_PROFILES),
        "--no-partial-parse",
        "--target-path",
        str(target_dir),
        "--log-path",
        str(target_dir / "logs"),
    ]
    if merged_vars:
        cmd.extend(["--vars", json.dumps(merged_vars)])
    if "+settlement_line" in args and "--exclude" not in args:
        cmd.extend(["--exclude", "payment_attempt", "stg_payment_attempt"])
    result = subprocess.run(cmd, capture_output=True, text=True, cwd=DBT_PROJECT)
    output = f"{result.stdout}\n{result.stderr}"
    if check:
        assert result.returncode == 0, f"dbt {args} failed:\n{output}"
    return output


@pytest.fixture
def lake_env(tmp_path: Path) -> Iterator[tuple[LakeFixture, object, Path, Path]]:
    fixture = LakeFixture(new_run_id())
    fixture.create_namespaces()
    catalog = rest_catalog(settings=SETTINGS)
    ensure_tables(catalog, fixture.raw_namespace)
    landing_root = tmp_path / "landing"
    target_dir = tmp_path / "dbt_target"
    try:
        yield fixture, catalog, landing_root, target_dir
    finally:
        fixture.drop_namespaces()


def _seed_reference_snapshots(
    catalog: object, raw_ns: str, landing_root: Path, delivered_at: datetime
) -> None:
    cost_path = _write_file(
        landing_root / "reference" / "connector_cost" / "connector_cost_20260401.csv",
        (
            b"connector,card_scheme,region_type,card_funding,pricing_model,expected_fee_pct,interchange_pct,scheme_fee_pct,markup_pct,"
            b"expected_fixed_fee_minor,fx_fee_pct,chargeback_fee_minor,currency,settlement_delay_days,new_merchant_delay_days,day_cutoff_tz,effective_from,"
            b"effective_to,data_origin\n"
            b"ibis,Visa,,,BLENDED,2.1000,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2025-10-01,2026-04-01,reference_pattern\n"
            b"ibis,Visa,,,BLENDED,2.2500,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,reference_pattern\n"
            b"ibis,Mastercard,,,BLENDED,2.3500,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,reference_pattern\n"
            b"ibis,JCB,,,BLENDED,2.6000,,,,1500,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,simulated\n"
            b"ibis,Napas,,,BLENDED,1.6500,,,,500,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,simulated\n"
        ),
        delivered_at,
    )
    cal_path = _write_file(
        landing_root / "reference" / "business_calendar" / "business_calendar_20260401.csv",
        (
            b"date,is_business_day,holiday_name,data_origin\n"
            b"2026-04-01,true,,simulated\n"
            b"2026-04-30,false,Reunification Day,simulated\n"
        ),
        delivered_at,
    )
    ingest_file(catalog, raw_ns, landing_root, cost_path, delivered_at + timedelta(minutes=1))
    ingest_file(catalog, raw_ns, landing_root, cal_path, delivered_at + timedelta(minutes=1))


def test_correction_replaces_whole_batch(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    t_orig = datetime(2026, 4, 1, 23, 0, tzinfo=UTC)  # 2026-04-02 06:00 VN
    t_corr = datetime(2026, 4, 2, 5, 0, tzinfo=UTC)  # 2026-04-02 12:00 VN

    orig = _make_stl(
        batch_id="20260402",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_orig_only", gross="10000", fee="200"),
            _sb_line("tx_shared", gross="20000", fee="400", completed_at="2026-04-01T01:00:00Z"),
            _sb_line("payout_orig", event_code="I0400", direction="DR", gross="29400", fee="0"),
        ],
        sf=(30000, 29400, 600),
    )
    corr = _make_stl(
        batch_id="20260402",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_shared", gross="20000", fee="400", completed_at="2026-04-01T02:00:00Z"),
            _sb_line("tx_corr_new", gross="50000", fee="1000"),
            _sb_line("payout_corr", event_code="I0400", direction="DR", gross="68600", fee="0"),
        ],
        sf=(70000, 68600, 1400),
    )

    p1 = _write_file(root / "ibis" / "orig" / "STL-20260402.01.002.CSV", orig, t_orig)
    ingest_file(catalog, lake.raw_namespace, root, p1, t_orig + timedelta(minutes=1))
    p2 = _write_file(root / "ibis" / "corr" / "STL-20260402.01.002.CSV", corr, t_corr)
    ingest_file(catalog, lake.raw_namespace, root, p2, t_corr + timedelta(minutes=1))

    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "+settlement_line",
        "connector_cost",
        "business_calendar",
        variables={"as_of": "2026-05-15"},
    )

    rows = trino.query(
        f"SELECT external_ref, gross_minor, fee_total_minor, net_minor, delivered_at "
        f"FROM {qualified('core', 'settlement_line', lake.prefix)} ORDER BY line_no",
        SETTINGS.trino_url,
    )
    assert [r[0] for r in rows] == ["tx_shared", "tx_corr_new", "payout_corr"]
    assert all(r[4].astimezone(UTC) == t_corr for r in rows)


def test_single_part_correction_drops_old_second_part(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    t_p1 = datetime(2026, 4, 2, 23, 0, tzinfo=UTC)
    t_p2 = datetime(2026, 4, 2, 23, 5, tzinfo=UTC)
    t_corr = datetime(2026, 4, 3, 4, 0, tzinfo=UTC)

    orig_p1 = _make_stl(
        batch_id="20260403",
        part=1,
        sb_raw_lines=[_sb_line("tx_p1_old", gross="10000", fee="200")],
        sf=(10000, 0, 200),
    )
    orig_p2 = _make_stl(
        batch_id="20260403",
        part=2,
        sb_raw_lines=[
            _sb_line("tx_p2_old", gross="20000", fee="400"),
            _sb_line("payout_old", event_code="I0400", direction="DR", gross="29400", fee="0"),
        ],
        sf=(20000, 29400, 400),
    )
    corr_p1 = _make_stl(
        batch_id="20260403",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_corr_only", gross="15000", fee="300"),
            _sb_line("payout_corr", event_code="I0400", direction="DR", gross="14700", fee="0"),
        ],
        sf=(15000, 14700, 300),
    )

    for sub, name, data, dt in (
        ("v1", "STL-20260403.01.002.CSV", orig_p1, t_p1),
        ("v1", "STL-20260403.02.002.CSV", orig_p2, t_p2),
        ("v2", "STL-20260403.01.002.CSV", corr_p1, t_corr),
    ):
        path = _write_file(root / "ibis" / sub / name, data, dt)
        ingest_file(catalog, lake.raw_namespace, root, path, dt + timedelta(minutes=1))

    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "+settlement_line",
        "connector_cost",
        "business_calendar",
        variables={"as_of": "2026-05-15"},
    )

    rows = trino.query(
        f"SELECT part, external_ref FROM {qualified('core', 'settlement_line', lake.prefix)} ORDER BY part, line_no",
        SETTINGS.trino_url,
    )
    assert rows == [(1, "tx_corr_only"), (1, "payout_corr")]


def test_correction_with_earlier_mtime_still_wins_by_delivered_at(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    t_early = datetime(2026, 4, 3, 23, 0, tzinfo=UTC)
    t_late = datetime(2026, 4, 4, 3, 0, tzinfo=UTC)

    early_file = _make_stl(
        batch_id="20260404",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_early", gross="10000", fee="200"),
            _sb_line("payout_early", event_code="I0400", direction="DR", gross="9800", fee="0"),
        ],
        sf=(10000, 9800, 200),
    )
    late_file = _make_stl(
        batch_id="20260404",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_late_wins", gross="30000", fee="600"),
            _sb_line("payout_late", event_code="I0400", direction="DR", gross="29400", fee="0"),
        ],
        sf=(30000, 29400, 600),
    )

    # Reverse ingestion order: ingest newer delivered_at FIRST, older delivered_at SECOND.
    p_late = _write_file(root / "ibis" / "late" / "STL-20260404.01.002.CSV", late_file, t_late)
    ingest_file(catalog, lake.raw_namespace, root, p_late, datetime(2026, 4, 5, 0, 0, tzinfo=UTC))

    p_early = _write_file(root / "ibis" / "early" / "STL-20260404.01.002.CSV", early_file, t_early)
    ingest_file(catalog, lake.raw_namespace, root, p_early, datetime(2026, 4, 5, 1, 0, tzinfo=UTC))

    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "+settlement_line",
        "connector_cost",
        "business_calendar",
        variables={"as_of": "2026-05-15"},
    )

    refs = [
        r[0]
        for r in trino.query(
            f"SELECT external_ref FROM {qualified('core', 'settlement_line', lake.prefix)} ORDER BY line_no",
            SETTINGS.trino_url,
        )
    ]
    assert refs == ["tx_late_wins", "payout_late"]


def test_file_delivered_after_as_of_is_invisible(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    # 2026-04-10 23:59:59 VN == 2026-04-10 16:59:59 UTC (visible at as_of=2026-04-10)
    # 2026-04-11 00:00:00 VN == 2026-04-10 17:00:00 UTC (invisible at as_of=2026-04-10, visible at 2026-04-11)
    t_before_cutoff = datetime(2026, 4, 10, 16, 59, 59, tzinfo=UTC)
    t_after_cutoff = datetime(2026, 4, 10, 17, 0, 0, tzinfo=UTC)

    f1 = _make_stl(
        batch_id="20260410",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_apr10", gross="10000", fee="200"),
            _sb_line("payout_apr10", event_code="I0400", direction="DR", gross="9800", fee="0"),
        ],
        sf=(10000, 9800, 200),
    )
    f2_corr = _make_stl(
        batch_id="20260410",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_apr10_corr", gross="20000", fee="400"),
            _sb_line(
                "payout_apr10_corr", event_code="I0400", direction="DR", gross="19600", fee="0"
            ),
        ],
        sf=(20000, 19600, 400),
    )

    p1 = _write_file(root / "ibis" / "b1" / "STL-20260410.01.002.CSV", f1, t_before_cutoff)
    p2 = _write_file(root / "ibis" / "b2" / "STL-20260410.01.002.CSV", f2_corr, t_after_cutoff)
    ingest_file(catalog, lake.raw_namespace, root, p1, datetime(2026, 4, 12, 0, 0, tzinfo=UTC))
    ingest_file(catalog, lake.raw_namespace, root, p2, datetime(2026, 4, 12, 0, 1, tzinfo=UTC))

    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "+settlement_line",
        "connector_cost",
        "business_calendar",
        variables={"as_of": "2026-04-10"},
    )
    refs_apr10 = [
        r[0]
        for r in trino.query(
            f"SELECT external_ref FROM {qualified('core', 'settlement_line', lake.prefix)} ORDER BY line_no",
            SETTINGS.trino_url,
        )
    ]
    assert refs_apr10 == ["tx_apr10", "payout_apr10"]

    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "+settlement_line",
        "connector_cost",
        "business_calendar",
        variables={"as_of": "2026-04-11"},
    )
    refs_apr11 = [
        r[0]
        for r in trino.query(
            f"SELECT external_ref FROM {qualified('core', 'settlement_line', lake.prefix)} ORDER BY line_no",
            SETTINGS.trino_url,
        )
    ]
    assert refs_apr11 == ["tx_apr10_corr", "payout_apr10_corr"]


def test_rejected_file_never_current(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    t_good = datetime(2026, 4, 5, 23, 0, tzinfo=UTC)
    t_bad = datetime(2026, 4, 6, 5, 0, tzinfo=UTC)

    good = _make_stl(
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_good_kept", gross="10000", fee="200"),
            _sb_line("payout_good", event_code="I0400", direction="DR", gross="9800", fee="0"),
        ],
        sf=(10000, 9800, 200),
    )
    truncated = _make_stl(
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_truncated_1", gross="10000", fee="200"),
            _sb_line("tx_truncated_2", gross="20000", fee="400"),
        ],
        sf=(30000, 0, 600),
        truncate_lines=1,
    )

    p_good = _write_file(root / "ibis" / "good" / "STL-20260406.01.002.CSV", good, t_good)
    p_bad = _write_file(root / "ibis" / "bad" / "STL-20260406.01.002.CSV", truncated, t_bad)
    assert ingest_file(catalog, lake.raw_namespace, root, p_good, t_good).status == "loaded"
    assert ingest_file(catalog, lake.raw_namespace, root, p_bad, t_bad).status == "rejected"

    # Also simulate an unmatched rejected file whose lines might somehow exist in raw.ibis_stl_line
    # without status='loaded' in raw.landing_file.
    rejected_hash = hashlib.sha256(truncated).hexdigest()
    append_rows(
        catalog,
        lake.raw_namespace,
        "ibis_stl_line",
        [
            {
                "file_hash": rejected_hash,
                "file_name": "STL-20260406.01.002.CSV",
                "line_no": 5,
                "raw_line": "SB,tx_rejected_phantom",
                "field_count": 21,
                "fields": [
                    "tx_rejected_phantom",
                    "",
                    "",
                    "",
                    "I0001",
                    "2026-04-06T00:00:00Z",
                    "2026-04-06T00:00:00Z",
                    "CR",
                    "99999",
                    "VND",
                    "DR",
                    "100",
                    "VND",
                    "",
                    "",
                    "",
                    "",
                    "",
                    "",
                    "",
                    "",
                ],
                "ingested_at": t_bad,
            }
        ],
    )

    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "+settlement_line",
        "connector_cost",
        "business_calendar",
        variables={"as_of": "2026-05-15"},
    )

    refs = [
        r[0]
        for r in trino.query(
            f"SELECT external_ref FROM {qualified('core', 'settlement_line', lake.prefix)} ORDER BY line_no",
            SETTINGS.trino_url,
        )
    ]
    assert refs == ["tx_good_kept", "payout_good"]


def test_parts_of_same_day_both_current(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    t_p1 = datetime(2026, 4, 6, 23, 0, tzinfo=UTC)
    t_p2 = datetime(2026, 4, 6, 23, 5, tzinfo=UTC)

    p1_bytes = _make_stl(
        batch_id="20260407",
        part=1,
        sb_raw_lines=[_sb_line("tx_part1", gross="10000", fee="200")],
        sf=(10000, 0, 200),
    )
    p2_bytes = _make_stl(
        batch_id="20260407",
        part=2,
        sb_raw_lines=[
            _sb_line("tx_part2", gross="20000", fee="400"),
            _sb_line("payout_part2", event_code="I0400", direction="DR", gross="29400", fee="0"),
        ],
        sf=(20000, 29400, 400),
    )

    p1 = _write_file(root / "ibis" / "STL-20260407.01.002.CSV", p1_bytes, t_p1)
    p2 = _write_file(root / "ibis" / "STL-20260407.02.002.CSV", p2_bytes, t_p2)
    ingest_file(catalog, lake.raw_namespace, root, p1, t_p1 + timedelta(minutes=1))
    ingest_file(catalog, lake.raw_namespace, root, p2, t_p2 + timedelta(minutes=1))

    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "+settlement_line",
        "connector_cost",
        "business_calendar",
        variables={"as_of": "2026-05-15"},
    )

    rows = trino.query(
        f"SELECT part, external_ref FROM {qualified('core', 'settlement_line', lake.prefix)} ORDER BY part, line_no",
        SETTINGS.trino_url,
    )
    assert rows == [(1, "tx_part1"), (2, "tx_part2"), (2, "payout_part2")]


def test_physical_duplicates_collapsed(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    t_deliv = datetime(2026, 4, 7, 23, 0, tzinfo=UTC)

    stl_bytes = _make_stl(
        batch_id="20260408",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_dup_1", gross="10000", fee="200"),
            _sb_line("payout_dup", event_code="I0400", direction="DR", gross="9800", fee="0"),
        ],
        sf=(10000, 9800, 200),
    )
    path = _write_file(root / "ibis" / "STL-20260408.01.002.CSV", stl_bytes, t_deliv)
    file_hash = hashlib.sha256(stl_bytes).hexdigest()

    # Simulate a crash after writing ibis_stl_line before landing_file was written, followed by retry.
    append_rows(
        catalog,
        lake.raw_namespace,
        "ibis_stl_line",
        [
            {
                "file_hash": file_hash,
                "file_name": "STL-20260408.01.002.CSV",
                "line_no": 5,
                "raw_line": "SB,tx_dup_1",
                "field_count": 21,
                "fields": [
                    "tx_dup_1",
                    "",
                    "",
                    "",
                    "I0001",
                    "2026-04-08T00:00:00Z",
                    "2026-04-08T00:00:00Z",
                    "CR",
                    "10000",
                    "VND",
                    "DR",
                    "200",
                    "VND",
                    "",
                    "",
                    "",
                    "",
                    "",
                    "",
                    "",
                    "",
                ],
                "ingested_at": t_deliv,
            }
        ],
    )
    ingest_file(catalog, lake.raw_namespace, root, path, t_deliv + timedelta(minutes=5))

    raw_line_count = trino.query(
        f"SELECT count(*) FROM {qualified('raw', 'ibis_stl_line', lake.prefix)} WHERE line_no = 5",
        SETTINGS.trino_url,
    )[0][0]
    assert raw_line_count == 2

    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "+settlement_line",
        "connector_cost",
        "business_calendar",
        variables={"as_of": "2026-05-15"},
    )
    _dbt(
        lake,
        target_dir,
        "test",
        "--select",
        "settlement_line",
        variables={"as_of": "2026-05-15", "ci_guards": True},
    )

    rows = trino.query(
        f"SELECT external_ref, line_no FROM {qualified('core', 'settlement_line', lake.prefix)} ORDER BY line_no",
        SETTINGS.trino_url,
    )
    assert rows == [("tx_dup_1", 5), ("payout_dup", 6)]


def test_bad_rows_excluded(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    t_deliv = datetime(2026, 4, 8, 23, 0, tzinfo=UTC)

    bad_empty_fields = '"SB","unbalanced_quote_row'
    bad_short = '"SB","bad_short","only_two_fields"'
    bad_non_int = _sb_line("bad_non_int", gross="12.50", fee="100")
    bad_neg = _sb_line("bad_neg", gross="-500", fee="100")
    bad_dir = _sb_line("bad_dir", direction="XX", gross="500", fee="10")
    good_tx = _sb_line("tx_valid", gross="10000", fee="200")
    good_payout = _sb_line(
        "payout_valid", event_code="I0400", direction="DR", gross="9800", fee="0"
    )

    stl_bytes = _make_stl(
        batch_id="20260409",
        part=1,
        sb_raw_lines=[
            bad_empty_fields,
            bad_short,
            bad_non_int,
            bad_neg,
            bad_dir,
            good_tx,
            good_payout,
        ],
        sf=(10000, 9800, 200),
        sc=7,
    )
    path = _write_file(root / "ibis" / "STL-20260409.01.002.CSV", stl_bytes, t_deliv)
    res = ingest_file(catalog, lake.raw_namespace, root, path, t_deliv + timedelta(minutes=1))
    assert res.status == "loaded"
    assert res.bad_rows == 5

    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "+settlement_line",
        "connector_cost",
        "business_calendar",
        variables={"as_of": "2026-05-15"},
    )

    rows = trino.query(
        f"SELECT external_ref, gross_minor, fee_total_minor, net_minor "
        f"FROM {qualified('core', 'settlement_line', lake.prefix)} ORDER BY line_no",
        SETTINGS.trino_url,
    )
    assert rows == [("tx_valid", 10000, 200, 9800), ("payout_valid", -9800, 0, -9800)]


def test_cr_dr_sign(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    t_deliv = datetime(2026, 4, 11, 23, 0, tzinfo=UTC)

    stl_bytes = _make_stl(
        batch_id="20260412",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_cr", event_code="I0001", direction="CR", gross="150000", fee="2700"),
            _sb_line("tx_dr", event_code="I0400", direction="DR", gross="147300", fee="0"),
        ],
        sf=(150000, 147300, 2700),
    )
    path = _write_file(root / "ibis" / "STL-20260412.01.002.CSV", stl_bytes, t_deliv)
    ingest_file(catalog, lake.raw_namespace, root, path, t_deliv + timedelta(minutes=1))

    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "+settlement_line",
        "connector_cost",
        "business_calendar",
        variables={"as_of": "2026-05-15"},
    )

    rows = trino.query(
        f"SELECT event_type, external_ref, gross_minor, fee_total_minor, net_minor, settlement_date, batch_id "
        f"FROM {qualified('core', 'settlement_line', lake.prefix)} ORDER BY line_no",
        SETTINGS.trino_url,
    )
    assert rows == [
        ("settled", "tx_cr", 150000, 2700, 147300, datetime(2026, 4, 12).date(), "20260412"),
        ("payout", "tx_dr", -147300, 0, -147300, datetime(2026, 4, 12).date(), "20260412"),
    ]


def test_fee_macro_matches_simulator(lake_env) -> None:
    lake, _catalog, _root, target_dir = lake_env
    selects = " UNION ALL ".join(
        f"SELECT {idx} AS idx, {{{{ fee_minor('CAST({gross} AS bigint)', \"DECIMAL '{pct}'\", 'CAST({fixed} AS bigint)') }}}} AS fee"
        for idx, (gross, pct, fixed, _expected) in enumerate(FEE_CASES)
    )
    output = _dbt(
        lake,
        target_dir,
        "show",
        "--inline",
        selects,
        "--output",
        "json",
        "--limit",
        str(len(FEE_CASES)),
    )
    start = output.find("{")
    end = output.rfind("}")
    assert start != -1 and end != -1, output
    payload = json.loads(output[start : end + 1])
    by_idx = {int(row["idx"]): int(row["fee"]) for row in payload["show"]}
    for idx, (_gross, _pct, _fixed, expected) in enumerate(FEE_CASES):
        assert by_idx[idx] == expected, f"case {idx}: got {by_idx[idx]} != expected {expected}"


def test_as_of_required_and_reference_tables_and_ci_guards(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    t_snap1 = datetime(2026, 4, 1, 23, 0, tzinfo=UTC)  # 2026-04-02 VN
    t_snap2 = datetime(2026, 4, 20, 23, 0, tzinfo=UTC)  # 2026-04-21 VN

    _seed_reference_snapshots(catalog, lake.raw_namespace, root, t_snap1)
    # Newer snapshot after 2026-04-10 that must be invisible when as_of = 2026-04-10
    cost_v2 = _write_file(
        root / "reference" / "connector_cost" / "connector_cost_20260421.csv",
        (
            b"connector,card_scheme,region_type,card_funding,pricing_model,expected_fee_pct,interchange_pct,scheme_fee_pct,markup_pct,"
            b"expected_fixed_fee_minor,fx_fee_pct,chargeback_fee_minor,currency,settlement_delay_days,new_merchant_delay_days,day_cutoff_tz,effective_from,"
            b"effective_to,data_origin\n"
            b"ibis,Visa,,,BLENDED,2.9900,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,reference_pattern\n"
        ),
        t_snap2,
    )
    cal_v2 = _write_file(
        root / "reference" / "business_calendar" / "business_calendar_20260421.csv",
        (b"date,is_business_day,holiday_name,data_origin\n2026-04-21,true,,simulated\n"),
        t_snap2,
    )
    ingest_file(catalog, lake.raw_namespace, root, cost_v2, t_snap2 + timedelta(minutes=1))
    ingest_file(catalog, lake.raw_namespace, root, cal_v2, t_snap2 + timedelta(minutes=1))

    # 1. dbt parse without as_of succeeds
    _dbt(lake, target_dir, "parse", include_schema_prefix=False)

    # 2. dbt build --select tag:recon without as_of (or blank/bad as_of) MUST fail
    for bad_vars in ({}, {"as_of": ""}, {"as_of": "not-a-date"}, {"as_of": "2026/05/15"}):
        err_out = _dbt(
            lake,
            target_dir,
            "build",
            "--select",
            "tag:recon",
            variables=bad_vars,
            check=False,
        )
        assert "as_of" in err_out, err_out

    # 3. Build as of 2026-04-10: sees snapshot 1 only, checks types
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-10"},
    )

    cost_tbl = qualified("core", "connector_cost", lake.prefix)
    cal_tbl = qualified("core", "business_calendar", lake.prefix)

    cost_types = trino.query(
        f"SELECT typeof(expected_fee_pct), typeof(expected_fixed_fee_minor), "
        f"typeof(settlement_delay_days), typeof(effective_from), typeof(effective_to) "
        f"FROM {cost_tbl} LIMIT 1",
        SETTINGS.trino_url,
    )[0]
    assert cost_types == ("decimal(9,4)", "bigint", "integer", "date", "date")
    assert trino.query(f"SELECT count(*) FROM {cost_tbl}", SETTINGS.trino_url)[0][0] == 5

    cal_types = trino.query(
        f'SELECT typeof("date"), typeof(is_business_day) FROM {cal_tbl} LIMIT 1',
        SETTINGS.trino_url,
    )[0]
    assert cal_types == ("date", "boolean")
    assert trino.query(f"SELECT count(*) FROM {cal_tbl}", SETTINGS.trino_url)[0][0] == 2

    # 4. Build as of 2026-04-25: sees snapshot 2
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-25"},
    )
    assert trino.query(f"SELECT count(*) FROM {cost_tbl}", SETTINGS.trino_url)[0][0] == 1
    assert (
        str(trino.query(f"SELECT expected_fee_pct FROM {cost_tbl}", SETTINGS.trino_url)[0][0])
        == "2.9900"
    )

    # 5. SCD2 overlap test catches overlapping rows in connector_cost
    trino.execute(
        f"INSERT INTO {cost_tbl} VALUES "
        "('ibis', 'Visa', NULL, NULL, 'BLENDED', DECIMAL '2.1000', NULL, NULL, NULL, 1000, DECIMAL '0', 0, "
        "'VND', 3, 7, 'Asia/Ho_Chi_Minh', DATE '2026-03-15', DATE '2026-04-10', 'simulated', "
        "TIMESTAMP '2026-04-21 00:00:00 UTC')",
        SETTINGS.trino_url,
    )
    overlap_out = _dbt(
        lake,
        target_dir,
        "test",
        "--select",
        "connector_cost",
        variables={"as_of": "2026-04-25"},
        check=False,
    )
    assert "scd2_no_overlap" in overlap_out and "FAIL 1" in overlap_out, overlap_out

    # Restore clean connector_cost and verify ci_guards card_network check against core.stg_payment_attempt
    _dbt(
        lake,
        target_dir,
        "run",
        "--select",
        "connector_cost",
        variables={"as_of": "2026-04-10"},
    )
    stg_tbl = qualified("core", "stg_payment_attempt", lake.prefix)
    trino.execute(
        f"CREATE TABLE {stg_tbl} (attempt_id varchar, connector varchar, status varchar, card_network varchar, currency varchar)",
        SETTINGS.trino_url,
    )
    trino.execute(
        f"INSERT INTO {stg_tbl} VALUES ('att_1', 'ibis', 'charged', 'Visa', 'VND'), ('att_2', 'kestrel', 'charged', 'Amex', 'USD')",
        SETTINGS.trino_url,
    )
    _dbt(
        lake,
        target_dir,
        "test",
        "--select",
        "connector_cost",
        variables={"as_of": "2026-04-10", "ci_guards": True},
    )

    trino.execute(
        f"INSERT INTO {stg_tbl} VALUES ('att_3', 'ibis', 'charged', 'Amex', 'VND')",
        SETTINGS.trino_url,
    )
    missing_cost_out = _dbt(
        lake,
        target_dir,
        "test",
        "--select",
        "connector_cost",
        "--indirect-selection",
        "eager",
        variables={"as_of": "2026-04-10", "ci_guards": True},
        check=False,
    )
    assert "ibis_card_network_has_cost" in missing_cost_out and "FAIL 1" in missing_cost_out, (
        missing_cost_out
    )


def test_settlement_line_v2_event_codes_rejected_and_two_runs(lake_env) -> None:
    """Spec 2026-12-10 Lát A §5.1: code map, signs, refs, per-currency payout, rejected view."""
    lake, catalog, root, target_dir = lake_env
    delivered = datetime(2026, 4, 1, 23, 0, tzinfo=UTC)
    _seed_reference_snapshots(catalog, lake.raw_namespace, root, delivered)
    lines = [
        _sb_line("ctx_1", gross="100000", fee="3250"),
        _sb_line(
            "rf_1", event_code="I0002", direction="DR", gross="40000", fee="0", parent_ref="ctx_1"
        ),
        _sb_line(
            "dp_1", event_code="I0003", direction="DR", gross="50000", fee="0", parent_ref="ctx_1"
        ),
        _sb_line(
            "dp_1", event_code="I0004", direction="DR", gross="0", fee="250000", parent_ref="ctx_1"
        ),
        _sb_line(
            "dp_1", event_code="I0005", direction="CR", gross="50000", fee="0", parent_ref="ctx_1"
        ),
        _sb_line("ctx_usd", gross="1000", currency="USD", fee="30"),
        _sb_line("odd_1", event_code="I9999", gross="10", fee="0"),
        # VND net = 100000 - 3250 - 40000 - 50000 - 250000 + 50000 = -193250 (payout CR);
        # USD net = 970; the unknown-code line is outside settlement_line, so not in payout.
        _sb_line("", event_code="I0400", direction="CR", gross="193250", fee="0"),
        _sb_line("", event_code="I0400", direction="DR", gross="970", currency="USD", fee="0"),
    ]
    stl = _make_stl(
        batch_id="20260402",
        part=1,
        sb_raw_lines=lines,
        sf=(100000 + 50000 + 1000 + 10 + 193250, 40000 + 50000 + 970, 3250 + 250000 + 30),
    )
    path = _write_file(root / "ibis" / "STL-20260402.01.002.CSV", stl, delivered)
    ingest_file(catalog, lake.raw_namespace, root, path, delivered + timedelta(minutes=2))

    build = (
        "build",
        "--select",
        "+settlement_line",
        "settlement_line_rejected",
        "settlement_batch",
        "connector_cost",
        "business_calendar",
    )
    out = _dbt(lake, target_dir, *build, variables={"as_of": "2026-04-10"})
    assert "WARN" in out and "has_no_rows_settlement_line_rejected" in out
    # Ibis batches balance per currency now (one payout line per currency), so no payout warning.
    assert "batch_net_equals_payout" in out and "WARN 1 batch_net_equals_payout" not in out

    table = qualified("core", "settlement_line", lake.prefix)
    query = (
        f"SELECT event_type, external_ref, parent_ref, gross_minor, fee_total_minor, net_minor, "
        f"currency, fee_currency, net_currency, fee_interchange_minor, fx_rate FROM {table} ORDER BY line_no"
    )
    rows = trino.query(query, SETTINGS.trino_url)
    assert [r[:6] for r in rows] == [
        ("settled", "ctx_1", None, 100000, 3250, 96750),
        ("refund", "rf_1", "ctx_1", -40000, 0, -40000),
        ("chargeback", "dp_1", "ctx_1", -50000, 0, -50000),
        ("chargeback_fee", "dp_1", "ctx_1", 0, 250000, -250000),
        ("chargeback_reversal", "dp_1", "ctx_1", 50000, 0, 50000),
        ("settled", "ctx_usd", None, 1000, 30, 970),
        ("payout", None, None, 193250, 0, 193250),
        ("payout", None, None, -970, 0, -970),
    ]
    assert all(r[6] == r[7] == r[8] and r[9] is None and r[10] is None for r in rows)

    rejected = trino.query(
        f"SELECT event_code, external_ref, reject_reason "
        f"FROM {qualified('core', 'settlement_line_rejected', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert rejected == [("I9999", "odd_1", "unknown_event_code")]
    # No line lost: valid raw lines of the current batch = settlement_line + rejected.
    assert len(rows) + len(rejected) == len(lines)

    _dbt(lake, target_dir, *build, variables={"as_of": "2026-04-10"})
    assert trino.query(query, SETTINGS.trino_url) == rows


# ---------------------------------------------------------------------------------------------
# Kestrel and Heron staging (Lát B Task 11). Written for the shared Trino; run with the lake suite.
# ---------------------------------------------------------------------------------------------

KESTREL_HEADER = (
    "Company Account,Merchant Account,Psp Reference,Merchant Reference,Payment Method,Creation Date,"
    "Type,Modification Reference,Gross Currency,Gross Debit (GC),Gross Credit (GC),Exchange Rate,"
    "Net Currency,Net Debit (NC),Net Credit (NC),Commission (NC),Markup (NC),Scheme Fees (NC),"
    "Interchange (NC),Payment Method Variant,Modification Merchant Reference,Batch Number,"
    "Reserved4,Reserved5,Reserved6,Reserved7,Reserved8,Reserved9,Reserved10"
)
HERON_HEADER = (
    "automatic_payout_id,automatic_payout_effective_at,balance_transaction_id,charge_id,source_id,"
    "payment_intent_id,reporting_category,description,gross,fee,net,currency,created,available_on,"
    "card_brand,card_country,card_funding"
)


def _k_row(
    typ: str,
    ref: str,
    *,
    parent: str = "",
    merchant: str = "m1",
    gross_dr: str = "",
    gross_cr: str = "",
    cur: str = "VND",
    rate: str = "",
    net_dr: str = "",
    net_cr: str = "",
    markup: str = "",
    scheme: str = "",
    interchange: str = "",
    batch: str = "7",
) -> str:
    fields = [
        "KestrelPSP", merchant, parent, "", "visa", "2026-04-01T01:00:00Z", typ, ref, cur,
        gross_dr, gross_cr, rate, "VND", net_dr, net_cr, "", markup, scheme, interchange, "", "",
        batch, "", "", "", "", "", "", "",
    ]  # fmt: skip
    return ",".join(fields)


def _k_file(rows: list[str]) -> bytes:
    return ("\n".join([KESTREL_HEADER, *rows]) + "\n").encode()


def _h_row(
    payout: str,
    bt: str,
    charge: str,
    source: str,
    cat: str,
    gross: str,
    fee: str,
    net: str,
    cur: str,
) -> str:
    return (
        f"{payout},2026-04-03 00:00:00,{bt},{charge},{source},,{cat},{cat} {source},{gross},{fee},{net},"
        f"{cur},2026-04-01 01:00:00,2026-04-03,visa,,"
    )


def _h_file(rows: list[str]) -> bytes:
    return ("\n".join([HERON_HEADER, *rows]) + "\n").encode()


def _put(
    catalog, lake, root: Path, folder: str, name: str, data: bytes, delivered: datetime
) -> None:
    path = _write_file(root / folder / name, data, delivered)
    ingest_file(catalog, lake.raw_namespace, root, path, delivered + timedelta(minutes=2))


KESTREL_ROWS = [
    _k_row("Settled", "ctx_1", parent="psp_1", gross_cr="100000", net_cr="96750",
           interchange="1550", scheme="100", markup="1600"),
    _k_row("Settled", "ctx_usd", parent="psp_2", gross_cr="1000", cur="USD", rate="25000.0000",
           net_cr="240000", interchange="4000", scheme="2000", markup="4000"),
    _k_row("Refunded", "rf_1", parent="psp_1", gross_dr="40000", net_dr="40000"),
    _k_row("Chargeback", "dp_1", parent="psp_1", gross_dr="50000", net_dr="50000"),
    _k_row("Fee", "dp_1", parent="psp_1", gross_dr="0", net_dr="250000", markup="250000"),
    _k_row("ChargebackReversed", "dp_1", parent="psp_1", gross_cr="50000", net_cr="50000"),
    _k_row("ReserveAdjustment", "RSV-m1-2026-04-01", gross_dr="10000", net_dr="10000"),
    _k_row("Weird", "odd_1", gross_cr="10", net_cr="0"),
    # Σ net of the other lines = 96750 + 240000 - 40000 - 50000 - 250000 + 50000 - 10000.
    _k_row("MerchantPayout", "", merchant="", gross_dr="36750", net_dr="36750"),
]  # fmt: skip
KESTREL_QUERY = (
    "SELECT event_type, external_ref, parent_ref, merchant_ref, gross_minor, currency, "
    "fee_total_minor, fee_interchange_minor, fee_scheme_minor, fee_markup_minor, fee_currency, "
    "net_minor, net_currency, CAST(fx_rate AS varchar), batch_id, settlement_date, part "
    "FROM {table} ORDER BY line_no"
)
SELECT_ALL_SETTLEMENT = (
    "build", "--select", "stg_ibis_settlement_line", "stg_kestrel_settlement_line", "stg_heron_settlement_line",
    "settlement_line", "settlement_line_rejected", "settlement_batch", "business_calendar",
)  # fmt: skip


def test_kestrel_staging_mapping_signs_usd_fee_currency_and_batch(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    delivered = datetime(2026, 4, 2, 23, 0, tzinfo=UTC)
    _seed_reference_snapshots(catalog, lake.raw_namespace, root, delivered)
    _put(catalog, lake, root, "kestrel", "settlement_detail_report_2026-04-03.csv",
         _k_file(KESTREL_ROWS), delivered)  # fmt: skip
    out = _dbt(lake, target_dir, *SELECT_ALL_SETTLEMENT, variables={"as_of": "2026-04-10"})
    assert "WARN 1 batch_net_equals_payout" not in out
    assert "WARN 1 batch_complete_by_due_date" not in out

    rows = trino.query(
        KESTREL_QUERY.format(table=qualified("core", "settlement_line", lake.prefix)),
        SETTINGS.trino_url,
    )
    d = datetime(2026, 4, 3).date()
    assert rows == [
        ("settled", "ctx_1", "psp_1", "m1", 100000, "VND", 3250, 1550, 100, 1600, "VND", 96750, "VND", None, "7", d, 1),
        # USD row: fee in VND (fee_currency != currency), net from the file, rate from the file.
        ("settled", "ctx_usd", "psp_2", "m1", 1000, "USD", 10000, 4000, 2000, 4000, "VND", 240000, "VND", "25000.00000000", "7", d, 1),
        ("refund", "rf_1", "psp_1", "m1", -40000, "VND", 0, None, None, None, "VND", -40000, "VND", None, "7", d, 1),
        ("chargeback", "dp_1", "psp_1", "m1", -50000, "VND", 0, None, None, None, "VND", -50000, "VND", None, "7", d, 1),
        ("chargeback_fee", "dp_1", "psp_1", "m1", 0, "VND", 250000, 0, 0, 250000, "VND", -250000, "VND", None, "7", d, 1),
        ("chargeback_reversal", "dp_1", "psp_1", "m1", 50000, "VND", 0, None, None, None, "VND", 50000, "VND", None, "7", d, 1),
        ("reserve_adjustment", "RSV-m1-2026-04-01", None, "m1", -10000, "VND", 0, None, None, None, "VND", -10000, "VND", None, "7", d, 1),
        ("payout", None, None, None, -36750, "VND", 0, None, None, None, "VND", -36750, "VND", None, "7", d, 1),
    ]  # fmt: skip
    rejected = trino.query(
        f"SELECT event_code, external_ref FROM {qualified('core', 'settlement_line_rejected', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert rejected == [("Weird", "odd_1")]
    batch = trino.query(
        f"SELECT connector, batch_id, currency, net_total, payout_amount, batch_complete "
        f"FROM {qualified('core', 'settlement_batch', lake.prefix)} WHERE connector = 'kestrel'",
        SETTINGS.trino_url,
    )
    # Batch currency is the net currency: the USD row belongs to the VND batch.
    assert batch == [("kestrel", "7", "VND", 36750, 36750, True)]


def test_kestrel_split_batch_missing_payout_warns_then_completes(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    d1 = datetime(2026, 4, 2, 23, 0, tzinfo=UTC)
    _seed_reference_snapshots(catalog, lake.raw_namespace, root, d1)
    part1 = [KESTREL_ROWS[0], KESTREL_ROWS[2]]
    _put(catalog, lake, root, "kestrel", "settlement_detail_report_2026-04-03_part1.csv",
         _k_file(part1), d1)  # fmt: skip
    out = _dbt(lake, target_dir, *SELECT_ALL_SETTLEMENT, variables={"as_of": "2026-04-10"})
    assert "WARN 1 batch_complete_by_due_date" in out, out
    # Not yet due one business day after the settlement date: no warning at as_of 2026-04-03.
    early = _dbt(lake, target_dir, *SELECT_ALL_SETTLEMENT, variables={"as_of": "2026-04-03"})
    assert "WARN 1 batch_complete_by_due_date" not in early

    d2 = datetime(2026, 4, 3, 23, 0, tzinfo=UTC)
    payout = _k_row("MerchantPayout", "", merchant="", gross_dr="56750", net_dr="56750")
    _put(catalog, lake, root, "kestrel", "settlement_detail_report_2026-04-03_part2.csv",
         _k_file([payout]), d2)  # fmt: skip
    out = _dbt(lake, target_dir, *SELECT_ALL_SETTLEMENT, variables={"as_of": "2026-04-10"})
    assert "WARN 1 batch_complete_by_due_date" not in out and "WARN 1 batch_net" not in out
    batch = trino.query(
        f"SELECT batch_complete, payout_amount FROM {qualified('core', 'settlement_batch', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert batch == [(True, 56750)]  # 96750 - 40000


def test_kestrel_correction_replaces_unit_by_ibis_rule(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    d1 = datetime(2026, 4, 2, 23, 0, tzinfo=UTC)
    _seed_reference_snapshots(catalog, lake.raw_namespace, root, d1)
    old = [_k_row("Settled", "ctx_1", gross_cr="100000", net_cr="100000"),
           _k_row("MerchantPayout", "", gross_dr="100000", net_dr="100000")]  # fmt: skip
    new = [_k_row("Settled", "ctx_1", gross_cr="90000", net_cr="90000"),
           _k_row("MerchantPayout", "", gross_dr="90000", net_dr="90000")]  # fmt: skip
    _put(
        catalog, lake, root, "kestrel", "settlement_detail_report_2026-04-03.csv", _k_file(old), d1
    )
    _put(catalog, lake, root, "kestrel", "settlement_detail_report_2026-04-03.csv", _k_file(new),
         d1 + timedelta(days=1))  # fmt: skip
    _dbt(lake, target_dir, *SELECT_ALL_SETTLEMENT, variables={"as_of": "2026-04-10"})
    rows = trino.query(
        f"SELECT event_type, gross_minor FROM {qualified('core', 'settlement_line', lake.prefix)} ORDER BY line_no",
        SETTINGS.trino_url,
    )
    assert rows == [("settled", 90000), ("payout", -90000)]


HERON_ROWS = [
    _h_row("po_20260403_VND", "txn_1", "ch_1", "ctx_1", "charge", "100000", "3250", "96750", "VND"),
    _h_row("po_20260403_VND", "txn_2", "ch_1", "rf_1", "refund", "-40000", "0", "-40000", "VND"),
    _h_row("po_20260403_VND", "txn_3", "ch_1", "dp_1", "dispute", "-50000", "0", "-50000", "VND"),
    _h_row("po_20260403_VND", "txn_4", "ch_1", "dp_1", "fee", "0", "250000", "-250000", "VND"),
    _h_row("po_20260403_VND", "txn_5", "ch_1", "dp_1", "dispute_reversal", "50000", "0", "50000", "VND"),
    _h_row("po_20260403_USD", "txn_6", "ch_2", "ctx_usd", "charge", "10.00", "0.30", "9.70", "USD"),
]  # fmt: skip


def test_heron_staging_minor_units_signs_and_payout_per_id(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    delivered = datetime(2026, 4, 2, 23, 0, tzinfo=UTC)
    _seed_reference_snapshots(catalog, lake.raw_namespace, root, delivered)
    bad = _h_row("po_20260403_USD", "txn_x", "ch_3", "bad_1", "charge", "10.5", "0", "10.5", "USD")
    _put(catalog, lake, root, "heron", "payout_reconciliation_itemized_2026-04-03.csv",
         _h_file([*HERON_ROWS, bad]), delivered)  # fmt: skip
    out = _dbt(lake, target_dir, *SELECT_ALL_SETTLEMENT, variables={"as_of": "2026-04-10"})
    assert "WARN 1 batch_complete_by_due_date" not in out

    rows = trino.query(
        "SELECT event_type, external_ref, parent_ref, source_line_id, gross_minor, currency, "
        "fee_total_minor, fee_currency, net_minor, net_currency, batch_id "
        f"FROM {qualified('core', 'settlement_line', lake.prefix)} ORDER BY line_no",
        SETTINGS.trino_url,
    )
    assert rows == [
        (
            "settled",
            "ctx_1",
            "ch_1",
            "txn_1",
            100000,
            "VND",
            3250,
            "VND",
            96750,
            "VND",
            "po_20260403_VND",
        ),
        (
            "refund",
            "rf_1",
            "ch_1",
            "txn_2",
            -40000,
            "VND",
            0,
            "VND",
            -40000,
            "VND",
            "po_20260403_VND",
        ),
        (
            "chargeback",
            "dp_1",
            "ch_1",
            "txn_3",
            -50000,
            "VND",
            0,
            "VND",
            -50000,
            "VND",
            "po_20260403_VND",
        ),
        (
            "chargeback_fee",
            "dp_1",
            "ch_1",
            "txn_4",
            0,
            "VND",
            250000,
            "VND",
            -250000,
            "VND",
            "po_20260403_VND",
        ),
        (
            "chargeback_reversal",
            "dp_1",
            "ch_1",
            "txn_5",
            50000,
            "VND",
            0,
            "VND",
            50000,
            "VND",
            "po_20260403_VND",
        ),
        (
            "settled",
            "ctx_usd",
            "ch_2",
            "txn_6",
            1000,
            "USD",
            30,
            "USD",
            970,
            "USD",
            "po_20260403_USD",
        ),
    ]  # fmt: skip  (the USD line with one decimal is a bad line and never reaches the model)
    batch = trino.query(
        f"SELECT batch_id, currency, net_total, payout_amount, batch_complete "
        f"FROM {qualified('core', 'settlement_batch', lake.prefix)} WHERE connector = 'heron' ORDER BY batch_id",
        SETTINGS.trino_url,
    )
    assert batch == [
        ("po_20260403_USD", "USD", 970, 970, True),
        ("po_20260403_VND", "VND", -193250, -193250, True),
    ]


def test_heron_unknown_reporting_category_routed_to_rejected(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    delivered = datetime(2026, 4, 2, 23, 0, tzinfo=UTC)
    _seed_reference_snapshots(catalog, lake.raw_namespace, root, delivered)
    known = _h_row(
        "po_20260403_VND", "txn_1", "ch_1", "ctx_1", "charge", "100000", "3250", "96750", "VND"
    )
    unknown = _h_row(
        "po_20260403_VND",
        "txn_adj",
        "ch_1",
        "adj_1",
        "adjustment",
        "10000",
        "0",
        "10000",
        "VND",
    )
    _put(
        catalog,
        lake,
        root,
        "heron",
        "payout_reconciliation_itemized_2026-04-03.csv",
        _h_file([known, unknown]),
        delivered,
    )
    out = _dbt(lake, target_dir, *SELECT_ALL_SETTLEMENT, variables={"as_of": "2026-04-10"})
    assert "WARN" in out and "has_no_rows_settlement_line_rejected" in out, out

    refs = [
        r[0]
        for r in trino.query(
            f"SELECT external_ref FROM {qualified('core', 'settlement_line', lake.prefix)} ORDER BY line_no",
            SETTINGS.trino_url,
        )
    ]
    assert refs == ["ctx_1"]

    rejected = trino.query(
        f"SELECT connector, event_code, external_ref, reject_reason "
        f"FROM {qualified('core', 'settlement_line_rejected', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert rejected == [("heron", "adjustment", "adj_1", "unknown_event_code")]


def test_kestrel_heron_models_two_runs_same_result(lake_env) -> None:
    lake, catalog, root, target_dir = lake_env
    delivered = datetime(2026, 4, 2, 23, 0, tzinfo=UTC)
    _seed_reference_snapshots(catalog, lake.raw_namespace, root, delivered)
    _put(catalog, lake, root, "kestrel", "settlement_detail_report_2026-04-03.csv",
         _k_file(KESTREL_ROWS), delivered)  # fmt: skip
    _put(catalog, lake, root, "heron", "payout_reconciliation_itemized_2026-04-03.csv",
         _h_file(HERON_ROWS), delivered)  # fmt: skip

    def snapshot() -> dict[str, list]:
        return {
            m: trino.query(f"SELECT * FROM {qualified('core', m, lake.prefix)} ORDER BY 1, 2, 3, 4, 5, 6", SETTINGS.trino_url)
            for m in (
                "stg_kestrel_settlement_line",
                "stg_heron_settlement_line",
                "settlement_line",
                "settlement_line_rejected",
                "settlement_batch",
            )
        }  # fmt: skip

    # The staging models are views: materialise them in the core schema for the comparison.
    run = ("run", "--select", "stg_ibis_settlement_line", "stg_kestrel_settlement_line", "stg_heron_settlement_line",
           "settlement_line", "settlement_line_rejected", "settlement_batch", "business_calendar")  # fmt: skip
    _dbt(lake, target_dir, *run, variables={"as_of": "2026-04-10"})
    first = snapshot()
    assert all(first[m] for m in first)
    _dbt(lake, target_dir, *run, variables={"as_of": "2026-04-10"})
    assert snapshot() == first
