"""Integration tests for recon watermark, non-decreasing as_of, and status history (Task 11)."""

from __future__ import annotations

import csv
import io
import json
import os
import subprocess
import sys
import time
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import quote

import httpx
import pytest
import yaml
from support.lake import WAREHOUSE, LakeFixture
from support.runid import new_run_id

from tohaku_lake import trino
from tohaku_lake.landing.ibis import SB_FIELDS
from tohaku_lake.landing.ingest import ingest_file
from tohaku_lake.landing.store import ensure_tables, rest_catalog
from tohaku_lake.settings import Settings
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

SETTINGS = Settings.from_env()
REPO = Path(__file__).resolve().parents[5]
DBT_PROJECT = REPO / "pipelines" / "transform" / "dbt"
DBT_PROFILES = REPO / "pipelines" / "orchestration" / "dagster" / "dbt_profiles"

_PAYMENT_ATTEMPT_TYPE_MAP = yaml.safe_load(
    (DBT_PROJECT / "type_maps" / "payment_attempt.yml").read_text(encoding="utf-8")
)["sources"][0]["tables"][0]["meta"]["type_map"]

_VN_HOLIDAYS: dict[date, str] = {
    date(2026, 4, 26): "Hung Kings' Commemoration Day",
    date(2026, 4, 27): "Hung Kings' Commemoration Day (Observed)",
    date(2026, 4, 30): "Reunification Day",
    date(2026, 5, 1): "International Workers' Day",
}


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sb_line(
    tx_id: str,
    *,
    event_code: str = "I0001",
    direction: str = "CR",
    gross: str = "100000",
    currency: str = "VND",
    fee: str = "3250",
) -> str:
    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_NONNUMERIC, lineterminator="")
    writer.writerow(
        [
            "SB",
            tx_id,
            "",
            "",
            "",
            event_code,
            "2026-04-01T00:00:00Z",
            "2026-04-01T03:00:00Z",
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
) -> bytes:
    file_name = f"STL-{batch_id}.{part:02d}.002.CSV"
    batch_date = f"{batch_id[:4]}-{batch_id[4:6]}-{batch_id[6:8]}"
    part_str = f"{part:02d}"
    count = len(sb_raw_lines)

    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_NONNUMERIC, lineterminator="\n")
    writer.writerow(["RH", batch_date, "ibis", "STL", "002"])
    writer.writerow(["FH", file_name, part_str, batch_date])
    writer.writerow(["SH", batch_date, part_str])
    writer.writerow(["CH", *SB_FIELDS])
    for raw in sb_raw_lines:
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


def _dbt_cmd(
    lake: LakeFixture,
    target_dir: Path,
    *args: str,
    variables: dict | None = None,
) -> list[str]:
    merged_vars: dict = {"schema_prefix": lake.prefix, **(variables or {})}
    return [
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
        "--vars",
        json.dumps(merged_vars),
    ]


def _dbt(
    lake: LakeFixture,
    target_dir: Path,
    *args: str,
    variables: dict | None = None,
    check: bool = True,
) -> tuple[int, str]:
    cmd = _dbt_cmd(lake, target_dir, *args, variables=variables)
    result = subprocess.run(cmd, capture_output=True, text=True, cwd=DBT_PROJECT)
    output = f"{result.stdout}\n{result.stderr}"
    if check:
        assert result.returncode == 0, f"dbt {args} failed:\n{output}"
    return result.returncode, output


def _create_events_payment_attempt(lake: LakeFixture) -> None:
    events_ns = lake.namespaces[1]
    cols = [f'"{col["name"]}" {col["target_type"]}' for col in _PAYMENT_ATTEMPT_TYPE_MAP]
    cols.extend(
        [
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
    )
    trino.execute(
        f"CREATE TABLE IF NOT EXISTS iceberg.{events_ns}.payment_attempt ({', '.join(cols)})",
        SETTINGS.trino_url,
    )


def _insert_attempt(
    lake: LakeFixture,
    *,
    attempt_id: str,
    connector_transaction_id: str,
    status: str = "charged",
    amount: int = 100000,
    currency: str = "VND",
    connector: str = "ibis",
    card_network: str = "Visa",
    modified_at_utc: datetime,
    source_lsn: int,
) -> None:
    events_ns = lake.namespaces[1]
    mod_lit = modified_at_utc.replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S.%f")
    kafka_ts_lit = modified_at_utc.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f UTC")
    sql = (
        f"INSERT INTO iceberg.{events_ns}.payment_attempt ("
        "payment_id, merchant_id, attempt_id, status, amount, currency, "
        "connector, connector_transaction_id, modified_at, created_at, card_network, "
        "op, is_deleted, source_lsn, source_ts, source_txid, source_snapshot, "
        "kafka_offset, kafka_ts, raw_snapshot_id, raw_committed_at, events_loaded_at"
        ") VALUES ("
        f"{_sql_literal('pay_' + attempt_id)}, 'm_1', {_sql_literal(attempt_id)}, "
        f"{_sql_literal(status)}, {amount}, {_sql_literal(currency)}, "
        f"{_sql_literal(connector)}, {_sql_literal(connector_transaction_id)}, "
        f"TIMESTAMP '{mod_lit}', TIMESTAMP '{mod_lit}', {_sql_literal(card_network)}, "
        f"'u', false, {source_lsn}, TIMESTAMP '{mod_lit}', "
        f"1, 'false', {source_lsn}, CAST('{kafka_ts_lit}' AS timestamp(6) with time zone), "
        f"1, CAST('{kafka_ts_lit}' AS timestamp(6) with time zone), "
        f"CAST('{kafka_ts_lit}' AS timestamp(6) with time zone)"
        ")"
    )
    trino.execute(sql, SETTINGS.trino_url)


def _default_connector_cost_csv(*, include_amex: bool = False) -> bytes:
    lines = [
        "connector,card_scheme,region_type,card_funding,pricing_model,expected_fee_pct,interchange_pct,scheme_fee_pct,markup_pct,"
        "expected_fixed_fee_minor,fx_fee_pct,chargeback_fee_minor,currency,settlement_delay_days,new_merchant_delay_days,day_cutoff_tz,effective_from,"
        "effective_to,data_origin",
        "ibis,Visa,,,BLENDED,2.1000,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2025-10-01,2026-04-01,reference_pattern",
        "ibis,Visa,,,BLENDED,2.2500,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,reference_pattern",
    ]
    if include_amex:
        lines.append(
            "ibis,Amex,,,BLENDED,2.5000,,,,1000,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-04-01,,simulated"
        )
    return ("\n".join(lines) + "\n").encode("utf-8")


def _default_calendar_csv(start: date = date(2026, 4, 1), end: date = date(2026, 5, 31)) -> bytes:
    lines = ["date,is_business_day,holiday_name,data_origin"]
    cur = start
    while cur <= end:
        holiday = _VN_HOLIDAYS.get(cur, "")
        is_bday = "true" if (cur.weekday() < 5 and not holiday) else "false"
        lines.append(f"{cur.isoformat()},{is_bday},{holiday},simulated")
        cur += timedelta(days=1)
    return ("\n".join(lines) + "\n").encode("utf-8")


def _seed_refs(
    catalog: object,
    raw_ns: str,
    landing_root: Path,
    delivered_at: datetime,
    ingested_at: datetime | None = None,
) -> None:
    ing_at = ingested_at or (delivered_at + timedelta(minutes=1))
    cost_path = _write_file(
        landing_root / "reference" / "connector_cost" / "connector_cost_20260401.csv",
        _default_connector_cost_csv(),
        delivered_at,
    )
    cal_path = _write_file(
        landing_root / "reference" / "business_calendar" / "business_calendar_20260401.csv",
        _default_calendar_csv(),
        delivered_at,
    )
    ingest_file(catalog, raw_ns, landing_root, cost_path, ing_at)
    ingest_file(catalog, raw_ns, landing_root, cal_path, ing_at)


def _ingest_stl(
    catalog: object,
    raw_ns: str,
    root: Path,
    subdir: str,
    batch_id: str,
    part: int,
    sb_raw_lines: list[str],
    sf: tuple[int, int, int],
    delivered_at: datetime,
    ingested_at: datetime,
) -> None:
    file_name = f"STL-{batch_id}.{part:02d}.002.CSV"
    data = _make_stl(batch_id=batch_id, part=part, sb_raw_lines=sb_raw_lines, sf=sf)
    path = _write_file(root / "ibis" / subdir / file_name, data, delivered_at)
    res = ingest_file(catalog, raw_ns, root, path, ingested_at)
    assert res.status == "loaded", res


def _catalog_url() -> str:
    resp = httpx.get(
        f"{SETTINGS.lakekeeper_url.rstrip('/')}/catalog/v1/config",
        params={"warehouse": WAREHOUSE},
        timeout=10,
    )
    resp.raise_for_status()
    prefix = resp.json()["defaults"]["prefix"]
    return f"{SETTINGS.lakekeeper_url.rstrip('/')}/catalog/v1/{prefix}"


def _create_namespace(namespace: str) -> None:
    resp = httpx.post(
        f"{_catalog_url()}/namespaces",
        json={"namespace": [namespace]},
        timeout=10,
    )
    if resp.status_code != 409:
        resp.raise_for_status()


def _drop_namespace(namespace: str) -> None:
    quoted = quote(namespace, safe="")
    base = f"{_catalog_url()}/namespaces/{quoted}"
    tables = httpx.get(f"{base}/tables", timeout=10)
    if tables.status_code == 404:
        return
    tables.raise_for_status()
    for ident in tables.json().get("identifiers", []):
        r = httpx.delete(
            f"{base}/tables/{quote(ident['name'], safe='')}",
            params={"purgeRequested": "true"},
            timeout=60,
        )
        if r.status_code != 404:
            r.raise_for_status()
    views = httpx.get(f"{base}/views", timeout=10)
    if views.status_code == 200:
        for ident in views.json().get("identifiers", []):
            r = httpx.delete(f"{base}/views/{quote(ident['name'], safe='')}", timeout=30)
            if r.status_code != 404:
                r.raise_for_status()
    r = httpx.delete(base, timeout=10)
    if r.status_code != 404:
        r.raise_for_status()


def _latest_snapshot_id(core_ns: str, table: str) -> int:
    rows = trino.query(
        f'SELECT snapshot_id FROM iceberg.{core_ns}."{table}$snapshots" ORDER BY committed_at DESC LIMIT 1',
        SETTINGS.trino_url,
    )
    return int(rows[0][0])


@pytest.fixture
def recon_env(tmp_path: Path) -> Iterator[tuple[LakeFixture, object, Path, Path]]:
    fixture = LakeFixture(new_run_id())
    fixture.create_namespaces()
    catalog = rest_catalog(settings=SETTINGS)
    ensure_tables(catalog, fixture.raw_namespace)
    _create_events_payment_attempt(fixture)
    landing_root = tmp_path / "landing"
    target_dir = tmp_path / "dbt_target"
    _dbt(fixture, target_dir, "run", "--select", "stg_payment_attempt")
    try:
        yield fixture, catalog, landing_root, target_dir
    finally:
        fixture.drop_namespaces()


def test_as_of_decrease_fails_and_writes_nothing(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 4, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_1",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),  # due 2026-04-06
        source_lsn=100,
    )
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-10", "ci_guards": True},
    )

    core_ns = lake.namespaces[2]
    tables = (
        "recon_run",
        "recon_run_input",
        "recon_internal",
        "recon_file_line",
        "recon_status_history",
    )
    snaps_before = {t: _latest_snapshot_id(core_ns, t) for t in tables}

    rc, out = _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-09", "ci_guards": True},
        check=False,
    )
    assert rc != 0, out
    assert "as_of" in out and "2026-04-10" in out, out

    snaps_after = {t: _latest_snapshot_id(core_ns, t) for t in tables}
    assert snaps_after == snaps_before


def test_full_refresh_other_schema_allows_smaller_as_of(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 4, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_1",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),  # due 2026-04-06
        source_lsn=100,
    )
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-10", "ci_guards": True},
    )
    assert (
        trino.query(
            f"SELECT status FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )[0][0]
        == "missing_in_file"
    )

    verify_ns = f"{lake.prefix}core_verify"
    _create_namespace(verify_ns)
    try:
        _dbt(
            lake,
            target_dir,
            "build",
            "--select",
            "tag:recon",
            "--full-refresh",
            variables={"as_of": "2026-04-06", "recon_schema": verify_ns, "ci_guards": True},
        )
        assert (
            trino.query(
                f"SELECT status FROM iceberg.{verify_ns}.recon_internal",
                SETTINGS.trino_url,
            )[0][0]
            == "pending"
        )
        main_runs = trino.query(
            f"SELECT as_of FROM {qualified('core', 'recon_run', lake.prefix)}",
            SETTINGS.trino_url,
        )
        assert main_runs == [(date(2026, 4, 10),)]
    finally:
        _drop_namespace(verify_ns)


def test_run_row_written_only_on_success(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    t1 = datetime(2026, 4, 1, 0, 1, tzinfo=UTC)
    _seed_refs(
        catalog,
        lake.raw_namespace,
        root,
        datetime(2026, 4, 1, 0, 0, tzinfo=UTC),
        ingested_at=t1,
    )
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_1",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),
        source_lsn=100,
    )
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-06", "ci_guards": True},
    )
    runs_after_1 = trino.query(
        f"SELECT as_of, source_lsn_max FROM {qualified('core', 'recon_run', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert runs_after_1 == [(date(2026, 4, 6), 100)]

    # Inject a new valid capture + settlement file AND an Amex capture without cost rate -> ci_guards fails mid-build.
    t2 = datetime(2026, 4, 7, 1, 0, tzinfo=UTC)
    _insert_attempt(
        lake,
        attempt_id="att_2",
        connector_transaction_id="tx_2",
        card_network="Visa",
        modified_at_utc=datetime(2026, 4, 2, 3, 0, tzinfo=UTC),
        source_lsn=101,
    )
    _insert_attempt(
        lake,
        attempt_id="att_amex",
        connector_transaction_id="tx_amex",
        card_network="Amex",
        modified_at_utc=datetime(2026, 4, 3, 4, 0, tzinfo=UTC),  # due 2026-04-08
        source_lsn=102,
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260407",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_2", gross="100000", fee="3250"),
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, 3250),
        delivered_at=datetime(2026, 4, 6, 23, 0, tzinfo=UTC),
        ingested_at=t2,
    )

    rc, out = _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-07", "ci_guards": True},
        check=False,
    )
    assert rc != 0, out
    # Watermark MUST NOT advance on failed run.
    runs_after_fail = trino.query(
        f"SELECT as_of, source_lsn_max FROM {qualified('core', 'recon_run', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert runs_after_fail == [(date(2026, 4, 6), 100)]

    # Fix connector_cost by adding Amex, then rerun: must pick up tx_2, tx_amex, and b1 file!
    t3 = datetime(2026, 4, 7, 2, 0, tzinfo=UTC)
    cost_v2 = _write_file(
        root / "reference" / "connector_cost" / "connector_cost_20260407.csv",
        _default_connector_cost_csv(include_amex=True),
        datetime(2026, 4, 7, 1, 30, tzinfo=UTC),
    )
    ingest_file(catalog, lake.raw_namespace, root, cost_v2, t3)
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-08", "ci_guards": True},
    )

    runs_after_ok = trino.query(
        f"SELECT as_of, source_lsn_max FROM {qualified('core', 'recon_run', lake.prefix)} ORDER BY computed_at",
        SETTINGS.trino_url,
    )
    assert runs_after_ok == [(date(2026, 4, 6), 100), (date(2026, 4, 8), 102)]
    statuses = dict(
        trino.query(
            f"SELECT external_ref, status FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )
    )
    assert statuses == {
        "tx_1": "missing_in_file",
        "tx_2": "matched",
        "tx_amex": "pending",
    }

    # A WARN test (batch_net_equals_payout mismatch) must NOT block recording recon_run.
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b_warn",
        batch_id="20260409",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_amex", gross="100000", fee="3500"),
            _sb_line("payout_warn", event_code="I0400", direction="DR", gross="90000", fee="0"),
        ],
        sf=(100000, 90000, 3500),
        delivered_at=datetime(2026, 4, 8, 23, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 9, 0, 0, tzinfo=UTC),
    )
    _rc_warn, out_warn = _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-09", "ci_guards": True},
    )
    assert "batch_net_equals_payout" in out_warn and "WARN 1" in out_warn, out_warn
    runs_after_warn = [
        r[0]
        for r in trino.query(
            f"SELECT as_of FROM {qualified('core', 'recon_run', lake.prefix)} ORDER BY computed_at",
            SETTINGS.trino_url,
        )
    ]
    assert runs_after_warn == [date(2026, 4, 6), date(2026, 4, 8), date(2026, 4, 9)]


def test_watermark_is_value_at_run_start(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    t1 = datetime(2026, 4, 6, 0, 0, tzinfo=UTC)
    _seed_refs(
        catalog,
        lake.raw_namespace,
        root,
        datetime(2026, 4, 1, 0, 0, tzinfo=UTC),
        ingested_at=t1,
    )
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_1",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),
        source_lsn=100,
    )
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-06", "ci_guards": True},
    )
    run1_id = trino.query(
        f"SELECT run_id FROM {qualified('core', 'recon_run_input', lake.prefix)}",
        SETTINGS.trino_url,
    )[0][0]

    # Start Run 2 in background; as soon as recon_run_input records Run 2's start watermark (T1, 100),
    # ingest a new settlement file (T2 > T1) and insert a new capture (LSN 101 > 100) mid-run.
    t2 = datetime(2026, 4, 7, 1, 0, tzinfo=UTC)
    proc = subprocess.Popen(
        _dbt_cmd(
            lake,
            target_dir,
            "build",
            "--select",
            "tag:recon",
            variables={"as_of": "2026-04-07", "ci_guards": True},
        ),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        cwd=DBT_PROJECT,
    )
    injected = False
    deadline = time.monotonic() + 60.0
    while proc.poll() is None and time.monotonic() < deadline:
        rows = trino.query(
            f"SELECT run_id FROM {qualified('core', 'recon_run_input', lake.prefix)}",
            SETTINGS.trino_url,
        )
        if rows and rows[0][0] != run1_id:
            _insert_attempt(
                lake,
                attempt_id="att_mid",
                connector_transaction_id="tx_mid_run",
                modified_at_utc=datetime(2026, 4, 2, 3, 0, tzinfo=UTC),
                source_lsn=101,
            )
            _ingest_stl(
                catalog,
                lake.raw_namespace,
                root,
                "b_mid",
                batch_id="20260407",
                part=1,
                sb_raw_lines=[
                    _sb_line("tx_mid_run", gross="100000", fee="3250"),
                    _sb_line(
                        "payout_mid", event_code="I0400", direction="DR", gross="96750", fee="0"
                    ),
                ],
                sf=(100000, 96750, 3250),
                delivered_at=datetime(2026, 4, 6, 23, 0, tzinfo=UTC),
                ingested_at=t2,
            )
            injected = True
            break
        time.sleep(0.5)

    stdout, stderr = proc.communicate(timeout=120)
    assert injected, f"Failed to detect recon_run_input update mid-run; output:\n{stdout}\n{stderr}"
    assert proc.returncode == 0, f"Run 2 failed:\n{stdout}\n{stderr}"

    # Run 2's recon_run row must still hold the START watermark (t1, 100), NOT (t2, 101).
    run_rows = trino.query(
        f"SELECT as_of, ingested_at_max, source_lsn_max "
        f"FROM {qualified('core', 'recon_run', lake.prefix)} ORDER BY computed_at",
        SETTINGS.trino_url,
    )
    assert len(run_rows) == 2
    assert run_rows[1][0] == date(2026, 4, 7)
    assert run_rows[1][1].astimezone(UTC) == t1
    assert run_rows[1][2] == 100

    # Run 2 did not process tx_mid_run yet.
    tx_ids_after_2 = {
        r[0]
        for r in trino.query(
            f"SELECT external_ref FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )
    }
    assert tx_ids_after_2 == {"tx_1"}

    # Run 3 picks up both the mid-run capture and settlement file without losing them.
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-07", "ci_guards": True},
    )
    run_rows_3 = trino.query(
        f"SELECT as_of, ingested_at_max, source_lsn_max "
        f"FROM {qualified('core', 'recon_run', lake.prefix)} ORDER BY computed_at",
        SETTINGS.trino_url,
    )
    assert len(run_rows_3) == 3
    assert run_rows_3[2][1].astimezone(UTC) == t2
    assert run_rows_3[2][2] == 101
    statuses_3 = dict(
        trino.query(
            f"SELECT external_ref, status FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )
    )
    assert statuses_3 == {"tx_1": "missing_in_file", "tx_mid_run": "matched"}


def test_history_appends_only_on_status_change(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 4, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_1",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),  # due 2026-04-06
        source_lsn=100,
    )
    _insert_attempt(
        lake,
        attempt_id="att_2",
        connector_transaction_id="tx_2",
        modified_at_utc=datetime(2026, 4, 1, 4, 0, tzinfo=UTC),  # due 2026-04-06
        source_lsn=101,
    )
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_2", gross="100000", fee="3250"),
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, 3250),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 6, 0, 0, tzinfo=UTC),
    )

    hist_tbl = qualified("core", "recon_status_history", lake.prefix)

    # Run 1 (2026-04-06): tx_1=pending, tx_2=matched, tx_2 and payout file lines -> 4 rows
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-06", "ci_guards": True},
    )
    assert (
        trino.query(
            f"SELECT count(*) FROM {hist_tbl} WHERE subject <> 'bank_batch'", SETTINGS.trino_url
        )[0][0]
        == 4
    )

    # Run 2 (2026-04-06, no new data): 0 new rows
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-06", "ci_guards": True},
    )
    assert (
        trino.query(
            f"SELECT count(*) FROM {hist_tbl} WHERE subject <> 'bank_batch'", SETTINGS.trino_url
        )[0][0]
        == 4
    )

    # Run 3 (2026-04-07): tx_1 transitions pending -> missing_in_file (+1 row); tx_2 & file_line unchanged
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-07", "ci_guards": True},
    )
    assert (
        trino.query(
            f"SELECT count(*) FROM {hist_tbl} WHERE subject <> 'bank_batch'", SETTINGS.trino_url
        )[0][0]
        == 5
    )

    # Run 4 (2026-04-08): late file settles tx_1 with fee diff -> matched_with_diff (fee) + new file_line
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b2_v1",
        batch_id="20260408",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_1", gross="100000", fee="4000"),
            _sb_line("payout_2", event_code="I0400", direction="DR", gross="96000", fee="0"),
        ],
        sf=(100000, 96000, 4000),
        delivered_at=datetime(2026, 4, 7, 23, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 8, 0, 0, tzinfo=UTC),
    )
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-08", "ci_guards": True},
    )

    # Run 5 (2026-04-08): correction batch changes tx_1 diff_type from 'fee' to 'both' (status stays matched_with_diff)
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b2_v2",
        batch_id="20260408",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_1", gross="105000", fee="4000"),
            _sb_line("payout_2", event_code="I0400", direction="DR", gross="101000", fee="0"),
        ],
        sf=(105000, 101000, 4000),
        delivered_at=datetime(2026, 4, 8, 1, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 8, 2, 0, tzinfo=UTC),
    )
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-08", "ci_guards": True},
    )

    tx1_hist = trino.query(
        f"SELECT status, diff_type, as_of FROM {hist_tbl} "
        f"WHERE subject = 'money_event' AND subject_key = 'ibis|settled|tx_1' "
        f"ORDER BY as_of ASC, computed_at ASC",
        SETTINGS.trino_url,
    )
    assert tx1_hist == [
        ("pending", None, date(2026, 4, 6)),
        ("missing_in_file", None, date(2026, 4, 7)),
        ("matched_with_diff", "fee", date(2026, 4, 8)),
        ("matched_with_diff", "both", date(2026, 4, 8)),
    ]

    tx2_hist = trino.query(
        f"SELECT status, diff_type, as_of FROM {hist_tbl} "
        f"WHERE subject = 'money_event' AND subject_key = 'ibis|settled|tx_2'",
        SETTINGS.trino_url,
    )
    assert tx2_hist == [("matched", None, date(2026, 4, 6))]


def test_history_answers_status_at_past_as_of(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 4, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_hist",
        connector_transaction_id="tx_hist",
        modified_at_utc=datetime(2026, 4, 8, 3, 0, tzinfo=UTC),  # due 2026-04-13
        source_lsn=100,
    )
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-10", "ci_guards": True},
    )

    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b_may",
        batch_id="20260514",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_hist", gross="100000", fee="3250"),
            _sb_line("payout_may", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, 3250),
        delivered_at=datetime(2026, 5, 13, 23, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 5, 14, 0, 0, tzinfo=UTC),
    )
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-05-15", "ci_guards": True},
    )

    hist_tbl = qualified("core", "recon_status_history", lake.prefix)
    all_rows = trino.query(
        f"SELECT status, as_of FROM {hist_tbl} "
        f"WHERE subject = 'money_event' AND subject_key = 'ibis|settled|tx_hist' "
        f"ORDER BY as_of ASC, computed_at ASC",
        SETTINGS.trino_url,
    )
    assert all_rows == [
        ("pending", date(2026, 4, 10)),
        ("matched", date(2026, 5, 15)),
    ]

    status_apr20 = trino.query(
        f"SELECT status FROM {hist_tbl} "
        f"WHERE subject = 'money_event' AND subject_key = 'ibis|settled|tx_hist' "
        f"AND as_of <= DATE '2026-04-20' "
        f"ORDER BY as_of DESC, computed_at DESC LIMIT 1",
        SETTINGS.trino_url,
    )[0][0]
    assert status_apr20 == "pending"

    status_may20 = trino.query(
        f"SELECT status FROM {hist_tbl} "
        f"WHERE subject = 'money_event' AND subject_key = 'ibis|settled|tx_hist' "
        f"AND as_of <= DATE '2026-05-20' "
        f"ORDER BY as_of DESC, computed_at DESC LIMIT 1",
        SETTINGS.trino_url,
    )[0][0]
    assert status_may20 == "matched"


def test_history_not_deleted_by_full_refresh_of_main_tables(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 4, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_fr",
        connector_transaction_id="tx_fr",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),  # due 2026-04-06
        source_lsn=100,
    )
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-06", "ci_guards": True},
    )

    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b_fr",
        batch_id="20260407",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_fr", gross="100000", fee="3250"),
            _sb_line("payout_fr", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, 3250),
        delivered_at=datetime(2026, 4, 6, 23, 0, tzinfo=UTC),
        ingested_at=datetime(2026, 4, 7, 0, 0, tzinfo=UTC),
    )
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": "2026-04-07", "ci_guards": True},
    )

    # Full-refresh on main schema: must rebuild main tables, yet preserve recon_status_history and recon_run!
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        "--full-refresh",
        variables={"as_of": "2026-04-07", "ci_guards": True},
    )

    hist_tbl = qualified("core", "recon_status_history", lake.prefix)
    tx_hist = trino.query(
        f"SELECT status, as_of FROM {hist_tbl} "
        f"WHERE subject = 'money_event' AND subject_key = 'ibis|settled|tx_fr' "
        f"ORDER BY as_of ASC, computed_at ASC",
        SETTINGS.trino_url,
    )
    assert tx_hist == [
        ("pending", date(2026, 4, 6)),
        ("matched", date(2026, 4, 7)),
    ]

    run_count = trino.query(
        f"SELECT count(*) FROM {qualified('core', 'recon_run', lake.prefix)}",
        SETTINGS.trino_url,
    )[0][0]
    assert run_count == 3
