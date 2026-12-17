"""PyIceberg landing ingestion into Lakekeeper/RustFS, queried through Trino."""

from __future__ import annotations

import csv
import io
import os
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from support.lake import LakeFixture
from support.runid import new_run_id

from tohaku_lake import trino
from tohaku_lake.landing.ingest import ingest_file, load_seen_files, pending_files
from tohaku_lake.landing.store import RAW_TABLES, ensure_tables, rest_catalog
from tohaku_lake.settings import Settings
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake


def _make_stl(sb_raw_lines: list[str], *, sf: tuple[int, int, int], sc: int) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_NONNUMERIC, lineterminator="\n")
    writer.writerow(["RH", "2026-04-01", "ibis", "STL", "002"])
    writer.writerow(["FH", "STL-20260401.01.002.CSV", "01", "2026-04-01"])
    writer.writerow(["SH", "2026-04-01", "01"])
    writer.writerow(
        [
            "CH",
            "transaction_id",
            "invoice_id",
            "paypal_reference_id",
            "paypal_reference_id_type",
            "transaction_event_code",
            "transaction_initiation_date",
            "transaction_completion_date",
            "transaction_debit_or_credit",
            "gross_transaction_amount",
            "gross_transaction_currency",
            "fee_debit_or_credit",
            "fee_amount",
            "fee_currency",
            "custom_field",
            "consumer_id",
            "payment_tracking_id",
            "store_id",
            "bank_reference_id",
            "credit_transactional_fee",
            "credit_promotional_fee",
            "credit_term",
        ]
    )
    for raw in sb_raw_lines:
        buf.write(raw + "\n")
    writer.writerow(["SF", *sf])
    writer.writerow(["SC", sc])
    writer.writerow(["RF", *sf])
    writer.writerow(["RC", sc])
    writer.writerow(["FF", sc])
    return buf.getvalue().encode("utf-8")


def _sb_line(tx_id: str, gross: str, fee: str) -> str:
    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_NONNUMERIC, lineterminator="")
    writer.writerow(
        [
            "SB",
            tx_id,
            "",
            "",
            "",
            "I0001",
            "2026-03-29T03:00:00Z",
            "2026-03-29T03:00:00Z",
            "CR",
            gross,
            "VND",
            "DR",
            fee,
            "VND",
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


def _write_file(path: Path, data: bytes, delivered_at: datetime) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    ts = delivered_at.astimezone(UTC).timestamp()
    os.utime(path, (ts, ts))
    return path


@pytest.fixture
def lake_run() -> Iterator[LakeFixture]:
    fixture = LakeFixture(new_run_id())
    fixture.create_namespaces()
    try:
        yield fixture
    finally:
        fixture.drop_namespaces()


def test_tables_visible_to_trino(lake_run: LakeFixture, tmp_path: Path) -> None:
    settings = Settings.from_env()
    catalog = rest_catalog(settings=settings)
    raw_ns = lake_run.raw_namespace
    ensure_tables(catalog, raw_ns)

    root = tmp_path / "landing"
    t1 = datetime(2026, 4, 1, 23, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 4, 1, 23, 1, 0, tzinfo=UTC)
    t3 = datetime(2026, 4, 1, 23, 2, 0, tzinfo=UTC)
    now = datetime(2026, 4, 2, 0, 0, 0, tzinfo=UTC)

    bad_sb = '"SB","malformed_short","only_three_fields"'
    stl_bytes = _make_stl(
        [_sb_line("tx_lake_1", "10000", "200"), bad_sb],
        sf=(10000, 0, 200),
        sc=2,
    )
    _write_file(root / "ibis" / "STL-20260401.01.002.CSV", stl_bytes, t1)
    _write_file(
        root / "reference" / "connector_cost" / "connector_cost_20260401.csv",
        (
            b"connector,card_scheme,region_type,card_funding,pricing_model,expected_fee_pct,interchange_pct,scheme_fee_pct,markup_pct,"
            b"expected_fixed_fee_minor,fx_fee_pct,chargeback_fee_minor,currency,settlement_delay_days,new_merchant_delay_days,day_cutoff_tz,effective_from,"
            b"effective_to,data_origin\n"
            b"ibis,Visa,,,BLENDED,1.8500,,,,0,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-01-01,,reference_pattern\n"
        ),
        t2,
    )
    _write_file(
        root / "reference" / "business_calendar" / "business_calendar_20260401.csv",
        (
            b"date,is_business_day,holiday_name,data_origin\n"
            b"2026-04-30,false,Reunification Day,simulated\n"
        ),
        t3,
    )

    seen, _ = load_seen_files(catalog, raw_ns)
    pending = pending_files(root, seen)
    assert len(pending) == 3

    for path, _ in pending:
        res = ingest_file(catalog, raw_ns, root, path, now)
        assert res.status == "loaded"

    # Re-check seen roundtrip: nothing left pending
    seen_after, _ = load_seen_files(catalog, raw_ns)
    assert pending_files(root, seen_after) == []

    # Resend of STL with a later mtime creates one duplicate record
    _write_file(
        root / "ibis" / "resend" / "STL-20260401.01.002.CSV",
        stl_bytes,
        t1 + timedelta(days=1),
    )
    pending_resend = pending_files(root, seen_after)
    assert len(pending_resend) == 1
    dup_res = ingest_file(catalog, raw_ns, root, pending_resend[0][0], now)
    assert dup_res.status == "duplicate"

    tables = {
        row[0] for row in trino.query(f"SHOW TABLES FROM iceberg.{raw_ns}", settings.trino_url)
    }
    assert set(RAW_TABLES) <= tables

    lf_rows = trino.query(
        f"SELECT file_name, status, row_count, bad_row_count "
        f"FROM {qualified('raw', 'landing_file', lake_run.prefix)} ORDER BY delivered_at, file_name",
        settings.trino_url,
    )
    assert lf_rows == [
        ("STL-20260401.01.002.CSV", "loaded", 2, 1),
        ("connector_cost_20260401.csv", "loaded", 1, 0),
        ("business_calendar_20260401.csv", "loaded", 1, 0),
        ("STL-20260401.01.002.CSV", "duplicate", 0, 0),
    ]

    stl_rows = trino.query(
        f"SELECT line_no, field_count, fields[1] "
        f"FROM {qualified('raw', 'ibis_stl_line', lake_run.prefix)} ORDER BY line_no",
        settings.trino_url,
    )
    assert stl_rows == [(5, 21, "tx_lake_1"), (6, 2, "malformed_short")]

    cost_rows = trino.query(
        f"SELECT connector, card_scheme, expected_fee_pct "
        f"FROM {qualified('raw', 'ref_connector_cost', lake_run.prefix)}",
        settings.trino_url,
    )
    assert cost_rows == [("ibis", "Visa", "1.8500")]

    cal_rows = trino.query(
        f"SELECT date, is_business_day, holiday_name "
        f"FROM {qualified('raw', 'ref_business_calendar', lake_run.prefix)}",
        settings.trino_url,
    )
    assert cal_rows == [("2026-04-30", "false", "Reunification Day")]


def test_schema_evolution_adds_v2_connector_cost_columns(
    lake_run: LakeFixture, tmp_path: Path
) -> None:
    """A raw.ref_connector_cost created with the v1 header gains the v2 columns (Lát A §3.3)."""
    from pyiceberg.schema import Schema
    from pyiceberg.types import NestedField, StringType, TimestamptzType

    settings = Settings.from_env()
    catalog = rest_catalog(settings=settings)
    raw_ns = lake_run.raw_namespace
    v1_columns = (
        "connector",
        "card_scheme",
        "region_type",
        "card_funding",
        "expected_fee_pct",
        "expected_fixed_fee_minor",
        "currency",
        "settlement_delay_days",
        "effective_from",
        "effective_to",
        "data_origin",
    )
    v1_schema = Schema(
        NestedField(1, "file_hash", StringType(), required=False),
        NestedField(2, "delivered_at", TimestamptzType(), required=False),
        NestedField(3, "ingested_at", TimestamptzType(), required=False),
        *(
            NestedField(i, c, StringType(), required=False)
            for i, c in enumerate(v1_columns, start=4)
        ),
    )
    catalog.create_namespace_if_not_exists(raw_ns)
    v1_table = catalog.create_table(f"{raw_ns}.ref_connector_cost", schema=v1_schema)
    import pyarrow as pa

    old_row = {
        "file_hash": "old",
        "delivered_at": datetime(2026, 1, 1, tzinfo=UTC),
        "ingested_at": datetime(2026, 1, 1, tzinfo=UTC),
        **{c: "x" for c in v1_columns},
    }
    v1_table.append(pa.Table.from_pylist([old_row], schema=v1_table.schema().as_arrow()))

    ensure_tables(catalog, raw_ns)
    ensure_tables(catalog, raw_ns)  # idempotent: the second call changes nothing

    root = tmp_path / "landing"
    delivered = datetime(2026, 4, 1, 23, 0, tzinfo=UTC)
    cost = _write_file(
        root / "reference" / "connector_cost" / "connector_cost_20260401.csv",
        (
            b"connector,card_scheme,region_type,card_funding,pricing_model,expected_fee_pct,"
            b"interchange_pct,scheme_fee_pct,markup_pct,expected_fixed_fee_minor,fx_fee_pct,"
            b"chargeback_fee_minor,currency,settlement_delay_days,new_merchant_delay_days,"
            b"day_cutoff_tz,effective_from,effective_to,data_origin\n"
            b"ibis,Visa,,,BLENDED,2.1000,,,,1000,0,300000,VND,3,7,Asia/Ho_Chi_Minh,"
            b"2025-10-01,,reference_pattern\n"
        ),
        delivered,
    )
    assert (
        ingest_file(catalog, raw_ns, root, cost, delivered + timedelta(minutes=1)).status
        == "loaded"
    )

    rows = trino.query(
        f"SELECT file_hash, chargeback_fee_minor, day_cutoff_tz, pricing_model "
        f"FROM {qualified('raw', 'ref_connector_cost', lake_run.prefix)} ORDER BY file_hash = 'old' DESC",
        settings.trino_url,
    )
    assert tuple(rows[0]) == ("old", None, None, None)
    assert tuple(rows[1][1:]) == ("300000", "Asia/Ho_Chi_Minh", "BLENDED")


def test_kestrel_heron_bank_statement_land_in_raw(lake_run: LakeFixture, tmp_path: Path) -> None:
    """Streamed sources (Lát B §6): lines kept verbatim; a truncated Kestrel file is rejected."""
    from tohaku_lake.landing import bank_statement, heron, kestrel

    settings = Settings.from_env()
    catalog = rest_catalog(settings=settings)
    raw_ns = lake_run.raw_namespace
    ensure_tables(catalog, raw_ns)
    root = tmp_path / "landing"
    t0 = datetime(2026, 4, 3, 23, 0, 0, tzinfo=UTC)
    now = datetime(2026, 4, 4, 0, 0, 0, tzinfo=UTC)

    def kest(typ: str, credit: str = "", debit: str = "") -> str:
        row = [""] * len(kestrel.HEADER)
        row[kestrel.HEADER.index("Type")] = typ
        row[kestrel.HEADER.index("Net Credit (NC)")] = credit
        row[kestrel.HEADER.index("Net Debit (NC)")] = debit
        return ",".join(row)

    head = ",".join(kestrel.HEADER)
    good = "\n".join([head, kest("Settled", credit="500"), kest(kestrel.PAYOUT, debit="500")])
    cut = "\n".join([head, kest("Settled", credit="500")])
    files = {
        "kestrel/settlement_detail_report_2026-04-03.csv": good,
        "kestrel/settlement_detail_report_2026-04-04.csv": cut,
        "heron/payout_reconciliation_itemized_2026-04-03.csv": ",".join(heron.HEADER)
        + "\nshort,row",
        "bank_statement/bank_statement_2026-04-03.csv": ",".join(bank_statement.HEADER)
        + "\n2026-04-03,2026-04-04,500,VND,KESTREL,KESTREL 1",
    }
    for i, (rel, text) in enumerate(files.items()):
        _write_file(root / rel, (text + "\n").encode(), t0 + timedelta(seconds=i))
    seen, _ = load_seen_files(catalog, raw_ns)
    for path, _ in pending_files(root, seen):
        ingest_file(catalog, raw_ns, root, path, now)

    lf = trino.query(
        f"SELECT file_name, status, reject_reason, row_count, bad_row_count "
        f"FROM {qualified('raw', 'landing_file', lake_run.prefix)} ORDER BY file_name",
        settings.trino_url,
    )
    assert lf == [
        ("bank_statement_2026-04-03.csv", "loaded", None, 1, 0),
        ("payout_reconciliation_itemized_2026-04-03.csv", "loaded", None, 1, 1),
        ("settlement_detail_report_2026-04-03.csv", "loaded", None, 2, 0),
        ("settlement_detail_report_2026-04-04.csv", "rejected", "truncated", 0, 0),
    ]
    count = trino.query(
        f"SELECT count(*) FROM {qualified('raw', 'kestrel_sdr_line', lake_run.prefix)}",
        settings.trino_url,
    )
    assert count == [(2,)]
