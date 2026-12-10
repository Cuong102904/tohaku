from __future__ import annotations

import csv
import io
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pyiceberg.catalog.sql import SqlCatalog

from tohaku_lake.landing import ingest, store
from tohaku_lake.landing.ingest import IngestResult, ingest_file, load_seen_files, pending_files
from tohaku_lake.landing.store import RAW_TABLES, ensure_tables
from tohaku_lake.resources import LakeResource
from tohaku_lake.settings import Settings
from tohaku_lake.sources import SOURCE_TABLES


def _make_stl(
    sb_raw_lines: list[str],
    *,
    file_name: str = "STL-20260401.01.002.CSV",
    sf: tuple[int, int, int] = (0, 0, 0),
    sc: int = 0,
    rf: tuple[int, int, int] = (0, 0, 0),
    rc: int = 0,
    ff: int = 0,
) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_NONNUMERIC, lineterminator="\n")
    writer.writerow(["RH", "2026-04-01", "ibis", "STL", "002"])
    writer.writerow(["FH", file_name, "01", "2026-04-01"])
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
    writer.writerow(["RF", *rf])
    writer.writerow(["RC", rc])
    writer.writerow(["FF", ff])
    return buf.getvalue().encode("utf-8")


def _valid_sb_line(tx_id: str = "tx_1", gross: str = "10000", fee: str = "200") -> str:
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


def _write_landing_file(path: Path, data: bytes, delivered_at: datetime) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    ts = delivered_at.astimezone(UTC).timestamp()
    os.utime(path, (ts, ts))
    return path


def _temp_catalog(tmp_path: Path) -> SqlCatalog:
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    return SqlCatalog(
        "test",
        **{
            "uri": f"sqlite:///{tmp_path / 'catalog.db'}",
            "warehouse": warehouse.as_uri(),
        },
    )


def _table_rows(catalog: SqlCatalog, namespace: str, table: str) -> list[dict]:
    return catalog.load_table(f"{namespace}.{table}").scan().to_arrow().to_pylist()


def test_raw_tables_excluded_from_cdc_source_tables() -> None:
    assert RAW_TABLES == (
        "landing_file",
        "ibis_stl_line",
        "fraud_report_line",
        "kestrel_sdr_line",
        "heron_itemized_line",
        "bank_statement_line",
        "ref_connector_cost",
        "ref_business_calendar",
        "ref_fx_rate",
        "ref_mcc",
        "ref_merchant_profile",
        "ref_merchant_pricing",
    )
    assert set(RAW_TABLES).isdisjoint(SOURCE_TABLES)


def test_settings_and_lake_resource_defaults() -> None:
    settings = Settings.from_env(
        {
            "TOHAKU_LANDING_DIR": "/opt/tohaku/landing",
            "TOHAKU_WAREHOUSE": "custom_wh",
            "TOHAKU_S3_ENDPOINT": "http://rustfs:9000",
        }
    )
    assert settings.landing_dir == "/opt/tohaku/landing"
    assert settings.warehouse == "custom_wh"
    assert settings.s3_endpoint == "http://rustfs:9000"

    lake = LakeResource.from_settings(settings, schema_prefix="test_x_")
    assert lake.landing_dir == "/opt/tohaku/landing"
    assert lake.warehouse == "custom_wh"
    assert lake.lakekeeper_url == settings.lakekeeper_url

    legacy = LakeResource(
        trino_url="http://trino:8080",
        kafka_bootstrap="kafka:9092",
        topic_prefix="tohaku.oltp",
        sink_connector="sink",
    )
    assert legacy.warehouse == "tohaku"


def test_ingest_twice_no_new_rows(tmp_path: Path) -> None:
    catalog = _temp_catalog(tmp_path)
    ns = "raw"
    ensure_tables(catalog, ns)

    root = tmp_path / "landing"
    delivered = datetime(2026, 4, 1, 23, 0, 0, tzinfo=UTC)
    now = datetime(2026, 4, 2, 0, 0, 0, tzinfo=UTC)
    payload = _make_stl(
        [_valid_sb_line("tx_1", "10000", "200"), _valid_sb_line("tx_2", "20000", "400")],
        sf=(30000, 0, 600),
        rf=(30000, 0, 600),
        sc=2,
        rc=2,
        ff=2,
    )
    path = _write_landing_file(root / "ibis" / "STL-20260401.01.002.CSV", payload, delivered)

    first = ingest_file(catalog, ns, root, path, now)
    second = ingest_file(catalog, ns, root, path, now + timedelta(minutes=5))

    assert first == IngestResult(
        file_name="STL-20260401.01.002.CSV",
        file_hash=first.file_hash,
        status="loaded",
        rows=2,
        bad_rows=0,
        reason=None,
    )
    assert second.rows == 0
    assert second.file_hash == first.file_hash
    assert len(_table_rows(catalog, ns, "landing_file")) == 1
    assert len(_table_rows(catalog, ns, "ibis_stl_line")) == 2


def test_resend_recorded_duplicate_once(tmp_path: Path) -> None:
    catalog = _temp_catalog(tmp_path)
    ns = "raw"
    ensure_tables(catalog, ns)

    root = tmp_path / "landing"
    t1 = datetime(2026, 4, 1, 23, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 4, 2, 23, 0, 0, tzinfo=UTC)
    now = datetime(2026, 4, 3, 0, 0, 0, tzinfo=UTC)
    payload = _make_stl(
        [_valid_sb_line("tx_1", "10000", "200")],
        sf=(10000, 0, 200),
        rf=(10000, 0, 200),
        sc=1,
        rc=1,
        ff=1,
    )
    original = _write_landing_file(root / "ibis" / "STL-20260401.01.002.CSV", payload, t1)
    res1 = ingest_file(catalog, ns, root, original, now)
    assert res1.status == "loaded"

    # Exact resend with new delivery timestamp (different triple, same file_hash)
    resend = _write_landing_file(root / "ibis" / "resend" / "STL-20260401.01.002.CSV", payload, t2)
    res2 = ingest_file(catalog, ns, root, resend, now + timedelta(minutes=1))
    res3 = ingest_file(catalog, ns, root, resend, now + timedelta(minutes=2))

    assert res2.status == "duplicate"
    assert res2.rows == 0
    assert res3.rows == 0

    files = sorted(_table_rows(catalog, ns, "landing_file"), key=lambda r: r["ingested_at"])
    assert [row["status"] for row in files] == ["loaded", "duplicate"]
    assert len(_table_rows(catalog, ns, "ibis_stl_line")) == 1


def test_rejected_writes_no_rows(tmp_path: Path) -> None:
    catalog = _temp_catalog(tmp_path)
    ns = "raw"
    ensure_tables(catalog, ns)

    root = tmp_path / "landing"
    delivered = datetime(2026, 4, 1, 23, 0, 0, tzinfo=UTC)
    now = datetime(2026, 4, 2, 0, 0, 0, tzinfo=UTC)

    # Footer mismatch in STL
    bad_stl = _make_stl(
        [_valid_sb_line("tx_1", "10000", "200")],
        sf=(9999, 0, 200),
        rf=(10000, 0, 200),
        sc=1,
        rc=1,
        ff=1,
    )
    stl_path = _write_landing_file(root / "ibis" / "STL-20260401.01.002.CSV", bad_stl, delivered)
    stl_res = ingest_file(catalog, ns, root, stl_path, now)
    assert stl_res.status == "rejected"
    assert stl_res.reason == "footer_mismatch"
    assert stl_res.rows == 0
    assert _table_rows(catalog, ns, "ibis_stl_line") == []

    # Bad header in reference CSV
    bad_ref = b"date,is_business_day,wrong_col,data_origin\n2026-04-01,true,,simulated\n"
    ref_path = _write_landing_file(
        root / "reference" / "business_calendar" / "business_calendar_20260401.csv",
        bad_ref,
        delivered,
    )
    ref_res = ingest_file(catalog, ns, root, ref_path, now)
    assert ref_res.status == "rejected"
    assert ref_res.reason == "bad_header"
    assert ref_res.rows == 0
    assert _table_rows(catalog, ns, "ref_business_calendar") == []

    files = sorted(_table_rows(catalog, ns, "landing_file"), key=lambda r: r["file_name"])
    assert [(r["status"], r["reject_reason"]) for r in files] == [
        ("rejected", "footer_mismatch"),
        ("rejected", "bad_header"),
    ]


def test_bad_rows_written_verbatim(tmp_path: Path) -> None:
    catalog = _temp_catalog(tmp_path)
    ns = "raw"
    ensure_tables(catalog, ns)

    root = tmp_path / "landing"
    delivered = datetime(2026, 4, 3, 23, 0, 0, tzinfo=UTC)
    now = datetime(2026, 4, 4, 0, 0, 0, tzinfo=UTC)

    good = _valid_sb_line("tx_ok", "50000", "900")
    short_bad = '"SB","malformed_short","only_three_fields"'
    non_num_bad = _valid_sb_line("tx_bad_amt", "NOT_A_NUMBER", "100")
    payload = _make_stl(
        [good, short_bad, non_num_bad],
        file_name="STL-20260403.01.002.CSV",
        sf=(50000, 0, 900),
        rf=(50000, 0, 900),
        sc=3,
        rc=3,
        ff=3,
    )
    path = _write_landing_file(root / "ibis" / "STL-20260403.01.002.CSV", payload, delivered)

    res = ingest_file(catalog, ns, root, path, now)
    assert res.status == "loaded"
    assert res.rows == 3
    assert res.bad_rows == 2

    lines = sorted(_table_rows(catalog, ns, "ibis_stl_line"), key=lambda r: r["line_no"])
    assert len(lines) == 3
    assert lines[1]["raw_line"] == short_bad
    assert lines[1]["field_count"] == 2
    assert lines[1]["fields"] == ["malformed_short", "only_three_fields"]
    assert lines[2]["raw_line"] == non_num_bad
    assert lines[2]["field_count"] == 21


def test_crash_before_file_record_then_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    catalog = _temp_catalog(tmp_path)
    ns = "raw"
    ensure_tables(catalog, ns)

    root = tmp_path / "landing"
    delivered = datetime(2026, 4, 1, 23, 0, 0, tzinfo=UTC)
    now = datetime(2026, 4, 2, 0, 0, 0, tzinfo=UTC)
    payload = _make_stl(
        [_valid_sb_line("tx_1", "10000", "200"), _valid_sb_line("tx_2", "20000", "400")],
        sf=(30000, 0, 600),
        rf=(30000, 0, 600),
        sc=2,
        rc=2,
        ff=2,
    )
    path = _write_landing_file(root / "ibis" / "STL-20260401.01.002.CSV", payload, delivered)

    original_append = store.append_rows

    def fail_on_landing_file(cat, namespace: str, table_name: str, rows: list[dict]) -> None:
        if table_name == "landing_file":
            raise RuntimeError("simulated crash before landing_file commit")
        original_append(cat, namespace, table_name, rows)

    monkeypatch.setattr(ingest.store, "append_rows", fail_on_landing_file)
    with pytest.raises(RuntimeError, match="simulated crash"):
        ingest_file(catalog, ns, root, path, now)

    assert _table_rows(catalog, ns, "landing_file") == []
    assert len(_table_rows(catalog, ns, "ibis_stl_line")) == 2

    # Retry succeeds: landing_file gets 1 row, physical duplicate SB rows allowed, distinct key count == 2
    monkeypatch.setattr(ingest.store, "append_rows", original_append)
    res = ingest_file(catalog, ns, root, path, now + timedelta(minutes=1))
    assert res.status == "loaded"
    assert len(_table_rows(catalog, ns, "landing_file")) == 1

    stl_rows = _table_rows(catalog, ns, "ibis_stl_line")
    assert len(stl_rows) == 4
    assert len({(r["file_hash"], r["line_no"]) for r in stl_rows}) == 2


def test_poison_file_does_not_block_next(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    catalog = _temp_catalog(tmp_path)
    ns = "raw"
    ensure_tables(catalog, ns)

    root = tmp_path / "landing"
    t1 = datetime(2026, 4, 1, 23, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 4, 1, 23, 1, 0, tzinfo=UTC)
    t3 = datetime(2026, 4, 1, 23, 2, 0, tzinfo=UTC)
    now = datetime(2026, 4, 2, 0, 0, 0, tzinfo=UTC)

    binary_path = _write_landing_file(
        root / "ibis" / "STL-20260401.01.002.CSV",
        b"\xff\xfe\x80\x81\x00\x99",
        t1,
    )
    unexpected_path = _write_landing_file(
        root / "ibis" / "STL-20260401.02.002.CSV",
        b"trigger unexpected error",
        t2,
    )
    valid_payload = _make_stl(
        [_valid_sb_line("tx_good", "10000", "200")],
        file_name="STL-20260402.01.002.CSV",
        sf=(10000, 0, 200),
        rf=(10000, 0, 200),
        sc=1,
        rc=1,
        ff=1,
    )
    valid_path = _write_landing_file(root / "ibis" / "STL-20260402.01.002.CSV", valid_payload, t3)

    real_parse_ibis = ingest.parse_ibis

    def flaky_parse(name: str, data: bytes):
        if name == "STL-20260401.02.002.CSV":
            raise RuntimeError("unexpected parser crash")
        return real_parse_ibis(name, data)

    monkeypatch.setitem(
        ingest.LINE_SOURCES, "ibis", ingest.LINE_SOURCES["ibis"]._replace(parse=flaky_parse)
    )

    seen, _ = load_seen_files(catalog, ns)
    pending = pending_files(root, seen)
    results = [ingest_file(catalog, ns, root, p, now) for p, _ in pending]

    assert [r.file_name for r in results] == [
        binary_path.name,
        unexpected_path.name,
        valid_path.name,
    ]
    assert results[0].status == "rejected"
    assert results[0].reason == "bad_encoding"
    assert results[1].status == "rejected"
    assert results[1].reason == "unreadable"
    assert results[2].status == "loaded"
    assert results[2].rows == 1


def test_correction_before_original_mtime_both_loaded(tmp_path: Path) -> None:
    catalog = _temp_catalog(tmp_path)
    ns = "raw"
    ensure_tables(catalog, ns)

    root = tmp_path / "landing"
    t_original = datetime(2026, 4, 2, 10, 0, 0, tzinfo=UTC)
    t_correction_earlier = datetime(2026, 4, 2, 8, 0, 0, tzinfo=UTC)
    now = datetime(2026, 4, 2, 12, 0, 0, tzinfo=UTC)

    orig_payload = _make_stl(
        [_valid_sb_line("tx_orig", "10000", "200")],
        sf=(10000, 0, 200),
        rf=(10000, 0, 200),
        sc=1,
        rc=1,
        ff=1,
    )
    corr_payload = _make_stl(
        [_valid_sb_line("tx_corr", "15000", "300")],
        sf=(15000, 0, 300),
        rf=(15000, 0, 300),
        sc=1,
        rc=1,
        ff=1,
    )
    orig_path = _write_landing_file(
        root / "ibis" / "STL-20260401.01.002.CSV", orig_payload, t_original
    )
    res1 = ingest_file(catalog, ns, root, orig_path, now)
    assert res1.status == "loaded"

    # Correction arrives on disk with an earlier mtime than the already-ingested original
    corr_path = _write_landing_file(
        root / "ibis" / "STL-20260401.01.002.CSV", corr_payload, t_correction_earlier
    )
    seen, _ = load_seen_files(catalog, ns)
    pending = pending_files(root, seen)
    assert [p for p, _ in pending] == [corr_path]

    res2 = ingest_file(catalog, ns, root, corr_path, now + timedelta(minutes=5))
    assert res2.status == "loaded"
    assert len(_table_rows(catalog, ns, "landing_file")) == 2
    assert len(_table_rows(catalog, ns, "ibis_stl_line")) == 2


def test_tmp_files_ignored(tmp_path: Path) -> None:
    root = tmp_path / "landing"
    delivered = datetime(2026, 4, 1, 23, 0, 0, tzinfo=UTC)
    _write_landing_file(root / "ibis" / "STL-20260401.01.002.CSV.tmp", b"partial", delivered)
    _write_landing_file(
        root / "reference" / "connector_cost" / "connector_cost_20260401.csv.tmp",
        b"partial",
        delivered,
    )
    valid = _write_landing_file(
        root / "reference" / "business_calendar" / "business_calendar_20260401.csv",
        b"date,is_business_day,holiday_name,data_origin\n",
        delivered,
    )

    pending = pending_files(root, set())
    assert [p for p, _ in pending] == [valid]


def test_naive_delivered_at_rejected(tmp_path: Path) -> None:
    catalog = _temp_catalog(tmp_path)
    ns = "raw"
    ensure_tables(catalog, ns)

    root = tmp_path / "landing"
    aware = datetime(2026, 4, 1, 23, 0, 0, tzinfo=UTC)
    naive = datetime(2026, 4, 1, 23, 0, 0)
    path = _write_landing_file(
        root / "reference" / "business_calendar" / "business_calendar_20260401.csv",
        b"date,is_business_day,holiday_name,data_origin\n",
        aware,
    )

    with pytest.raises(ValueError, match="timezone-aware"):
        ingest_file(catalog, ns, root, path, naive)

    with pytest.raises(ValueError, match="timezone-aware"):
        ingest_file(catalog, ns, root, path, aware, delivered_at=naive)

    with pytest.raises(ValueError, match="timezone-aware"):
        store.append_rows(
            catalog,
            ns,
            "landing_file",
            [
                {
                    "file_name": "a.csv",
                    "connector": "reference",
                    "kind": "reference",
                    "file_hash": "h",
                    "size_bytes": 1,
                    "delivered_at": naive,
                    "ingested_at": aware,
                    "status": "loaded",
                    "reject_reason": None,
                    "row_count": 0,
                    "bad_row_count": 0,
                }
            ],
        )


def test_pending_files_reuses_known_hashes_without_reading_disk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "landing"
    t1 = datetime(2026, 4, 1, 23, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 4, 2, 23, 0, 0, tzinfo=UTC)
    p1 = _write_landing_file(root / "ibis" / "STL-20260401.01.002.CSV", b"first-content", t1)
    p2 = _write_landing_file(
        root / "reference" / "business_calendar" / "business_calendar_20260401.csv",
        b"date,is_business_day,holiday_name,data_origin\n",
        t2,
    )

    # First scan populates known_hashes
    first = pending_files(root, set())
    assert len(first) == 2
    known_hashes: dict[tuple[str, int, int], str] = {}
    for path, file_hash in first:
        st = path.stat()
        known_hashes[(path.relative_to(root).as_posix(), st.st_mtime_ns, st.st_size)] = file_hash

    # Forbid reading files on disk when known_hashes matches
    def forbid_open(*args, **kwargs):
        raise AssertionError("disk file must not be read when known_hashes matches")

    monkeypatch.setattr(Path, "open", forbid_open)

    # Unchanged files still return hashes without opening disk
    reused = pending_files(root, set(), known_hashes=known_hashes)
    assert reused == first

    # Seen triple filtered out without reading disk
    st1 = p1.stat()
    delivered1 = datetime.fromtimestamp(st1.st_mtime_ns // 1_000_000_000, tz=UTC) + timedelta(
        microseconds=(st1.st_mtime_ns % 1_000_000_000) // 1_000
    )
    filtered = pending_files(
        root,
        {(first[0][1], p1.name, delivered1)},
        known_hashes=known_hashes,
    )
    assert filtered == [(p2, first[1][1])]

    # Changing mtime_ns invalidates known_hashes entry and forces re-read
    monkeypatch.undo()
    _write_landing_file(p1, b"updated-content", t1 + timedelta(seconds=1))
    after_change = pending_files(root, set(), known_hashes=known_hashes)
    hashes_by_path = dict(after_change)
    assert hashes_by_path[p1] != first[0][1]
    assert hashes_by_path[p2] == first[1][1]


def test_reference_files_loaded_and_catalog_error_not_swallowed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    catalog = _temp_catalog(tmp_path)
    ns = "raw"
    ensure_tables(catalog, ns)

    root = tmp_path / "landing"
    delivered = datetime(2026, 4, 1, 23, 0, 0, tzinfo=UTC)
    now = datetime(2026, 4, 2, 0, 0, 0, tzinfo=UTC)

    cost_path = _write_landing_file(
        root / "reference" / "connector_cost" / "connector_cost_20260401.csv",
        (
            b"connector,card_scheme,region_type,card_funding,pricing_model,expected_fee_pct,interchange_pct,scheme_fee_pct,markup_pct,"
            b"expected_fixed_fee_minor,fx_fee_pct,chargeback_fee_minor,currency,settlement_delay_days,new_merchant_delay_days,day_cutoff_tz,effective_from,"
            b"effective_to,data_origin\n"
            b"ibis,Visa,,,BLENDED,1.8500,,,,0,0,0,VND,3,7,Asia/Ho_Chi_Minh,2026-01-01,,reference_pattern\n"
        ),
        delivered,
    )
    cal_path = _write_landing_file(
        root / "reference" / "business_calendar" / "business_calendar_20260401.csv",
        (
            b"date,is_business_day,holiday_name,data_origin\n"
            b"2026-04-30,false,Reunification Day,simulated\n"
        ),
        delivered,
    )

    assert ingest_file(catalog, ns, root, cost_path, now).status == "loaded"
    assert ingest_file(catalog, ns, root, cal_path, now).status == "loaded"
    assert len(_table_rows(catalog, ns, "ref_connector_cost")) == 1
    assert len(_table_rows(catalog, ns, "ref_business_calendar")) == 1

    # Catalog write errors during data append must propagate rather than turning into rejected
    def boom(*args, **kwargs):
        raise OSError("catalog unavailable")

    monkeypatch.setattr(ingest.store, "append_rows", boom)
    cal2 = _write_landing_file(
        root / "reference" / "business_calendar" / "business_calendar_20260402.csv",
        b"date,is_business_day,holiday_name,data_origin\n2026-05-01,false,Labor Day,simulated\n",
        delivered,
    )
    with pytest.raises(OSError, match="catalog unavailable"):
        ingest_file(catalog, ns, root, cal2, now)


def test_source3_ingest_sets_ref_connector_and_truncation_guard(tmp_path: Path) -> None:
    catalog = _temp_catalog(tmp_path)
    ns = "raw"
    ensure_tables(catalog, ns)
    root = tmp_path / "landing"
    delivered = datetime(2026, 4, 1, 6, 0, tzinfo=UTC)
    now = datetime(2026, 4, 1, 6, 5, tzinfo=UTC)

    fx_path = _write_landing_file(
        root / "reference" / "fx_rate" / "fx_rate_20260401.csv",
        b"rate_date,base_currency,quote_currency,rate,source,data_origin\n"
        b"2026-04-01,USD,VND,26226.0000,vcb_transfer,real\n",
        delivered,
    )
    res_fx = ingest_file(catalog, ns, root, fx_path, now, seen_rows=[])
    assert res_fx.status == "loaded"
    landing_rows = _table_rows(catalog, ns, "landing_file")
    assert landing_rows[0]["connector"] == "ref_fx_rate"

    mcc_truncated = _write_landing_file(
        root / "reference" / "mcc" / "mcc_20260401.csv",
        b"mcc,description,mcc_group,data_origin\n0742,Vet,other,real\n",
        delivered,
    )
    res_mcc = ingest_file(
        catalog,
        ns,
        root,
        mcc_truncated,
        now,
        min_rows_by_kind={"mcc": 100},
    )
    assert res_mcc.status == "rejected"
    assert res_mcc.reason == "bad_structure"

    # In-batch duplicate file_hash with shared seen_rows must be marked duplicate
    shared_seen: list[dict] = []
    f1 = _write_landing_file(
        root / "reference" / "fx_rate" / "fx_rate_dup1.csv",
        b"rate_date,base_currency,quote_currency,rate,source,data_origin\n"
        b"2026-04-02,USD,VND,26226.0000,vcb_transfer,real\n",
        delivered,
    )
    f2 = _write_landing_file(
        root / "reference" / "fx_rate" / "fx_rate_dup2.csv",
        b"rate_date,base_currency,quote_currency,rate,source,data_origin\n"
        b"2026-04-02,USD,VND,26226.0000,vcb_transfer,real\n",
        delivered,
    )
    assert ingest_file(catalog, ns, root, f1, now, seen_rows=shared_seen).status == "loaded"
    assert ingest_file(catalog, ns, root, f2, now, seen_rows=shared_seen).status == "duplicate"


FRAUD_HEADER = (
    b"report_id,connector,connector_transaction_id,card_network,report_date,transaction_date,"
    b"fraud_type,amount,currency\n"
)


def test_unknown_folder_rejected_and_next_file_still_loads(tmp_path: Path) -> None:
    catalog = _temp_catalog(tmp_path)
    ns = "raw"
    ensure_tables(catalog, ns)
    root = tmp_path / "landing"
    delivered = datetime(2026, 4, 1, 6, 0, tzinfo=UTC)
    now = datetime(2026, 4, 1, 6, 5, tzinfo=UTC)
    stray = _write_landing_file(root / "mystery" / "x.csv", b"a,b\n1,2\n", delivered)
    fraud = _write_landing_file(
        root / "fraud_reports" / "fraud_report_2026-04-01.csv",
        FRAUD_HEADER + b"frr_1,ibis,ctx_1,Visa,2026-04-01,2026-03-20,lost_stolen,150000,VND\n",
        delivered + timedelta(seconds=1),
    )
    assert {p.name for p, _ in pending_files(root, set())} == {"x.csv", fraud.name}

    seen: list[dict] = []
    res = ingest_file(catalog, ns, root, stray, now, seen_rows=seen)
    assert (res.status, res.reason) == ("rejected", "unknown_source")
    assert ingest_file(catalog, ns, root, fraud, now, seen_rows=seen).status == "loaded"
    by_name = {r["file_name"]: r for r in _table_rows(catalog, ns, "landing_file")}
    assert by_name["x.csv"]["connector"] is None and by_name["x.csv"]["kind"] == "unknown"
    assert (by_name[fraud.name]["connector"], by_name[fraud.name]["kind"]) == (None, "fraud_report")
    (line,) = _table_rows(catalog, ns, "fraud_report_line")
    assert line["line_no"] == 2 and line["fields"][0] == "frr_1" and line["field_count"] == 9


def test_fraud_report_header_and_bad_rows(tmp_path: Path) -> None:
    catalog = _temp_catalog(tmp_path)
    ns = "raw"
    ensure_tables(catalog, ns)
    root = tmp_path / "landing"
    delivered = datetime(2026, 4, 2, 6, 0, tzinfo=UTC)
    now = datetime(2026, 4, 2, 6, 5, tzinfo=UTC)
    wrong = _write_landing_file(
        root / "fraud_reports" / "fraud_report_2026-04-02.csv",
        b"report_id,connector\nfrr_1,ibis\n",
        delivered,
    )
    assert ingest_file(catalog, ns, root, wrong, now, seen_rows=[]).reason == "schema_mismatch"
    bad = _write_landing_file(
        root / "fraud_reports" / "fraud_report_2026-04-03.csv",
        FRAUD_HEADER
        + b"frr_1,ibis,ctx_1,Visa,2026-04-03,2026-03-20,lost_stolen,150000,VND\n"
        + b"frr_2,ibis,ctx_2,Visa,2026-04-03,2026-03-20,lost_stolen,12x34,VND\n"
        + b"frr_3,ibis,ctx_3,Visa,2026-04-03,2026-03-20,lost_stolen,150000\n",
        delivered,
    )
    res = ingest_file(catalog, ns, root, bad, now, seen_rows=[])
    assert (res.status, res.rows, res.bad_rows) == ("loaded", 3, 2)
    raw = sorted(r["raw_line"] for r in _table_rows(catalog, ns, "fraud_report_line"))
    assert raw[2].endswith(",150000")  # kept verbatim
    misnamed = _write_landing_file(root / "fraud_reports" / "fraud.csv", FRAUD_HEADER, delivered)
    assert ingest_file(catalog, ns, root, misnamed, now, seen_rows=[]).reason == "bad_name"


def test_streamed_sources_ingest_in_batches(tmp_path: Path, monkeypatch) -> None:
    from tohaku_lake.landing import bank_statement, heron, kestrel

    monkeypatch.setattr(ingest, "WRITE_BATCH_ROWS", 2)
    catalog = _temp_catalog(tmp_path)
    ns = "raw"
    ensure_tables(catalog, ns)
    root = tmp_path / "landing"
    delivered = datetime(2026, 4, 3, 6, 0, tzinfo=UTC)
    now = datetime(2026, 4, 3, 6, 5, tzinfo=UTC)

    def csv_bytes(header: tuple[str, ...], *rows: list[str]) -> bytes:
        return ("\n".join(",".join(r) for r in (list(header), *rows)) + "\n").encode()

    k_row = [""] * len(kestrel.HEADER)
    k_row[kestrel.HEADER.index("Type")] = "Settled"
    k_row[kestrel.HEADER.index("Net Credit (NC)")] = "100"
    k_pay = [""] * len(kestrel.HEADER)
    k_pay[kestrel.HEADER.index("Type")] = kestrel.PAYOUT
    k_pay[kestrel.HEADER.index("Net Debit (NC)")] = "300"
    files = {
        "kestrel/settlement_detail_report_2026-04-03.csv": csv_bytes(
            kestrel.HEADER, k_row, k_row, k_row, k_pay
        ),
        "heron/payout_reconciliation_itemized_2026-04-03.csv": csv_bytes(
            heron.HEADER, ["only", "two"]
        ),
        "bank_statement/bank_statement_2026-04-03.csv": csv_bytes(
            bank_statement.HEADER, ["2026-04-03", "2026-04-04", "10", "VND", "K", "K 1"]
        ),
    }
    seen: list[dict] = []
    results = {}
    for i, (rel, data) in enumerate(files.items()):
        path = _write_landing_file(root / rel, data, delivered + timedelta(seconds=i))
        results[rel.split("/")[0]] = ingest_file(catalog, ns, root, path, now, seen_rows=seen)

    assert [(r.status, r.rows, r.bad_rows) for r in results.values()] == [
        ("loaded", 4, 0),
        ("loaded", 1, 1),
        ("loaded", 1, 0),
    ]
    assert len(_table_rows(catalog, ns, "kestrel_sdr_line")) == 4
    assert len(_table_rows(catalog, ns, "heron_itemized_line")) == 1
    assert len(_table_rows(catalog, ns, "bank_statement_line")) == 1
    by_name = {r["file_name"]: r for r in _table_rows(catalog, ns, "landing_file")}
    assert by_name["settlement_detail_report_2026-04-03.csv"]["connector"] == "kestrel"
    assert by_name["bank_statement_2026-04-03.csv"]["kind"] == "bank_statement"
    assert by_name["bank_statement_2026-04-03.csv"]["connector"] is None
