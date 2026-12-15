"""End-to-end A10 reconciliation of Ibis money events (spec 2026-12-10 Lát A §8, short PR window).

Drives the full pipeline without cross-importing ``tohaku_sim``:
1. Subprocess ``tohaku-sim backfill --truncate --from 2026-03-16 --to 2026-04-30``
   and ``tohaku-sim settle --truncate --all-deliveries`` into ``tmp_path`` (answers v2:
   ``answers/settle/ibis/``, ``answers/fraud/``).
2. Streams every OLTP row of the money tables (``payment_intent``, ``payment_attempt``,
   ``captures``, ``refund``, ``dispute``, ``merchant_connector_account``) as snapshot (``op='r'``)
   Avro events via ``DebeziumFixtureProducer`` into Kafka and waits for ``SinkFixture`` to commit
   them to ``raw.*``. Snapshot rows carry only the final state of each row, so the time a dispute
   first reached ``dispute`` is exact only once it stopped changing: per-key statuses at an
   intermediate ``as_of`` are asserted for ``settled`` and ``refund`` only (spec §8.1).
3. Evaluates ``landing_sensor`` and materializes ``landing_ingest`` into ``raw.*``.
4. Materializes ``lake_dbt`` (``events`` + ``core`` excluding ``tag:recon``), then runs
   ``tag:recon`` incrementally at ``as_of = 2026-04-10`` followed by ``as_of = 2026-05-15``.
5. Verifies incremental-vs-full-refresh parity at both dates, ``file_events.csv``,
   ``settlement_expected.csv.gz`` at both dates, ``recon_breaks.csv`` A10 recall (>= 0.99)
   and false positive rate (<= 0.01), and ``core.recon_status_history`` transitions.
"""

from __future__ import annotations

import csv
import gzip
import json
import os
import re
import shutil
import subprocess
import sys
from collections import Counter
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg2
import pytest
from dagster import DagsterInstance, RunRequest, SkipReason, build_sensor_context, materialize
from support.lake import LakeFixture
from support.producer import AVRO_DIR, TABLES, DebeziumFixtureProducer
from support.runid import new_run_id
from support.sink import SinkFixture

from tohaku_lake import trino
from tohaku_lake.assets_dbt import dbt_resource, lake_dbt
from tohaku_lake.assets_landing import landing_ingest, landing_sensor
from tohaku_lake.recon_verify import diff_recon_tables, drop_verify_schema, run_dbt_full_refresh
from tohaku_lake.registry import delete_subject
from tohaku_lake.resources import LakeResource
from tohaku_lake.settings import Settings
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

SETTINGS = Settings.from_env()
REPO = Path(__file__).resolve().parents[5]
DBT_PROJECT = REPO / "pipelines" / "transform" / "dbt"
DBT_PROFILES = REPO / "pipelines" / "orchestration" / "dagster" / "dbt_profiles"
VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=UTC)

_WINDOW_FROM = "2026-03-16"
_WINDOW_TO = "2026-04-30"
_AS_OF_MID = "2026-04-10"
_AS_OF_FINAL = "2026-05-15"


def _require_test_oltp_dsn() -> str:
    dsn = os.environ.get("TOHAKU_TEST_OLTP_DSN", "").strip()
    if not dsn:
        pytest.skip("TOHAKU_TEST_OLTP_DSN not set")
    with psycopg2.connect(dsn) as conn:
        dbname = conn.get_dsn_parameters().get("dbname", "")
        if not dbname.endswith("_test"):
            pytest.fail(f"refusing to wipe database {dbname!r}: tests need a database named *_test")
    return dsn


def _simulator_cmd() -> list[str]:
    venv_bin = REPO / "simulator" / ".venv" / "bin" / "tohaku-sim"
    if venv_bin.is_file():
        return [str(venv_bin)]
    return ["uv", "run", "--no-sync", "--project", str(REPO / "simulator"), "tohaku-sim"]


def _subjects(producer: DebeziumFixtureProducer, run_id: str) -> list[str]:
    prefix = f"{SETTINGS.topic_prefix}.{run_id}"
    subjects = []
    for table in TABLES:
        topic = producer.topic(table)
        subjects += [f"{topic}-value", f"{topic}-key", f"{topic}.Value"]
    subjects += [f"{prefix}.io.debezium.connector.postgresql.Source", f"{prefix}.event.block"]
    return subjects


def _to_epoch_us(value: datetime) -> int:
    aware = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    return (aware - _EPOCH_UTC) // timedelta(microseconds=1)


# The Debezium converter card_issuing_country (pipelines/ingestion/debezium/converters, decisions/014)
# turns payment_method_data into the issuer's ISO alpha-2 code or NULL; this harness reads Postgres
# directly, so it applies the same contract in SQL (as reconcile.py does for its digest).
_CONVERTED = {
    ("payment_attempt", "payment_method_data"): (
        "CASE WHEN payment_method_data->'card'->>'card_issuing_country_code' ~ '^[A-Z]{2}$' "
        "THEN payment_method_data->'card'->>'card_issuing_country_code' END"
    ),
}


def _avro_fields(table: str) -> list[str]:
    schema = json.loads((AVRO_DIR / f"{table}.Value.avsc").read_text(encoding="utf-8"))
    return [field["name"] for field in schema["fields"]]


def _stream_oltp_table(
    conn,
    producer: DebeziumFixtureProducer,
    table: str,
    key_cols: tuple[str, ...],
    order_by: str,
    start_lsn: int,
) -> tuple[int, int]:
    """Read all rows from Postgres ``table`` and produce Avro snapshot ``r`` events."""
    fields = _avro_fields(table)
    col_sql = ", ".join(_CONVERTED.get((table, col), f'"{col}"') for col in fields)
    kafka_producer = producer._kafka()
    lsn = start_lsn
    count = 0

    with conn.cursor(name=f"stream_{table}") as cur:
        cur.itersize = 5000
        cur.execute(f'SELECT {col_sql} FROM "{table}" ORDER BY {order_by}')
        while True:
            batch = cur.fetchmany(5000)
            if not batch:
                break
            for raw_row in batch:
                record: dict = {}
                for col, val in zip(fields, raw_row, strict=True):
                    if isinstance(val, datetime):
                        record[col] = _to_epoch_us(val)
                    else:
                        record[col] = val
                key = {k: record[k] for k in key_cols}
                ts_ms = record["modified_at"] // 1000
                lsn += 1
                count += 1
                while True:
                    try:
                        producer.emit(
                            table,
                            "r",
                            key,
                            None,
                            record,
                            lsn=lsn,
                            txid=1,
                            ts_ms=ts_ms,
                            snapshot="true",
                        )
                        break
                    except BufferError:
                        kafka_producer.poll(0.1)
                if count % 2000 == 0:
                    kafka_producer.poll(0)

    producer.flush()
    return count, lsn


STREAMED_TABLES = (
    "payment_intent",
    "payment_attempt",
    "captures",
    "refund",
    "dispute",
    "merchant_connector_account",
)


def _key_fields(table: str) -> tuple[str, ...]:
    schema = json.loads((AVRO_DIR / f"{table}-key.avsc").read_text(encoding="utf-8"))
    return tuple(field["name"] for field in schema["fields"])


def stream_money_tables(dsn: str, producer: DebeziumFixtureProducer) -> dict[str, int]:
    """Stream every row of the money tables as snapshot events; returns rows per table."""
    counts: dict[str, int] = {}
    lsn = 0
    with psycopg2.connect(dsn) as conn:
        for table in STREAMED_TABLES:
            keys = _key_fields(table)
            order = ", ".join(("modified_at", *keys))
            counts[table], lsn = _stream_oltp_table(conn, producer, table, keys, order, lsn)
    return counts


def _dbt_recon_build(lake: LakeFixture, target_dir: Path, *, as_of: str) -> str:
    dbt_bin = Path(sys.executable).parent / "dbt"
    dbt_exe = str(dbt_bin) if dbt_bin.exists() else (shutil.which("dbt") or "dbt")
    variables = {"schema_prefix": lake.prefix, "as_of": as_of, "ci_guards": True}
    cmd = [
        dbt_exe,
        "build",
        "--select",
        "tag:recon",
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
        json.dumps(variables),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, cwd=DBT_PROJECT)
    output = f"{res.stdout}\n{res.stderr}"
    assert res.returncode == 0, f"dbt build tag:recon (as_of={as_of}) failed:\n{output}"
    return output


def _assert_matches_full_refresh(
    lake: LakeFixture, *, as_of: str, extra_tables: tuple[str, ...] = ()
) -> None:
    main_core = lake.namespaces[2]
    verify_core = f"{lake.prefix}core_verify"
    trino.execute(f"CREATE SCHEMA IF NOT EXISTS iceberg.{verify_core}", SETTINGS.trino_url)
    try:
        run_dbt_full_refresh(lake.prefix, as_of, verify_core)
        diffs = diff_recon_tables(SETTINGS.trino_url, main_core, verify_core)
        for d in diffs:
            assert d.total_diff == 0, (
                f"as_of={as_of} {d.table} incremental != full-refresh: "
                f"only_in_main={d.only_in_main}, only_in_verify={d.only_in_verify}"
            )
        for tbl in extra_tables:  # tables outside diff_recon_tables, e.g. recon_bank_batch
            for a, b in ((main_core, verify_core), (verify_core, main_core)):
                extra = trino.query(
                    f"SELECT count(*) FROM (SELECT * FROM iceberg.{a}.{tbl} "
                    f"EXCEPT ALL SELECT * FROM iceberg.{b}.{tbl})",
                    SETTINGS.trino_url,
                )[0][0]
                assert extra == 0, f"as_of={as_of} {tbl} incremental != full-refresh ({a}: {extra})"
        for tbl in ("recon_internal", "recon_file_line"):
            bad = trino.query(
                f"SELECT count(*) FROM {qualified('core', tbl, lake.prefix)} "
                f"WHERE as_of IS NULL OR as_of > DATE '{as_of}'",
                SETTINGS.trino_url,
            )[0][0]
            assert bad == 0, f"{tbl} has {bad} rows with NULL or > {as_of} as_of"
    finally:
        drop_verify_schema(SETTINGS.trino_url, verify_core)


def _vn_date_from_iso(iso_utc: str) -> date:
    dt = datetime.fromisoformat(iso_utc.replace("Z", "+00:00"))
    return dt.astimezone(VN_TZ).date()


def settle_answers(answers_dir: Path, connector: str = "ibis") -> Path:
    """``answers/settle/<connector>/`` with a schema_version check (spec Lát A §3.2)."""
    folder = answers_dir / "settle" / connector
    with open(folder / "recon_breaks.csv", newline="", encoding="utf-8") as handle:
        first = next(csv.DictReader(handle), None)
    if first is not None and first["schema_version"] != "2":
        pytest.fail(f"{folder}: answers schema_version {first['schema_version']!r}, test expects 2")
    return folder


Key = tuple[str, str]  # (event_type, external_ref)


def _assert_settlement_expected(
    lake: LakeFixture,
    answers: Path,
    breaks_by_key: dict[Key, str],
    *,
    as_of: str,
    event_types: tuple[str, ...] | None = None,
    connector: str = "ibis",
) -> dict[Key, str]:
    """Per-key status of ``recon_internal`` against ``settlement_expected.csv.gz`` at ``as_of``."""
    as_of_date = date.fromisoformat(as_of)
    rows_actual = trino.query(
        f"SELECT event_type, external_ref, status, diff_type, due_date "
        f"FROM {qualified('core', 'recon_internal', lake.prefix)} WHERE connector = '{connector}'",
        SETTINGS.trino_url,
    )
    contract_due = {(r[0], r[1]): r[4] for r in rows_actual}
    actual = {
        (et, ref): (status, diff_type)
        for et, ref, status, diff_type, _ in rows_actual
        if event_types is None or et in event_types
    }

    # D3 lines (scenarios.csv) carry their late delivery date as due_date; recon judges them
    # against the contract due date (recon_internal.due_date; money_event tests check that date).
    late: set[Key] = set()
    scenarios = answers / "scenarios.csv"
    if scenarios.exists():
        with scenarios.open(encoding="utf-8") as handle:
            late = {
                (r["event_type"], r["external_ref"])
                for r in csv.DictReader(handle)
                if r["scenario"] == "D3"
            }
    with gzip.open(answers / "settlement_expected.csv.gz", "rt", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))

    expected_status: dict[Key, str] = {}
    for row in rows:
        key = (row["event_type"], row["external_ref"])
        if event_types is not None and key[0] not in event_types:
            continue
        due_d = date.fromisoformat(row["due_date"])
        if key in late and key in contract_due:
            # A D3 line is late by definition: its contract due date precedes its delivery date.
            assert contract_due[key] < due_d, (key, contract_due[key], due_d)
            due_d = contract_due[key]
        fname = row["file_name"]
        visible = bool(fname) and _vn_date_from_iso(row["delivered_at_utc"]) <= as_of_date
        if visible:
            exp = (
                "matched_with_diff"
                if breaks_by_key.get(key) in ("amount_diff", "fee_diff")
                else "matched"
            )
        elif as_of_date <= due_d:
            exp = "pending"
        else:
            exp = "missing_in_file"
        expected_status[key] = exp

    assert set(actual) == set(expected_status), (
        f"as_of={as_of} key mismatch: only_actual={sorted(set(actual) - set(expected_status))[:5]}, "
        f"only_expected={sorted(set(expected_status) - set(actual))[:5]}"
    )
    mismatches = [
        (key, expected_status[key], actual[key])
        for key in sorted(expected_status)
        if actual[key][0] != expected_status[key]
    ]
    assert not mismatches, f"as_of={as_of} settlement_expected mismatches: {mismatches[:10]}"
    return expected_status


_RAW_LINE_TABLE = {
    "ibis": "ibis_stl_line",
    "kestrel": "kestrel_sdr_line",
    "heron": "heron_itemized_line",
}


def _assert_file_events(lake: LakeFixture, answers_dir: Path, connector: str = "ibis") -> None:
    """``file_events.csv`` of a connector (``answers_dir`` is ``answers/settle/<connector>``)."""
    lf_rows = trino.query(
        f"SELECT file_name, file_hash, delivered_at, status, reject_reason, row_count, bad_row_count "
        f"FROM {qualified('raw', 'landing_file', lake.prefix)} "
        f"WHERE connector = '{connector}' AND kind = 'settlement' "
        "ORDER BY delivered_at ASC, ingested_at ASC",
        SETTINGS.trino_url,
    )
    by_name: dict[str, list[tuple]] = {}
    for row in lf_rows:
        by_name.setdefault(row[0], []).append(row)

    sl_files = {
        row[0]: row[1]
        for row in trino.query(
            f"SELECT DISTINCT file_name, delivered_at "
            f"FROM {qualified('core', 'settlement_line', lake.prefix)} "
            f"WHERE connector = '{connector}'",
            SETTINGS.trino_url,
        )
    }

    with open(answers_dir / "file_events.csv", newline="", encoding="utf-8") as handle:
        events = list(csv.DictReader(handle))
    assert events, "file_events.csv must not be empty"

    for ev in events:
        fname = ev["file_name"]
        kind = ev["kind"]
        outcome = ev["expected_outcome"]
        quarantined = int(ev["quarantined_rows"])
        rows = by_name.get(fname, [])
        assert rows, f"missing raw.landing_file entries for {fname} ({kind})"

        if outcome == "rejected":
            rejected_rows = [r for r in rows if r[3] == "rejected"]
            assert rejected_rows, f"{fname} expected rejected row in raw.landing_file, got {rows}"
            assert any(r[3] == "loaded" for r in rows), (
                f"{fname} expected follow-up loaded row after truncation, got {rows}"
            )
        elif outcome == "skipped":
            assert any(r[3] == "loaded" for r in rows), (
                f"{fname} missing initial loaded row: {rows}"
            )
            assert any(r[3] == "duplicate" for r in rows), (
                f"{fname} expected duplicate row for resend, got {rows}"
            )
        elif outcome == "replaces_batch":
            loaded_rows = [r for r in rows if r[3] == "loaded"]
            assert len(loaded_rows) >= 2, (
                f"{fname} expected >= 2 loaded deliveries for correction, got {rows}"
            )
            assert len({r[1] for r in loaded_rows}) >= 2, (
                f"{fname} correction must have distinct file_hash: {loaded_rows}"
            )
            latest_delivered = max(r[2] for r in loaded_rows)
            assert sl_files.get(fname) == latest_delivered, (
                f"{fname} settlement_line did not select latest correction {latest_delivered}: "
                f"{sl_files.get(fname)}"
            )
        elif outcome == "loaded_late":
            loaded_rows = [r for r in rows if r[3] == "loaded"]
            assert loaded_rows, f"{fname} expected loaded row for late file: {rows}"
            ymd = re.search(r"(\d{4})-?(\d{2})-?(\d{2})", fname)
            assert ymd, f"no date in file name {fname}"
            batch_date = date(*map(int, ymd.groups()))
            delivered_vn = loaded_rows[-1][2].astimezone(VN_TZ).date()
            assert delivered_vn > batch_date, (
                f"{fname} late file delivered_vn={delivered_vn} not after {batch_date}"
            )
        elif outcome == "amount_plausibility_warn":
            # unit_x100 (spec §5.3): the file loads (footer is right); its correction replaces it.
            assert any(r[3] == "loaded" for r in rows), f"{fname} unit_x100 file not loaded: {rows}"
        elif outcome == "row_quarantined":
            loaded_rows = [r for r in rows if r[3] == "loaded"]
            assert loaded_rows, f"{fname} expected loaded row with quarantined lines: {rows}"
            assert any(r[6] == quarantined for r in loaded_rows), (
                f"{fname} bad_row_count mismatch: expected {quarantined}, got {loaded_rows}"
            )
            raw_cnt = trino.query(
                f"SELECT count(*) FROM {qualified('raw', _RAW_LINE_TABLE[connector], lake.prefix)} "
                f"WHERE file_name = '{fname}'",
                SETTINGS.trino_url,
            )[0][0]
            assert raw_cnt >= quarantined
        else:
            raise AssertionError(f"unexpected file_events outcome {outcome!r}")


def _assert_a10_breaks(
    lake: LakeFixture, answers: Path, connector: str = "ibis"
) -> tuple[float, float]:
    """A10 on every event_type: tokens of ``recon_breaks.csv`` vs the breaks found by recon."""
    with open(answers / "recon_breaks.csv", newline="", encoding="utf-8") as handle:
        answer_rows = list(csv.DictReader(handle))
    assert answer_rows, "recon_breaks.csv must not be empty"

    expected_tokens: Counter[tuple] = Counter()
    for row in answer_rows:
        bt, et, ref = row["break_type"], row["event_type"], row["external_ref"]
        if bt == "missing_in_file":
            expected_tokens[("internal", "missing_in_file", None, et, ref)] += 1
        elif bt == "amount_diff":
            expected_tokens[("internal", "matched_with_diff", "amount", et, ref)] += 1
        elif bt == "fee_diff":
            expected_tokens[("internal", "matched_with_diff", "fee", et, ref)] += 1
        elif bt == "missing_internal":
            expected_tokens[("file_line", "missing_internal", row["file_name"], et, ref)] += 1
        elif bt in ("duplicate_in_file", "duplicate_across_files"):
            expected_tokens[("file_line", "duplicate", row["file_name"], et, ref)] += 1
        else:
            raise AssertionError(f"unknown break_type {bt!r}")

    internal_breaks = trino.query(
        f"SELECT status, diff_type, event_type, external_ref "
        f"FROM {qualified('core', 'recon_internal', lake.prefix)} "
        f"WHERE connector = '{connector}' AND status IN ('missing_in_file', 'matched_with_diff')",
        SETTINGS.trino_url,
    )
    file_breaks = trino.query(
        f"SELECT status, file_name, event_type, external_ref "
        f"FROM {qualified('core', 'recon_file_line', lake.prefix)} "
        f"WHERE connector = '{connector}' AND status IN ('missing_internal', 'duplicate')",
        SETTINGS.trino_url,
    )

    actual_tokens: Counter[tuple] = Counter()
    for status, diff_type, et, ref in internal_breaks:
        actual_tokens[("internal", status, diff_type, et, ref)] += 1
    for status, fname, et, ref in file_breaks:
        actual_tokens[("file_line", status, fname, et, ref)] += 1

    matched_count = sum((expected_tokens & actual_tokens).values())
    total_expected = sum(expected_tokens.values())
    total_actual = sum(actual_tokens.values())
    false_positives = sum((actual_tokens - expected_tokens).values())
    missed = sum((expected_tokens - actual_tokens).values())

    recall = matched_count / total_expected
    fp_rate = 0.0 if total_actual == 0 else false_positives / total_actual

    print(
        f"A10_METRICS connector={connector} expected={total_expected} actual={total_actual} "
        f"matched={matched_count} missed={missed} false_positives={false_positives} "
        f"recall={recall:.6f} fp_rate={fp_rate:.6f}"
    )

    assert recall >= 0.99, (
        f"A10 recall {recall:.4f} < 0.99; missed={list((expected_tokens - actual_tokens).elements())[:20]}"
    )
    assert fp_rate <= 0.01, (
        f"A10 fp_rate {fp_rate:.4f} > 0.01; fp={list((actual_tokens - expected_tokens).elements())[:20]}"
    )
    return recall, fp_rate


def _assert_status_history_transitions(
    lake: LakeFixture,
    mid_statuses: dict[Key, str],
    final_statuses: dict[Key, str],
    *,
    as_of_mid: str,
    as_of_final: str,
) -> None:
    expected_transition = sorted(
        key
        for key, st_mid in mid_statuses.items()
        if st_mid == "pending" and final_statuses.get(key) == "matched"
    )
    assert expected_transition, (
        f"expected a key pending at {as_of_mid} and matched at {as_of_final}"
    )

    event_type, ref = expected_transition[0]
    rows = trino.query(
        f"SELECT status, diff_type, as_of "
        f"FROM {qualified('core', 'recon_status_history', lake.prefix)} "
        f"WHERE subject = 'money_event' AND subject_key = 'ibis|{event_type}|{ref}' "
        "ORDER BY as_of ASC, computed_at ASC",
        SETTINGS.trino_url,
    )
    assert rows == [
        ("pending", None, date.fromisoformat(as_of_mid)),
        ("matched", None, date.fromisoformat(as_of_final)),
    ], f"unexpected status history for {event_type}|{ref}: {rows}"


@pytest.fixture
def e2e_world() -> Iterator[tuple[str, DebeziumFixtureProducer, SinkFixture, LakeFixture]]:
    dsn = _require_test_oltp_dsn()
    run_id = new_run_id()
    producer = DebeziumFixtureProducer(
        SETTINGS.kafka_bootstrap, SETTINGS.registry_url, SETTINGS.topic_prefix, run_id
    )
    sink = SinkFixture(run_id, commit_ms=30000)
    lake = LakeFixture(run_id)
    try:
        lake.create_namespaces()
        producer.ensure_topics()
        producer.register_schemas()
        sink.register()
        yield dsn, producer, sink, lake
    finally:
        sink.delete()
        lake.drop_namespaces()
        producer.delete_topics()
        for subject in _subjects(producer, run_id):
            delete_subject(subject, SETTINGS.registry_url)


def test_recon_ibis_end_to_end_a10(
    e2e_world: tuple[str, DebeziumFixtureProducer, SinkFixture, LakeFixture],
    tmp_path: Path,
) -> None:
    dsn, producer, sink, lake = e2e_world
    answers_dir = tmp_path / "answers"
    landing_dir = tmp_path / "landing"
    target_dir = tmp_path / "dbt_target"

    sim_cmd = _simulator_cmd()
    subprocess.run(
        [
            *sim_cmd,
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
            *sim_cmd,
            "settle",
            "--truncate",
            "--all-deliveries",
            "--landing-dir",
            str(landing_dir),
            "--answers-dir",
            str(answers_dir),
        ],
        check=True,
    )

    counts = stream_money_tables(dsn, producer)
    for table, count in counts.items():
        sink.wait_commit(table, count, timeout_s=1800)
    assert counts["payment_attempt"] > 0 and counts["merchant_connector_account"] > 0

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
        sensor_ctx = build_sensor_context(resources={"lake": lake_resource})
        req = landing_sensor(sensor_ctx)
        assert isinstance(req, RunRequest), f"expected RunRequest from landing_sensor, got {req}"

        ingest_res = materialize(
            [landing_ingest],
            resources={"lake": lake_resource},
            instance=instance,
        )
        assert ingest_res.success

        # Confirm cursor syncs and fast-path skips without re-ingesting.
        sync_ctx = build_sensor_context(cursor=sensor_ctx.cursor, resources={"lake": lake_resource})
        assert isinstance(landing_sensor(sync_ctx), SkipReason)
        fast_ctx = build_sensor_context(cursor=sync_ctx.cursor, resources={"lake": lake_resource})
        assert isinstance(landing_sensor(fast_ctx), SkipReason)

        lake_res = materialize(
            [lake_dbt],
            resources={"lake": lake_resource, "dbt": dbt_resource()},
            instance=instance,
        )
        assert lake_res.success

    answers = settle_answers(answers_dir)
    breaks_by_key = breaks_by_event_key(answers)
    short = ("settled", "refund")

    # Incremental run 1: as_of = 2026-04-10 (files delivered later must be invisible).
    _dbt_recon_build(lake, target_dir, as_of=_AS_OF_MID)
    _assert_matches_full_refresh(lake, as_of=_AS_OF_MID)
    mid_statuses = _assert_settlement_expected(
        lake, answers, breaks_by_key, as_of=_AS_OF_MID, event_types=short
    )
    invisible_later = trino.query(
        f"SELECT count(*) FROM {qualified('core', 'settlement_line', lake.prefix)} "
        f"WHERE CAST(delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) > DATE '{_AS_OF_MID}'",
        SETTINGS.trino_url,
    )[0][0]
    assert invisible_later == 0

    # Incremental run 2: as_of = 2026-05-15 (all files delivered, late + correction visible).
    _dbt_recon_build(lake, target_dir, as_of=_AS_OF_FINAL)
    _assert_matches_full_refresh(lake, as_of=_AS_OF_FINAL)
    final_statuses = _assert_settlement_expected(
        lake, answers, breaks_by_key, as_of=_AS_OF_FINAL, event_types=short
    )

    _assert_file_events(lake, answers)
    _assert_a10_breaks(lake, answers)
    _assert_status_history_transitions(
        lake, mid_statuses, final_statuses, as_of_mid=_AS_OF_MID, as_of_final=_AS_OF_FINAL
    )


def breaks_by_event_key(answers: Path) -> dict[Key, str]:
    with open(answers / "recon_breaks.csv", newline="", encoding="utf-8") as handle:
        return {
            (row["event_type"], row["external_ref"]): row["break_type"]
            for row in csv.DictReader(handle)
            if row["break_type"] in ("amount_diff", "fee_diff")
        }
