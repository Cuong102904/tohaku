"""Full-stack 13-table OLTP E2E acceptance test (Task 12).

Verifies the complete pipeline on the real local Docker stack in isolated run namespaces:
  simulator (e2e_fast.yaml, seed=4242) -> Postgres OLTP (13 tables) ->
  Debezium CDC -> Kafka / Apicurio -> Iceberg Sink (raw) ->
  dbt build (events + core.stg_*, ci_guards=true) ->
  tohaku-cdc reconcile (missing=0, extra=0, mismatched=0 on all 13 tables).
"""

from __future__ import annotations

import json
import os
import subprocess
import time
from pathlib import Path
from urllib.parse import urlparse

import httpx
import pytest
import yaml
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from support.lake import LakeFixture
from support.runid import new_run_id
from support.sink import SinkFixture

from tohaku_lake import trino
from tohaku_lake.registry import delete_subject
from tohaku_lake.settings import Settings
from tohaku_lake.sources import SOURCE_TABLES

pytestmark = pytest.mark.lake

SETTINGS = Settings.from_env()
REPO = Path(__file__).resolve().parents[5]
SIM_PROJECT = REPO / "simulator"
CDC_PROJECT = REPO / "pipelines" / "ingestion" / "debezium"
DBT_PROJECT = REPO / "pipelines" / "transform" / "dbt"
E2E_FAST_YAML = SIM_PROJECT / "tests" / "fixtures" / "e2e_fast.yaml"
POLICY_PATH = CDC_PROJECT / "connectors" / "column-policy.yaml"
E2E_SEED = 4242


def _pg_python(dsn: str, code: str, payload: dict | None = None) -> object:
    """Run a Postgres snippet inside simulator's venv (keeps dagster venv psycopg-free per ADR 007)."""
    proc = subprocess.run(
        ["uv", "run", "--project", str(SIM_PROJECT), "python", "-c", code],
        input=json.dumps({"dsn": dsn, **(payload or {})}),
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, f"PG helper failed:\n{proc.stdout}\n{proc.stderr}"
    return json.loads(proc.stdout) if proc.stdout.strip() else None


def _require_oltp_test_dsn() -> str:
    dsn = os.environ.get("TOHAKU_TEST_OLTP_DSN", "").strip()
    if not dsn:
        pytest.skip("TOHAKU_TEST_OLTP_DSN not set")
    dbname = _pg_python(
        dsn,
        "import json, sys, psycopg; d=json.load(sys.stdin); "
        "c=psycopg.connect(d['dsn']); print(json.dumps(c.info.dbname))",
    )
    if not str(dbname).endswith("_test"):
        pytest.fail(f"refusing E2E test against non-test DB {dbname!r}")
    return dsn


def _require_cdc_password_files() -> tuple[str, str]:
    src = os.environ.get("TOHAKU_SOURCE_PASSWORD_FILE", "").strip()
    adm = os.environ.get("TOHAKU_ADMIN_PASSWORD_FILE", "").strip()
    if not src or not adm:
        pytest.skip("TOHAKU_SOURCE_PASSWORD_FILE / TOHAKU_ADMIN_PASSWORD_FILE not set")
    return src, adm


def _cdc_env(run_id: str, dbname: str, src_pw_file: str, adm_pw_file: str) -> dict[str, str]:
    source_host = os.environ.get("TOHAKU_E2E_SOURCE_HOST", "172.19.0.2")
    source_port = os.environ.get("TOHAKU_E2E_SOURCE_PORT", "5432")
    return {
        **os.environ,
        "TOHAKU_SOURCE_HOST": source_host,
        "TOHAKU_SOURCE_PORT": source_port,
        "TOHAKU_SOURCE_DATABASE": dbname,
        "TOHAKU_SOURCE_USER": os.environ.get("TOHAKU_SOURCE_USER", "tohaku_cdc"),
        "TOHAKU_SOURCE_PASSWORD_FILE": src_pw_file,
        "TOHAKU_ADMIN_USER": os.environ.get("TOHAKU_ADMIN_USER", "tohaku"),
        "TOHAKU_ADMIN_PASSWORD_FILE": adm_pw_file,
        "TOHAKU_CONNECT_URL": SETTINGS.connect_url,
        "TOHAKU_KAFKA_BOOTSTRAP": SETTINGS.kafka_bootstrap,
        "TOHAKU_REGISTRY_URL": SETTINGS.registry_url,
        "TOHAKU_CONNECTOR_NAME": f"tohaku-e2e-cdc-{run_id}",
        "TOHAKU_SLOT_NAME": f"tohaku_e2e_{run_id}",
        "TOHAKU_PUBLICATION_NAME": f"tohaku_e2e_pub_{run_id}",
        "TOHAKU_TOPIC_PREFIX": f"{SETTINGS.topic_prefix}.{run_id}",
    }


def _policy_info() -> tuple[list[str], dict[str, set[str]]]:
    raw = yaml.safe_load(POLICY_PATH.read_text(encoding="utf-8"))
    tables = list(raw["tables"])
    excluded: dict[str, set[str]] = {}
    for qualified_name, cols in raw["tables"].items():
        if not qualified_name.startswith("public."):
            continue
        short = qualified_name.split(".", 1)[1]
        excluded[short] = {c["name"] for c in cols if not c.get("include", True)}
    return tables, excluded


def _all_cdc_topics(topic_prefix: str, policy_tables: list[str]) -> list[str]:
    data_tables = [t for t in policy_tables if t != "cdc.heartbeat"]
    return [
        *[f"{topic_prefix}.{t}" for t in data_tables],
        f"{topic_prefix}.cdc.heartbeat",
        f"{topic_prefix}.transaction",
        f"__debezium-heartbeat.{topic_prefix}",
    ]


def _create_topics(bootstrap: str, topics: list[str]) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    new_topics = [
        NewTopic(t, num_partitions=1, replication_factor=1, config={"cleanup.policy": "delete"})
        for t in topics
    ]
    futures = admin.create_topics(new_topics)
    for future in futures.values():
        try:
            future.result(30)
        except KafkaException as exc:
            if exc.args[0].name() != "TOPIC_ALREADY_EXISTS":
                raise


def _delete_topics(bootstrap: str, topics: list[str]) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    futures = admin.delete_topics(topics)
    for future in futures.values():
        try:
            future.result(30)
        except Exception:
            pass


def _write_dbt_profile(directory: Path) -> None:
    url = urlparse(SETTINGS.trino_url)
    profile = {
        "tohaku": {
            "target": "local",
            "outputs": {
                "local": {
                    "type": "trino",
                    "method": "none",
                    "user": "tohaku-dbt-e2e",
                    "host": url.hostname,
                    "port": url.port,
                    "database": "iceberg",
                    "schema": "events",
                    "threads": 1,
                    "http_scheme": url.scheme,
                }
            },
        }
    }
    (directory / "profiles.yml").write_text(yaml.safe_dump(profile), encoding="utf-8")


def _extract_struct_fields(row_type: str) -> set[str]:
    inner = row_type.strip()
    if inner.startswith("row(") and inner.endswith(")"):
        inner = inner[4:-1]
    fields: set[str] = set()
    buf: list[str] = []
    depth = 0
    in_quotes = False
    for ch in inner:
        if ch == '"':
            in_quotes = not in_quotes
        elif not in_quotes:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            elif ch == "," and depth == 0:
                part = "".join(buf).strip()
                if part:
                    fields.add(part.split(None, 1)[0].strip('"'))
                buf = []
                continue
        buf.append(ch)
    last = "".join(buf).strip()
    if last:
        fields.add(last.split(None, 1)[0].strip('"'))
    return fields


def _run_cmd(
    cmd: list[str], *, env: dict[str, str] | None = None, cwd: Path | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, env=env, cwd=cwd, capture_output=True, text=True)


def _wait_connect_running(connect_url: str, name: str, timeout_s: float = 120) -> None:
    deadline = time.monotonic() + timeout_s
    last_status = None
    while time.monotonic() < deadline:
        resp = httpx.get(f"{connect_url.rstrip('/')}/connectors/{name}/status", timeout=10)
        if resp.status_code == 200:
            last_status = resp.json()
            conn_state = last_status.get("connector", {}).get("state")
            task_states = [t.get("state") for t in last_status.get("tasks", [])]
            if "FAILED" in (conn_state, *task_states):
                raise RuntimeError(f"Connector {name} FAILED: {last_status}")
            if conn_state == "RUNNING" and task_states and all(s == "RUNNING" for s in task_states):
                return
        time.sleep(2)
    raise TimeoutError(f"Connector {name} not RUNNING after {timeout_s}s: {last_status}")


def _truncate_oltp(dsn: str) -> None:
    table_list = ", ".join(f'public."{t}"' for t in SOURCE_TABLES)
    _pg_python(
        dsn,
        f"import json, sys, psycopg; d=json.load(sys.stdin); "
        f"c=psycopg.connect(d['dsn']); c.execute('TRUNCATE {table_list}'); c.commit()",
    )


def test_oltp_13_tables_end_to_end(tmp_path: Path) -> None:
    dsn = _require_oltp_test_dsn()
    src_pw_file, adm_pw_file = _require_cdc_password_files()
    dbname = urlparse(dsn).path.lstrip("/")
    run_id = new_run_id()
    cdc_env = _cdc_env(run_id, dbname, src_pw_file, adm_pw_file)
    topic_prefix = cdc_env["TOHAKU_TOPIC_PREFIX"]
    debezium_name = cdc_env["TOHAKU_CONNECTOR_NAME"]
    slot_name = cdc_env["TOHAKU_SLOT_NAME"]
    pub_name = cdc_env["TOHAKU_PUBLICATION_NAME"]

    policy_tables, excluded_cols = _policy_info()
    cdc_topics = _all_cdc_topics(topic_prefix, policy_tables)
    lake = LakeFixture(run_id)
    sink = SinkFixture(run_id, commit_ms=15000)

    profiles_dir = tmp_path / "dbt_profile"
    profiles_dir.mkdir()
    _write_dbt_profile(profiles_dir)
    dbt_target = tmp_path / "dbt_target"
    answers_dir = tmp_path / "sim_answers"
    expect_path = tmp_path / "reconcile_expect.json"
    expect_path.write_text("{}", encoding="utf-8")

    # Truncate all 13 OLTP tables cleanly before starting CDC so the pipeline starts empty.
    _truncate_oltp(dsn)

    try:
        lake.create_namespaces()
        _create_topics(SETTINGS.kafka_bootstrap, cdc_topics)

        # 1. Bootstrap source (13 tables), register Debezium & Iceberg Sink connectors.
        boot = _run_cmd(
            ["uv", "run", "--project", str(CDC_PROJECT), "tohaku-cdc", "bootstrap"], env=cdc_env
        )
        assert boot.returncode == 0, f"bootstrap failed:\n{boot.stdout}\n{boot.stderr}"

        reg = _run_cmd(
            ["uv", "run", "--project", str(CDC_PROJECT), "tohaku-cdc", "register"], env=cdc_env
        )
        assert reg.returncode == 0, f"debezium register failed:\n{reg.stdout}\n{reg.stderr}"

        _wait_connect_running(SETTINGS.connect_url, debezium_name, timeout_s=120)

        sink.register(wait_running_s=90)

        # 2. Run simulator 10-day backfill + IMMEDIATE check BEFORE any synthetic DB mutations.
        backfill = _run_cmd(
            [
                "uv",
                "run",
                "--project",
                str(SIM_PROJECT),
                "tohaku-sim",
                "backfill",
                "--config",
                str(E2E_FAST_YAML),
                "--dsn",
                dsn,
                "--answers-dir",
                str(answers_dir),
                "--seed",
                str(E2E_SEED),
                "--truncate",
            ]
        )
        assert backfill.returncode == 0, f"backfill failed:\n{backfill.stdout}\n{backfill.stderr}"

        check = _run_cmd(
            [
                "uv",
                "run",
                "--project",
                str(SIM_PROJECT),
                "tohaku-sim",
                "check",
                "--config",
                str(E2E_FAST_YAML),
                "--dsn",
                dsn,
                "--answers-dir",
                str(answers_dir),
            ]
        )
        assert check.returncode == 0, f"tohaku-sim check failed:\n{check.stdout}\n{check.stderr}"

        # 3. ONLY AFTER check passes: inject fraud_check smoke row, 1 blocklist DELETE,
        #    and a dedicated synthetic refund row with an incompressible 16,000-char TOAST field + UPDATE.
        toast_refund_id = f"ref_toast_{run_id}"
        toast_payload = os.urandom(8000).hex()
        assert len(toast_payload) == 16000
        frm_id = f"frm_e2e_{run_id}"

        mut_result = _pg_python(
            dsn,
            """
import json, sys, psycopg
d = json.load(sys.stdin)
with psycopg.connect(d["dsn"]) as conn:
    conn.execute(
        '''
        INSERT INTO public.fraud_check (
            frm_id, merchant_id, attempt_id, frm_name,
            frm_transaction_type, frm_status, last_step
        ) VALUES (%s, %s, %s, %s, %s::"FraudCheckType", %s::"FraudCheckStatus", %s)
        ''',
        [d["frm_id"], "merchant_1720000001", "att_e2e_smoke", "tohaku_frm", "pre_frm", "legit", "pre_frm"],
    )
    deleted_blk = conn.execute(
        '''
        DELETE FROM public.blocklist
        WHERE ctid = (SELECT ctid FROM public.blocklist ORDER BY created_at DESC LIMIT 1)
        RETURNING merchant_id, fingerprint_id, profile_id
        '''
    ).fetchone()
    assert deleted_blk is not None
    conn.execute(
        '''
        INSERT INTO public.refund (
            internal_reference_id, refund_id, payment_id, merchant_id,
            connector_transaction_id, connector, refund_type, total_amount,
            currency, refund_amount, refund_status, sent_to_gateway,
            created_at, modified_at, attempt_id, refund_error_code, refund_reason
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s::"RefundType", %s,
            %s::"Currency", %s, %s::"RefundStatus", %s,
            now(), now(), %s, %s, %s
        )
        ''',
        [
            "iref_" + d["toast_refund_id"],
            d["toast_refund_id"],
            "pay_toast_" + d["run_id"],
            "merchant_1720000001",
            "ctx_toast_" + d["run_id"],
            "kestrel",
            "regular_refund",
            100000,
            "VND",
            50000,
            "failure",
            True,
            "att_toast_" + d["run_id"],
            d["toast_payload"],
            "initial_reason",
        ],
    )
    conn.commit()
    conn.execute(
        "UPDATE public.refund SET refund_reason = 'toast_e2e_update', modified_at = now() WHERE refund_id = %s",
        [d["toast_refund_id"]],
    )
    conn.commit()
    print(json.dumps({"deleted_blk": list(deleted_blk)}))
""",
            {
                "frm_id": frm_id,
                "toast_refund_id": toast_refund_id,
                "toast_payload": toast_payload,
                "run_id": run_id,
            },
        )
        deleted_blk = tuple(mut_result["deleted_blk"])

        # 4a. Wait for Debezium -> Kafka to reconcile all 13 tables with zero diffs.
        rec_out = tmp_path / "reconcile_out"
        rec_file = rec_out / "reconcile.json"
        rec_deadline = time.monotonic() + 180
        rec_result: dict | None = None
        while time.monotonic() < rec_deadline:
            rec = _run_cmd(
                [
                    "uv",
                    "run",
                    "--project",
                    str(CDC_PROJECT),
                    "tohaku-cdc",
                    "reconcile",
                    "--expect",
                    str(expect_path),
                    "--output",
                    str(rec_out),
                ],
                env=cdc_env,
            )
            if rec.returncode == 0 and rec_file.exists():
                candidate = json.loads(rec_file.read_text(encoding="utf-8"))
                tables_res = candidate.get("tables", {})
                if (
                    candidate.get("passed")
                    and len(tables_res) == 13
                    and tables_res["public.fraud_check"]["pg_rows"] == 1
                    and tables_res["public.blocklist"]["ops"].get("d", 0) >= 1
                    and tables_res["public.refund"]["ops"].get("u", 0) >= 1
                ):
                    rec_result = candidate
                    break
            time.sleep(3)
        assert rec_result is not None, (
            "tohaku-cdc reconcile did not converge on all 13 tables within 180s"
        )
        for tbl_name, tbl_res in rec_result["tables"].items():
            assert tbl_res["missing"] == 0, (tbl_name, tbl_res)
            assert tbl_res["extra"] == 0, (tbl_name, tbl_res)
            assert tbl_res["mismatched"] == 0, (tbl_name, tbl_res)

        # 4b. Wait for Iceberg Sink to commit every Kafka event across all 13 raw.* tables.
        expected_raw_counts = {
            full.split(".", 1)[1]: sum(tbl_res["ops"].values())
            for full, tbl_res in rec_result["tables"].items()
        }
        sink_deadline = time.monotonic() + 300
        while time.monotonic() < sink_deadline:
            if "FAILED" in sink.task_states():
                raise RuntimeError(f"Iceberg sink failed:\n{sink.task_trace()}")
            raw_ready = True
            for tbl, target_n in expected_raw_counts.items():
                try:
                    n = trino.query(
                        f"SELECT count(*) FROM {sink.raw_table(tbl)} WHERE op IS NOT NULL"
                    )[0][0]
                except Exception:
                    raw_ready = False
                    break
                if int(n) < target_n:
                    raw_ready = False
                    break
            if raw_ready:
                toast_seen = trino.query(
                    f"SELECT count(*) FROM {sink.raw_table('refund')} "
                    f"WHERE op = 'u' AND after.refund_id = '{toast_refund_id}' "
                    "AND after.refund_reason = 'toast_e2e_update'"
                )[0][0]
                if int(toast_seen) >= 1:
                    break
            time.sleep(4)
        else:
            pytest.fail("Iceberg Sink did not commit all 13 raw tables within 300s")

        # 5. Assert zero include: false columns leaked into any iceberg.<prefix>raw.* table.
        for tbl in SOURCE_TABLES:
            desc_rows = trino.query(f"DESCRIBE {sink.raw_table(tbl)}")
            for col_name, col_type, *_ in desc_rows:
                if col_name in ("after", "before"):
                    struct_cols = _extract_struct_fields(col_type)
                    leaked = struct_cols & excluded_cols[tbl]
                    assert not leaked, f"{tbl}.{col_name} leaked excluded columns: {sorted(leaked)}"

        # 6. Run dbt build across all 13 OLTP events.* and core.stg_* models with threads=1 and ci_guards=true.
        dbt_env = {**os.environ, "TOHAKU_DBT_THREADS": "1"}
        dbt_bin = str(Path(os.sys.executable).parent / "dbt")
        oltp_selectors = [
            *[f"events.{t}" for t in SOURCE_TABLES],
            *[f"core.stg_{t}" for t in SOURCE_TABLES],
        ]
        dbt_proc = _run_cmd(
            [
                dbt_bin,
                "build",
                "--select",
                *oltp_selectors,
                "--indirect-selection=cautious",
                "--project-dir",
                str(DBT_PROJECT),
                "--profiles-dir",
                str(profiles_dir),
                "--no-partial-parse",
                "--target-path",
                str(dbt_target),
                "--log-path",
                str(dbt_target / "logs"),
                "--vars",
                json.dumps({"schema_prefix": lake.prefix, "ci_guards": True}),
            ],
            env=dbt_env,
            cwd=DBT_PROJECT,
        )
        assert dbt_proc.returncode == 0, f"dbt build failed:\n{dbt_proc.stdout}\n{dbt_proc.stderr}"

        # 7a. Verify all 13 events.* and core.stg_* tables exist in Trino.
        events_ns = f"{lake.prefix}events"
        core_ns = f"{lake.prefix}core"
        events_tables = {r[0] for r in trino.query(f"SHOW TABLES FROM iceberg.{events_ns}")}
        core_tables = {r[0] for r in trino.query(f"SHOW TABLES FROM iceberg.{core_ns}")}
        assert set(SOURCE_TABLES).issubset(events_tables)
        assert {f"stg_{t}" for t in SOURCE_TABLES}.issubset(core_tables)

        # 7b. Assert > 0 rows in all 12 simulator tables + 1 row in fraud_check + required anomalies/states.
        for t in SOURCE_TABLES:
            cnt = int(trino.query(f'SELECT count(*) FROM iceberg.{core_ns}."stg_{t}"')[0][0])
            if t == "fraud_check":
                assert cnt == 1
            else:
                assert cnt > 0, f"core.stg_{t} unexpectedly empty"

        assert (
            int(
                trino.query(
                    f"SELECT count(*) FROM iceberg.{core_ns}.\"stg_captures\" WHERE status = 'charged'"
                )[0][0]
            )
            > 0
        )
        refund_statuses = {
            r[0]
            for r in trino.query(
                f'SELECT DISTINCT refund_status FROM iceberg.{core_ns}."stg_refund"'
            )
        }
        assert {"success", "failure"}.issubset(refund_statuses)

        toast_err_len = trino.query(
            f'SELECT length(refund_error_code) FROM iceberg.{core_ns}."stg_refund" '
            f"WHERE refund_id = '{toast_refund_id}' AND refund_reason = 'toast_e2e_update'"
        )
        assert toast_err_len == [(16000,)], f"TOAST failure or mismatch: {toast_err_len}"

        dispute_stages = {
            r[0]
            for r in trino.query(
                f'SELECT DISTINCT dispute_stage FROM iceberg.{core_ns}."stg_dispute"'
            )
        }
        dispute_statuses = {
            r[0]
            for r in trino.query(
                f'SELECT DISTINCT dispute_status FROM iceberg.{core_ns}."stg_dispute"'
            )
        }
        assert {"pre_dispute", "dispute"}.issubset(dispute_stages)
        assert {
            "dispute_won",
            "dispute_lost",
            "dispute_cancelled",
            "dispute_expired",
            "dispute_accepted",
        }.issubset(dispute_statuses)

        attempt_statuses = {
            r[0]
            for r in trino.query(
                f'SELECT DISTINCT status FROM iceberg.{core_ns}."stg_payment_attempt"'
            )
        }
        assert {"router_declined", "integrity_failure"}.issubset(attempt_statuses)

        rollback_count = int(
            trino.query(
                f'SELECT count(*) FROM iceberg.{core_ns}."stg_payment_intent" '
                "WHERE status = 'requires_capture' AND amount_captured > 0"
            )[0][0]
        )
        assert rollback_count > 0

        stats = json.loads((answers_dir / "expected_stats.json").read_text(encoding="utf-8"))
        assert stats["double_charges"] > 0
        assert stats["blocklist_added"] > 0

        # 7c. Reconstruct core.stg_blocklist current state and verify 1-to-1 match with public.blocklist.
        lake_blk_rows = trino.query(
            f"""
            WITH ranked AS (
                SELECT
                    merchant_id,
                    fingerprint_id,
                    profile_id,
                    is_deleted,
                    row_number() OVER (
                        PARTITION BY merchant_id, fingerprint_id, profile_id
                        ORDER BY source_lsn DESC, kafka_offset DESC
                    ) AS rn
                FROM iceberg.{core_ns}."stg_blocklist"
            )
            SELECT merchant_id, fingerprint_id, profile_id
            FROM ranked
            WHERE rn = 1 AND NOT is_deleted
            """
        )
        pg_blk_list = _pg_python(
            dsn,
            "import json, sys, psycopg; d=json.load(sys.stdin); "
            "c=psycopg.connect(d['dsn']); "
            "print(json.dumps([list(r) for r in c.execute('SELECT merchant_id, fingerprint_id, profile_id FROM public.blocklist').fetchall()]))",
        )
        pg_blk_rows = [tuple(r) for r in pg_blk_list]

        assert len(lake_blk_rows) == len(pg_blk_rows)
        assert set(lake_blk_rows) == set(pg_blk_rows)
        assert deleted_blk not in set(lake_blk_rows)
    finally:
        try:
            httpx.delete(
                f"{SETTINGS.connect_url.rstrip('/')}/connectors/{debezium_name}", timeout=30
            )
        except httpx.HTTPError:
            pass
        sink.delete()
        table_list = ", ".join(f'public."{t}"' for t in SOURCE_TABLES)
        _pg_python(
            dsn,
            f"""
import json, sys, time, psycopg
d = json.load(sys.stdin)
with psycopg.connect(d["dsn"]) as conn:
    for _ in range(10):
        row = conn.execute("SELECT active FROM pg_replication_slots WHERE slot_name = %s", [d["slot"]]).fetchone()
        if row is None:
            break
        if not row[0]:
            conn.execute("SELECT pg_drop_replication_slot(%s)", [d["slot"]])
            break
        time.sleep(1)
    conn.execute(f'DROP PUBLICATION IF EXISTS "{{d["pub"]}}"')
    conn.execute('TRUNCATE {table_list}')
    conn.commit()
""",
            {"slot": slot_name, "pub": pub_name},
        )
        lake.drop_namespaces()
        _delete_topics(SETTINGS.kafka_bootstrap, cdc_topics)
        for topic in cdc_topics:
            for suffix in ("-key", "-value", ".Value"):
                delete_subject(f"{topic}{suffix}", SETTINGS.registry_url)
