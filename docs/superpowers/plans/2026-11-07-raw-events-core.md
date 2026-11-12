# raw → events → core Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Tổ chức lại lớp ingest thành `raw` (envelope bất biến, vĩnh viễn) → `events` (flatten, ép kiểu, còn bản trùng, nạp theo snapshot Iceberg) → `core.stg_<bảng>` (khử trùng kỹ thuật), bỏ các cơ chế bù cho `_raw` 3 ngày, và dựng lại stack từ đầu.

**Architecture:** Sink ghi `raw.<bảng>`; dbt-trino nạp `events.<bảng>` bằng cách đọc `table_changes` của `raw` theo mốc snapshot (cách D, spec §4.2); `core.stg_<bảng>` là view khử trùng `(pk kép, source_lsn)`. Dagster có một asset dbt không partition, một job bảo trì, các check mới. Test chạy trên stack dùng chung, cô lập theo `run_id` với ba namespace.

**Tech Stack:** Kafka Connect + Iceberg sink 1.9.2, Lakekeeper v0.14.2, Trino 484, dbt-core 1.12.6 + dbt-trino 1.11.0, Dagster 1.13.28 + dagster-dbt 0.29.28, Python 3.12 + uv, pytest, bash.

**Spec:** `docs/superpowers/specs/2026-11-07-bronze-raw-redesign-design.md` (nền: `docs/decisions/006` và `009` thay một phần; spec cũ `2026-11-06-bronze-iceberg-ingest-design.md` cho phần không bị §2 thay). Plan cũ `2026-11-06-bronze-iceberg-ingest.md` đã thực hiện xong, không sửa.

## Execution Setup

- Làm trên branch mới `refactor/raw-events-core` tách từ `feat/bronze-iceberg-ingest`, worktree riêng (`superpowers:using-git-worktrees`). Trước đó người yêu cầu commit spec, plan và `006` lên `feat/bronze-iceberg-ingest` (đang chưa commit). Khi xong, merge vào `feat/bronze-iceberg-ingest` trước khi review PR #4; **không push khi chưa được yêu cầu**.
- Chạy lệnh Python từ gốc repo: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit -q`. Stack lake phải đang chạy cho test tích hợp.

## Global Constraints

- Comment, docstring, identifier tiếng Anh; tài liệu và README tiếng Việt. Commit **không** có `Co-Authored-By` hay attribution AI (AGENTS.md thắng nhắc nhở harness). Chỉ remote `customer`. Không reset/clean/stash.
- Tên lớp: schema `raw`, `events`, `core` (`marts`, `dq`, `ml` sau). Bảng không hậu tố: `raw.payment_intent`, `events.payment_intent`, `core.stg_payment_intent`. Cột: `kafka_ts` (thay `received_at`), `source_ts` (thay `source_ts_ms`), `raw_snapshot_id`, `raw_committed_at`, `events_loaded_at` (thay `loaded_at`). Giữ `kafka_offset`, `source_lsn`, `source_txid`, `source_snapshot`, `op`, `is_deleted`.
- `raw` vĩnh viễn: **không có `DELETE`** trên `raw`. Snapshot của `raw` và `events` giữ 7 ngày (`history.expire.max-snapshot-age-ms` = 604800000; `retention_threshold => '7d'`); không dùng `SET SESSION iceberg.expire_snapshots_min_retention`.
- Test cô lập theo `run_id` (`^[a-z0-9]{6,16}$`): topic `tohaku.oltp.<run_id>.public.<bảng>`, namespace `test_<run_id>_raw|_events|_core`, connector `tohaku-iceberg-test-<run_id>`, control topic `tohaku-iceberg-control-test-<run_id>`, biến dbt `schema_prefix=test_<run_id>_`. Chỉ dọn tài nguyên mang `run_id` của mình; không đụng `raw`, `events`, `core`, connector `tohaku-iceberg-cdc`, bucket `tohaku-landing`.
- Phiên bản ghim không đổi: Trino 484, sink 1.9.2, Lakekeeper v0.14.2. Secret chỉ trong `.secrets/`, không literal trong repo. Không dữ liệu thẻ hay cá nhân thật; fixture sinh từ Avro đã export.
- Sink: `read_committed`, `errors.tolerance=none`, `topics` liệt kê rõ, không `DebeziumTransform`, không `upsert`/`cdc` mode, `transforms.kafkameta.nested=true`.
- Một run dbt tại một thời điểm: pool `dbt_lake` (limit 1) và tag `tohaku/dbt-lake` (limit 1) trong `dagster.yaml`.

## Review Focus

1. **Sink commit muộn** (event có `kafka_ts` cũ 3 giờ commit sau khi dbt đã chạy): vẫn phải vào `events` ở lần chạy sau. Test IC-18 (Task 2).
2. **Chạy dbt khi `raw` không có snapshot mới**: thêm 0 dòng, không lỗi. Test IC-19 (Task 2).
3. **Snapshot mốc bị expire**: lỗi rõ ràng, `events_watermark_valid` đỏ trước đó, `--full-refresh` khôi phục. Test IC-20 (Task 2, Task 4).
4. **Cột nullable mới ở nguồn, chưa có event nào mang `before`**: flatten không lỗi `INVALID_COLUMN_REFERENCE`. Test IC-21 (Task 2).
5. **Delete file trong `raw`**: `table_changes` không hỗ trợ; check phải đỏ. Test IC-23 (Task 4).

---

### Task 1: Namespace `raw`/`events`/`core`, sink đích mới, fixture test

**Files:**
- Modify: `infra/services/lakekeeper/bootstrap.sh`, `infra/services/lake/smoke.sh`, `docker-compose.yml` (comment + biến Dagster nếu có tên cũ), `infra/services/lakekeeper/README.md`, `infra/services/trino/README.md`
- Modify: `pipelines/ingestion/iceberg-sink/connectors/cdc-oltp.json`, `scripts/render.sh`, `scripts/replay.sh` (comment), `README.md`
- Modify: `pipelines/orchestration/dagster/tests/support/lake.py`, `tests/support/sink.py`, `tests/support/producer.py` (docstring `received_at`)
- Test: `tests/unit/test_sink_template.py`, `tests/integration/test_sink.py`

**Interfaces:**
- Produces: `bootstrap.sh` mặc định tạo namespace `raw`, `events`, `core` (idempotent; `--namespace <name>` tạo thêm). `smoke.sh` thoát 0 khi `SHOW SCHEMAS FROM iceberg` có đủ ba.
- Produces: `render.sh [topic-prefix] [raw-namespace] [suffix] [control-topic]`, mặc định namespace `raw`; template dùng `{{NAMESPACE}}.payment_intent` và `{{NAMESPACE}}.payment_attempt`; SMT `transforms.received.timestamp.field` = `kafka_ts`; `iceberg.tables.default-partition-by` = `days(kafka_ts)`; `auto-create-props.history.expire.max-snapshot-age-ms` = `604800000`.
- Produces: `LakeFixture(run_id)` có `prefix -> str` (`test_<run_id>_`), `namespaces -> tuple[str, str, str]` (`raw`, `events`, `core` kèm prefix), `raw_namespace -> str`; `create_namespaces()` và `drop_namespaces()` (purge mọi bảng và view rồi namespace). Thay `create_namespace`/`drop_namespace`/`namespace`.

- [ ] **Step 1: Sửa test đơn vị trước.** `test_sink_template.py`: bảng đích `<ns>.payment_intent` và `<ns>.payment_attempt`, route-regex theo tên mới, `transforms.received.timestamp.field == "kafka_ts"`, `default-partition-by == "days(kafka_ts)"`, snapshot age `604800000`, `test_defaults_are_the_production_names` kỳ vọng namespace `raw`. Chạy: `pytest tests/unit/test_sink_template.py -q`, thấy FAIL.
- [ ] **Step 2: Sửa template và `render.sh`** theo Interfaces. Chạy lại bước 1, thấy PASS.
- [ ] **Step 3: Sửa `LakeFixture`** theo Interfaces; viết test đơn vị `test_namespaces_are_prefixed_per_run` (không cần stack) trong `tests/unit/test_lake_fixture.py` kiểm `namespaces == (f"test_{rid}_raw", f"test_{rid}_events", f"test_{rid}_core")`.
- [ ] **Step 4: Sửa `bootstrap.sh`, `smoke.sh`, README.** `smoke.sh` thất bại nếu thiếu một trong ba schema.
- [ ] **Step 5: Sửa `tests/integration/test_sink.py`**: bảng `<ns>.payment_intent`, cột `kafka_ts`, partition `kafka_ts_day`; IC-01..03, 05, 13, 15 giữ ý nghĩa. `test_fixture_registry.py::test_lake_namespace_is_created_and_dropped` gọi `create_namespaces`/`drop_namespaces` và kiểm cả ba biến mất.
- [ ] **Step 6: Chạy** `pytest tests/unit -q` (xanh) rồi `pytest tests/integration/test_sink.py tests/integration/test_fixture_registry.py -q` (xanh; mất ~7 phút).
- [ ] **Step 7: Commit** `lake: namespace raw/events/core, sink ghi raw.<bảng>, cột kafka_ts`.

### Task 2: dbt `events` — nạp theo snapshot (D), flatten chịu cột mới

**Files:**
- Modify: `pipelines/transform/dbt/dbt_project.yml`, `macros/cdc_flatten.sql`, `macros/generate_schema_name.sql`, `models/bronze/schema.yml` (chuyển thành `models/events/schema.yml`), hai model (chuyển `models/bronze/cdc_payment_intent.sql`, `cdc_payment_attempt.sql` thành `models/events/payment_intent.sql`, `payment_attempt.sql`), `type_maps/*.yml` (sinh lại), `README.md`, `profiles.yml.example`
- Delete: `macros/insert_only.sql`
- Modify: `pipelines/orchestration/dagster/scripts/gen-type-map.py` (`SOURCE_NAME = "raw"`, bảng nguồn tên `<bảng>`, schema `{{ var('schema_prefix', '') }}raw`)
- Test: `tests/unit/test_cdc_flatten_render.py`, `tests/unit/test_type_map.py`, `tests/integration/test_dbt_bronze.py` (đổi tên thành `tests/integration/test_dbt_events.py`)

**Interfaces:**
- Produces (dbt): biến `schema_prefix` (mặc định rỗng). `generate_schema_name(custom, node)` trả `var('schema_prefix','') ~ custom`. Model đặt `+schema: events`. Source `raw` trỏ schema `{{ var('schema_prefix','') }}raw`, bảng `payment_intent`, `payment_attempt`, với `meta.type_map` như cũ. Bỏ biến `schema`, `received_window_*`, `allow_full_refresh`; bỏ `full_refresh: false`; `on_schema_change: append_new_columns` giữ.
- Produces: `cdc_flatten(raw_relation, type_map, from_sql=none, snapshot_columns=none)` trả SELECT: cột type map, `op`, `is_deleted`, `source_lsn`, `source_ts` (`timestamp(6)` UTC), `source_txid`, `source_snapshot`, `kafka_offset`, `kafka_ts`, `raw_snapshot_id`, `raw_committed_at`, `events_loaded_at`. Không dedup, không `pk_columns`.
- Produces: `events_load(raw_relation, type_map)`: thân model, cài thuật toán D (spec §4.2). `cdc_before_fields(raw_relation) -> list[str]`: tên field của struct `before` hiện có trong `raw` (từ `SHOW COLUMNS`, parse kiểu `row(...)`), và `cdc_column_expr(column, before_fields)` đọc `before."<cột>"` chỉ khi cột có trong `before_fields`, ngược lại `NULL`.
- Consumes: Task 1 (`raw.<bảng>` có cột `kafka_ts`, `_kafka.offset`, `source.*`).

Thuật toán D (cần cho Step 3, không suy ra được từ chữ ký):

```
end   = SELECT snapshot_id, committed_at FROM raw."<bảng>$snapshots" ORDER BY committed_at DESC LIMIT 1
first run or --full-refresh: FROM raw.<bảng>, snapshot_columns = end.id, end.committed_at
incremental: start = SELECT raw_snapshot_id FROM {{ this }} ORDER BY raw_committed_at DESC LIMIT 1
  if start not in raw."<bảng>$snapshots": raise_compiler_error with the text "run: dbt run --full-refresh"
  if start == end.id: SELECT ... WHERE false   -- zero rows
  else FROM TABLE(iceberg.system.table_changes(schema_name => ..., table_name => ...,
         start_snapshot_id => start, end_snapshot_id => end.id)),
       raw_snapshot_id = _change_version_id,
       raw_committed_at = CAST(_change_timestamp AS timestamp(6) with time zone)
```

- [ ] **Step 1: Test đơn vị render** (`test_cdc_flatten_render.py`, viết lại): `test_no_dedup_and_no_not_exists`, `test_first_run_reads_whole_raw_with_end_snapshot`, `test_incremental_reads_table_changes_between_snapshots`, `test_no_new_snapshot_selects_zero_rows`, `test_unknown_start_snapshot_fails_with_full_refresh_hint`, `test_before_column_missing_from_struct_is_null`, `test_delete_rows_read_before_present_columns`, giữ `test_type_casts_are_applied`, `test_time_column_is_cast_to_time6`, `test_timestamp_and_plain_columns`. Xóa các test `window`, `not_exists`, `dedup_partition`, `refuse_full_refresh`. Chạy, thấy FAIL.
- [ ] **Step 2: Sinh lại type map** bằng `gen-type-map.py` cho hai bảng; sửa `test_type_map.py` (`test_raw_table_name_follows_the_record_namespace` → tên nguồn là tên bảng). Chạy test này, PASS.
- [ ] **Step 3: Viết macro** theo Interfaces; đổi model, `dbt_project.yml`, `generate_schema_name.sql`; xóa `insert_only.sql`. `dbt parse` xong không lỗi (`dbt parse --profiles-dir pipelines/orchestration/dagster/dbt_profiles` trong `pipelines/transform/dbt`). Chạy lại Step 1, PASS.
- [ ] **Step 4: Test tích hợp** `test_dbt_events.py` (dựng từ `test_dbt_bronze.py`, namespace theo `schema_prefix`): giữ `test_ic04_flatten`, `test_delete_row_uses_before`, `test_same_id_different_merchant_both_kept`, `test_ic10_column_policy_respected`; `test_ic08_full_refresh_equals_incremental` (bỏ var khóa); thêm `test_ic16_fix_type_map_and_full_refresh` (đặt sai một kiểu, build, sửa, `--full-refresh`, so với `raw`), `test_ic18_late_commit_loaded` (dừng sink bằng helper `tests/support/sink.py`, sinh event rồi chạy dbt, cho sink commit event có `kafka_ts` cũ 3 giờ, chạy dbt lần nữa; so đa tập `(pk, source_lsn)` của `events` với `raw`: bằng nhau), `test_ic19_no_new_snapshot_adds_nothing` (hai lần chạy liên tiếp), `test_ic20_expired_watermark_fails_loudly` (expire snapshot của `raw` bằng `expire_sql`; chạy dbt, assert lỗi chứa `--full-refresh`; chạy `--full-refresh`, assert đủ dòng), `test_ic21_new_nullable_column_without_before` (sinh event có cột mới ở `after`, `before` null, sinh lại type map, chạy dbt; không lỗi; sau đó event update có `before` thì cột có giá trị).
- [ ] **Step 5: Chạy** `pytest tests/unit -q` rồi `pytest tests/integration/test_dbt_events.py -q`. Expected: xanh.
- [ ] **Step 6: Commit** `dbt: events nạp theo snapshot của raw, bỏ insert_only, flatten chịu cột mới`.

### Task 3: dbt `core.stg_<bảng>` — khử trùng kỹ thuật

**Files:**
- Create: `pipelines/transform/dbt/macros/cdc_dedup.sql`, `models/core/stg_payment_intent.sql`, `models/core/stg_payment_attempt.sql`, `models/core/schema.yml`
- Modify: `pipelines/transform/dbt/dbt_project.yml` (`core`: `+schema: core`, `+materialized: view`)
- Test: `tests/unit/test_cdc_dedup_render.py`, `tests/integration/test_dbt_events.py` (thêm)

**Interfaces:**
- Produces: `cdc_dedup(events_relation, pk_columns)` trả SELECT toàn bộ cột của `events` khi `row_number() OVER (PARTITION BY <pk_columns>, source_lsn ORDER BY kafka_ts, kafka_offset) = 1`. Model: `stg_payment_intent` (pk `payment_id, merchant_id`), `stg_payment_attempt` (pk `attempt_id, merchant_id`), `ref('payment_intent')` / `ref('payment_attempt')`.
- Consumes: Task 2 (`events.<bảng>`).

- [ ] **Step 1: Test đơn vị** `test_dedup_partitions_by_both_pk_columns_and_lsn`, `test_dedup_orders_by_kafka_ts_then_offset`. Chạy, FAIL.
- [ ] **Step 2: Viết macro, hai model, `schema.yml`** (test `unique` trên `pk | pk | source_lsn`, `not_null` trên pk và `source_lsn`). Chạy Step 1, PASS.
- [ ] **Step 3: Test tích hợp** `test_ic06_duplicates_kept_in_events_collapsed_in_stg` (sinh lại cùng 50 event: `raw` 150, `events` 150, `stg_` 100).
- [ ] **Step 4: Chạy** unit rồi `pytest tests/integration/test_dbt_events.py -k ic06 -q`. Expected: xanh.
- [ ] **Step 5: Commit** `dbt: core.stg_<bảng> khử trùng (pk, source_lsn)`.

### Task 4: Dagster — asset, lịch, bảo trì, check

**Files:**
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/{assets_dbt,checks,maintenance,definitions,resources,settings}.py`, `dagster.yaml`, `Dockerfile` (nếu có tên cũ), `docker-compose.yml` (comment về tag/pool), `README.md`
- Test: `tests/unit/test_maintenance_sql.py`, `tests/unit/test_checks_sql.py`; thay `tests/unit/test_dbt_partitions.py` bằng `tests/unit/test_dbt_schedule.py`; `tests/integration/test_dagster_lake.py`

**Interfaces:**
- `LakeResource`: thay `schema_name` bằng `schema_prefix: str = ""`; `namespace(layer: str) -> str` trả `f"{schema_prefix}{layer}"`. `from_settings(settings=None, schema_prefix="")`.
- `maintenance.py`: `qualified(layer: str, table: str, prefix: str = "") -> str` trả `iceberg.<prefix><layer>."<table>"`; `optimize_sql(layer, table, before_day, prefix="")` (`raw`: `WHERE kafka_ts < TIMESTAMP '... UTC'`; `events`: `WHERE source_ts < TIMESTAMP 'YYYY-MM-DD 00:00:00'`); `expire_sql(layer, table, retention, prefix="") -> list[str]` chỉ hai câu `expire_snapshots` và `remove_orphan_files` (không `SET SESSION`); `SNAPSHOT_RETENTION = "7d"`. Job `maintenance` (một op): optimize partition trước hôm nay của `raw` và `events`, rồi expire. Xóa: `raw_retention_sql`, `raw_retention_cutoff`, `newest_doomed_sql`, `unloaded_raw_sql`, `check_raw_retention`, `RawRetentionBlocked`, `RAW_ROW_RETENTION_DAYS`, `ExpireConfig` các trường liên quan, job `optimize_raw`, `optimize_bronze`, `expire`.
- `assets_dbt.py`: asset `lake_dbt` (không partition, `select="events core"`), khóa `events/<bảng>` và `core/stg_<bảng>`, source `raw/<bảng>`; `lake_dbt_job` mang tag `tohaku/dbt-lake`; lịch `lake_dbt_schedule` `*/10 * * * *` bỏ qua khi còn run trong `_IN_FLIGHT` (hàm `evaluate_lake_schedule(instance) -> RunRequest | SkipReason`); pool `dbt_lake`. Bỏ `DAILY`, `dbt_vars` theo cửa sổ, `schedule_partition_keys`, `SCHEDULE_DAYS`, `BackfillPolicy`. `dbt_vars(schema_prefix) -> dict` trả `{"schema_prefix": ...}`.
- `checks.py` (SQL builder thuần, nhận `prefix`): `no_duplicate_key_sql(source, prefix="")` trên `core.stg_<bảng>`; `delete_has_payload_sql` trên `events`; `raw_to_events_lag_sql(source, prefix="")` trả `(committed_at snapshot mới nhất của raw, max(raw_committed_at) của events)`, ngưỡng 20 phút; `events_watermark_valid_sql(source, prefix="")` trả `(max raw_snapshot_id theo raw_committed_at trong events, số dòng của "<bảng>$snapshots" khớp id đó)`; `raw_has_no_delete_files_sql(source, prefix="")` đếm dòng `"<bảng>$files"` có `content <> 0`; `duplicate_rate_sql(source, prefix="")` trả `(count events, count stg_)` (check chỉ cảnh báo `AssetCheckSeverity.WARN`). Giữ `sink_lag` và các hàm thuần của nó, đọc offset từ `raw` và `events`. `ALL_CHECKS = [no_duplicate_key, delete_has_payload, raw_to_events_lag, events_watermark_valid, raw_has_no_delete_files, duplicate_rate, sink_lag]`. Xóa `raw_unloaded`, `raw_to_bronze_lag`.
- Consumes: Task 1 (namespace), Task 2 (cột `raw_snapshot_id`, `raw_committed_at`), Task 3 (`core.stg_<bảng>`).

- [ ] **Step 1: Test đơn vị trước.** `test_maintenance_sql.py`: `test_optimize_raw_filters_on_kafka_ts`, `test_optimize_events_filters_on_source_ts`, `test_expire_has_no_session_override`, `test_names_use_layer_and_prefix`, giữ `test_table_names_are_validated`, `test_retention_values_are_validated`; xóa mọi test `raw_retention`, `guard`, `unmerged`. `test_checks_sql.py`: mỗi builder một test (bảng, schema và prefix đúng; `events_watermark_valid_sql` nhắc `$snapshots`; `raw_has_no_delete_files_sql` có `content <> 0`), `test_all_checks_registered` đúng bảy tên, giữ các test `sink_lag`. `test_dbt_schedule.py`: `test_schedule_requests_a_run_when_idle`, `test_schedule_skips_while_a_run_is_in_flight`, `test_job_runs_carry_the_concurrency_tag`, `test_instance_config_queues_runs_and_limits_the_tag_and_pool_to_one` (đọc `dagster.yaml`). Chạy, thấy FAIL.
- [ ] **Step 2: Sửa code theo Interfaces**, cập nhật `dagster.yaml` (tag `tohaku/dbt-lake`, pool `dbt_lake`, limit 1), `definitions.py` (một asset, một job nạp, một job bảo trì, hai lịch: `lake_dbt_schedule` và `maintenance_schedule` `0 3 * * *`; docstring đếm lại). Chạy Step 1, PASS.
- [ ] **Step 3: Test tích hợp** `test_dagster_lake.py` (namespace theo `schema_prefix`): giữ `test_ic07_restart_no_loss`, `test_ic09_optimize_and_expire` (một job `maintenance`, số file giảm, số dòng không đổi, `events` còn một snapshot sau expire), `test_ic09_multipart_large_file`, `test_ic12_lakekeeper_restart`, `test_ic14_replay` (kỳ vọng mới: `events` có thêm bản trùng, `stg_` không đổi); `test_ic17_duplicate_rate` (sinh bản trùng đã biết: `duplicate_rate_sql` trả đúng số `events` và `stg_`, check cảnh báo nhưng không fail); `test_ic11_checks` (bảy check đạt trên dữ liệu sạch; `no_duplicate_key_sql` trỏ vào bảng test có dòng trùng thì đỏ); `test_ic20_watermark_check_goes_red_before_expiry_breaks_dbt`; `test_ic22_poison_pill_recovery` (đổi kiểu cột thành string không phải số trên subject test đã nới, sink FAILED, `replay.sh` qua offset hỏng, sink chạy, số bản ghi thiếu bằng số bản ghi hỏng); `test_ic23_delete_file_turns_check_red` (`DELETE` một dòng ở bảng `raw` test, check đỏ). Xóa `test_late_commit_not_dropped` (đã thay bằng IC-18 ở Task 2) và `test_raw_retention_blocked_when_dbt_stale`.
- [ ] **Step 4: Chạy** `pytest tests/unit -q` rồi `TOHAKU_ALLOW_DISRUPTIVE_TESTS=1 pytest tests/integration/test_dagster_lake.py -q` (mất ~12 phút; chỉ bật biến khi chấp nhận ngắt Connect và Lakekeeper, xem README). Expected: xanh.
- [ ] **Step 5: Commit** `dagster: một asset dbt, một job bảo trì, check cho raw/events/core`.

### Task 5: Dựng lại stack, runbook, tài liệu, monitoring

**Files:**
- Modify: `README.md`, `infra/README.md`, `pipelines/README.md`, `pipelines/ingestion/iceberg-sink/README.md` (thêm runbook "sink FAILED do bản ghi hỏng" và "dựng lại từ đầu"), `pipelines/transform/dbt/README.md`, `pipelines/orchestration/dagster/README.md`, `infra/monitoring/grafana/dashboards/lake.json` (tiêu đề và truy vấn nếu có tên cũ), `infra/monitoring/prometheus/alerts.yml` (comment), `.github/workflows/lake.yml` (comment)
- Kết quả ghi vào phần "Findings khi xây" của spec `2026-11-07-bronze-raw-redesign-design.md` (thêm mục mới ở cuối)

**Interfaces:**
- Runbook dựng lại (spec §14), mỗi lệnh đã chạy thật trước khi ghi README: xóa connector `tohaku-iceberg-cdc` (`DELETE /connectors/...`), xóa consumer group `connect-tohaku-iceberg-cdc` và control topic `tohaku-iceberg-control`, xóa namespace `bronze` (purge) qua Lakekeeper, `bootstrap.sh` (tạo ba namespace), `register.sh`, chờ commit đầu, `dbt run`, `dbt build`.

- [ ] **Step 1: Chạy runbook dựng lại** trên stack dùng chung (dữ liệu giả, đã xác nhận được dựng lại): ghi từng lệnh và kết quả vào scratchpad. Sau khi xong, `smoke.sh` thoát 0; `SHOW TABLES FROM iceberg.raw`, `iceberg.events`, `iceberg.core` đúng bảng; `bronze` không còn.
- [ ] **Step 2: Chạy toàn bộ** unit và hai tập tích hợp (`test_sink.py`, `test_dbt_events.py`, `test_dagster_lake.py`, `test_fixture_registry.py`), `dbt parse`, `ruff check` và `ruff format --check`, `promtool` cho alerts nếu có (`alerts.test.yml`). Expected: xanh.
- [ ] **Step 3: Viết README và runbook**; sửa mọi nơi còn tên `bronze`, `cdc_<bảng>_raw`, `received_at`, `loaded_at`, `source_ts_ms` (`git grep -n -E "bronze|_raw\b|received_at|source_ts_ms|insert_only|raw_unloaded" -- . ':!docs/superpowers/specs/2026-11-06*' ':!docs/superpowers/plans/2026-11-06*' ':!docs/decisions'` chỉ còn các chỗ giải thích đối chiếu).
- [ ] **Step 4: Ghi "Findings khi xây"** vào spec mới (điểm lệch so với chữ spec, kết quả IC mới, thời gian chạy).
- [ ] **Step 5: Commit** `docs: README, runbook dựng lại và monitoring theo raw/events/core`.

### Task 6: Spike S3 — đo chạy lại `core.stg_<bảng>` từ `raw`

**Files:**
- Create (bỏ đi, không commit): script đo trong scratchpad
- Modify: `docs/superpowers/specs/2026-11-07-bronze-raw-redesign-design.md` (§8 kết quả S3), `pipelines/transform/dbt/dbt_project.yml` (`core` đổi `view` thành `table` nếu cần)

- [ ] **Step 1: Sinh khối lượng lớn** vào namespace test bằng producer test (hàng trăm nghìn tới vài triệu dòng, hai bảng); ghi số dòng và kích thước `raw`.
- [ ] **Step 2: Đo** thời gian `dbt run --full-refresh` của `events`, thời gian `SELECT count(*)` qua `core.stg_<bảng>` (view), và so với `stg_` dạng `table`; thử một giá trị không ép kiểu được (ghi hành vi lỗi và cách phát hiện).
- [ ] **Step 3: Quyết định** `view` hay `table`, ghi số liệu vào §8 của spec; nếu đổi sang `table`, sửa `dbt_project.yml` và chạy lại `pytest tests/integration/test_dbt_events.py -q`.
- [ ] **Step 4: Commit** `dbt: ghi kết quả S3 và dạng materialization của core.stg_`.
