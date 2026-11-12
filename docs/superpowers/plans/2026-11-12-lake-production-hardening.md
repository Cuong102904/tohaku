# Gia cố lát lake theo chuẩn production: plan triển khai

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Đóng các lỗ hổng production của lát `raw → events → core` mà đợt rà soát 2026-11-12 tìm ra, theo thứ tự A → E của spec.

**Architecture:** Sửa tại chỗ trên các module hiện có: `maintenance.py`, `checks.py`, `assets_dbt.py` (Dagster), `events_load.sql` và `cdc_flatten.sql` (dbt), các script sink. Thêm 3 module Python nhỏ (`metrics.py`, `schema_contract.py`, `quarantine.py`), một service Postgres cho Dagster, tách Dagster thành 3 service, thêm 1 exporter và 1 workflow CI.

**Tech Stack:** Python 3.12, Dagster 1.13.28 (+ `dagster-postgres==0.29.28`, cùng đợt phát hành), dbt-trino 1.11.0, Trino 484, Iceberg Kafka Connect sink, Kafka 4.1.1, Prometheus (promtool), GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-11-12-lake-production-hardening-design.md` (đọc kèm `2026-11-07-bronze-raw-redesign-design.md`).

## Global Constraints

- Branch `fix/lake-production-hardening` (worktree `.claude/worktrees/lake-hardening`), tách từ `refactor/raw-events-core`. Không đụng remote `origin`; không push khi chưa được yêu cầu.
- Commit message tiếng Việt theo kiểu các commit hiện có (`<phạm vi>: <mô tả>`), **không** có dòng `Co-Authored-By` hay attribution AI.
- Comment, docstring, tên trong code bằng tiếng Anh; tài liệu `docs/`, README bằng tiếng Việt.
- Thứ tự phần: A → B → C → D → E. Nếu Task 1 (IC-24) đỏ: dừng phần A, báo người yêu cầu, làm tiếp B → E.
- Ngưỡng expire `raw`: `retention_hours = min(720, max(168, ceil(now - watermark_committed_at) + 1))`; `events` và `remove_orphan_files` giữ `7d`.
- `run_monitoring`: `start_timeout_seconds: 180`, `cancel_timeout_seconds: 180`, `poll_interval_seconds: 60`. `dagster/max_runtime`: `lake_dbt_job` 1800, `maintenance` 10800. `maintenance` có `dagster/max_retries: 2`; `lake_dbt_job` không retry.
- Trino `query_max_run_time`: dbt `30m`, `trino.py` mặc định `30m`, bảo trì `2h`.
- Bảo trì **không** dùng pool `dbt_lake`.
- `previous-versions-max`: `2016`; giữ `delete-after-commit`.
- Connect: `config.providers.file.param.allowed.paths=/run/secrets`.
- Quarantine local: `.data/lake/quarantine/<topic>/<partition>-<offset>.*`.
- Ngưỡng alert: `LakeDbtStale` 30 phút (critical), `LakeMaintenanceStale` 26 giờ (warning), `LakeCheckFailed` ERROR đỏ 15 phút (critical), `LakeRawRetentionExtended` > 168 giờ trong 24 giờ (warning), `LakeDagsterExporterDown` 10 phút (warning), `LakeCatalogBackupStale` > 26 giờ (warning).
- Mọi thiết lập chỉ dành cho local/CI ghi rõ ngay tại file: là gì, vì sao, môi trường thật làm gì.
- Lệnh test chạy từ `pipelines/orchestration/dagster`: unit `uv run pytest tests/unit -q`; tích hợp cần stack `docker compose --profile lake up -d` (README module).

## Review Focus

1. **Bảng `events` rỗng nhưng `raw` có dữ liệu khi bảo trì chạy** (bảng mới, sau `--full-refresh` lỗi giữa chừng): phải dùng 168 giờ, không lỗi, không bỏ qua expire. Test ở Task 2 (`test_raw_retention_hours_without_watermark`).
2. **Watermark nằm trong tương lai so với đồng hồ của Dagster** (lệch đồng hồ giữa Trino và container): tuổi âm phải ra 168 giờ, không ra số âm hay lỗi. Test ở Task 2 (`test_raw_retention_hours_clock_skew`).
3. **Exporter khởi động khi chưa có run nào** (stack mới): không phơi `last_success` = 0 làm alert stale bắn ngay sai nghĩa. Phơi metric chỉ khi có dữ liệu; alert dùng `absent()` có `for` riêng. Test ở Task 7 (`test_collect_without_runs`) và ca trong `alerts.test.yml`.
4. **Cột mới xuất hiện trong `after` nhưng chưa trong `before`** (sink thêm field vào `before` muộn, spec 2026-11-07): check hợp đồng không được báo ERROR "mất cột" cho `before`. Test ở Task 14 (`test_compare_before_lags_after`).
5. **`replay.sh` gọi khi connector đang FAILED** (đúng ca poison pill): đọc offset hiện tại vẫn phải được, guard nhảy tới không chặn offset hỏng + 1. Test ở Task 11 (IC-22 đổi).

---

## Phần A: watermark và snapshot

### Task 1: IC-24, `table_changes` qua snapshot `replace` rồi có dữ liệu mới (cổng của phần A)

**Files:**
- Modify: `pipelines/orchestration/dagster/tests/integration/test_dagster_lake.py` (thêm test sau `test_ic09_optimize_and_expire`)

**Interfaces:**
- Consumes: `emit_intents`, `materialize_lake`, `maintenance`, `world.count`, `world.raw`, `world.events` có sẵn trong file.
- Produces: không.

- [ ] **Step 1: Viết test `test_ic24_new_data_after_compaction_loads_incrementally`**: phát 3 lô intent, mỗi lô chờ sink commit rồi `materialize_lake`; chạy `maintenance` với `before_day` = ngày mai (như IC-09); phát thêm 7 intent với id mới, chờ commit; `materialize_lake`. Khẳng định: `count(events.payment_intent) == count(raw.payment_intent)`; số `payment_id` khác nhau của 7 id mới trong `events` bằng 7, mỗi id đúng 1 dòng; `raw_snapshot_id` mới nhất của `events` khác watermark trước bước phát thêm.
- [ ] **Step 2: Chạy** `uv run pytest tests/integration/test_dagster_lake.py -k ic24 -q`. Expected: PASS. **Nếu FAIL vì nạp thiếu/thừa dòng: dừng phần A, ghi kết quả vào spec §15 mới (Findings), báo người yêu cầu, chuyển sang Task 4.**
- [ ] **Step 3: Commit** `tests: IC-24 nạp tăng dần qua snapshot replace của optimize`.

### Task 2: Expire `raw` theo watermark

**Files:**
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/maintenance.py`
- Modify: `pipelines/orchestration/dagster/tests/unit/test_maintenance_sql.py`
- Modify: `pipelines/orchestration/dagster/tests/integration/test_dagster_lake.py` (IC-20 đổi tên và kỳ vọng; IC-09 khẳng định observation)

**Interfaces:**
- Produces (trong `maintenance.py`):
  - `RAW_RETENTION_FLOOR_HOURS = 168`, `RAW_RETENTION_CAP_HOURS = 720`
  - `raw_retention_hours(watermark_committed_at: datetime | None, now: datetime) -> int`
  - `watermark_committed_at_sql(table: str, prefix: str = "") -> str`: `SELECT max(raw_committed_at) FROM <events.table>`
  - Op `maintenance_tables` phát `AssetObservation(asset_key=AssetKey(["raw", table]), metadata={"expire_retention_hours": int})` cho mỗi bảng `raw` đã expire. Task 7 đọc observation này.

- [ ] **Step 1: Unit test** trong `test_maintenance_sql.py`:
  - `test_raw_retention_hours_without_watermark`: `raw_retention_hours(None, now) == 168`
  - `test_raw_retention_hours_recent_watermark`: watermark cách `now` 2 giờ → `168`
  - `test_raw_retention_hours_old_watermark`: cách 200 giờ 30 phút → `202` (ceil(200.5) + 1)
  - `test_raw_retention_hours_cap`: cách 40 ngày → `720`
  - `test_raw_retention_hours_clock_skew`: watermark sau `now` 5 phút → `168`
  - `test_watermark_committed_at_sql`: với prefix `test_x_` trả `SELECT max(raw_committed_at) FROM iceberg.test_x_events."payment_intent"`
- [ ] **Step 2: Chạy** `uv run pytest tests/unit/test_maintenance_sql.py -q`. Expected: FAIL (`raw_retention_hours` chưa có).
- [ ] **Step 3: Cài đặt** hai hàm trên. Trong op: với `layer == "raw"`, đọc watermark (bảng `events` chưa có thì `None`), gọi `expire_sql("raw", table, f"{hours}h", prefix)`, log ngưỡng, phát observation. Đọc watermark lỗi → không expire bảng đó, ghi lỗi (cơ chế gom lỗi ở Task 5; ở task này raise ngay là đủ). `events` giữ `config.snapshot_retention`.
- [ ] **Step 4: Chạy lại unit.** Expected: PASS.
- [ ] **Step 5: Test tích hợp.** IC-09: sau `maintenance`, observation mới nhất của `AssetKey(["raw","payment_intent"])` trên `world.instance` có `expire_retention_hours == 168`. Đổi `test_ic20_watermark_check_goes_red_before_expiry_breaks_dbt` thành `test_ic20_maintenance_keeps_watermark_manual_expire_breaks_it`: chạy `maintenance` sau khi có snapshot mới → `events_watermark_valid` vẫn xanh và `materialize_lake` thành công; sau đó phần cũ giữ nguyên (`expire_raw_snapshots` thủ công → đỏ → full-refresh). Chạy `uv run pytest tests/integration/test_dagster_lake.py -k "ic09 or ic20" -q`. Expected: PASS.
- [ ] **Step 6: Commit** `orchestration: expire raw theo watermark của events, trần 30 ngày`.

### Task 3: Lần nạp đầu đọc `raw` theo snapshot đã ghim

**Files:**
- Modify: `pipelines/transform/dbt/macros/events_load.sql:25-26`
- Modify: `pipelines/orchestration/dagster/tests/integration/test_dbt_events.py`

**Interfaces:**
- Consumes: `cdc_flatten(raw_relation, type_map, from_sql=none, snapshot_columns=none)` có sẵn.

- [ ] **Step 1: Test tích hợp `test_ic25_first_load_is_pinned_to_snapshot`** trong `test_dbt_events.py`: với `events` chưa tồn tại (hoặc sau `--full-refresh`), `dbt compile --select events.payment_intent` (dùng helper chạy dbt CLI sẵn có trong file) và khẳng định SQL đã compile chứa `FOR VERSION AS OF <id>` với `<id>` là `snapshot_id` mới nhất trong `raw.payment_intent$snapshots`; sau `dbt run`, `count(events) == count(raw)` và mọi `raw_snapshot_id` bằng `<id>`.
- [ ] **Step 2: Chạy** `uv run pytest tests/integration/test_dbt_events.py -k ic25 -q`. Expected: FAIL (không có `FOR VERSION AS OF`).
- [ ] **Step 3: Sửa** nhánh `start is none`: `cdc_flatten(raw_relation, type_map, from_sql=raw_relation ~ ' FOR VERSION AS OF ' ~ end_id, snapshot_columns=stamp)`. Cập nhật comment đầu macro.
- [ ] **Step 4: Chạy** `uv run pytest tests/integration/test_dbt_events.py -q`. Expected: PASS toàn file (IC-08, IC-19 không đổi kết quả).
- [ ] **Step 5: Commit** `transform: lần nạp đầu và full-refresh đọc raw theo snapshot đã ghim`.

## Phần B: Dagster chạy lâu dài và báo khi hỏng

### Task 4: Dagster trên Postgres, tách 3 service, bật run monitoring

**Files:**
- Create: `infra/services/dagster/entrypoint.sh` (đọc `/run/secrets/dagster-db-password` vào `DAGSTER_PG_PASSWORD` rồi `exec "$@"`)
- Create: `infra/services/dagster/workspace.yaml` (code location gRPC `dagster-code:4000`)
- Modify: `pipelines/orchestration/dagster/dagster.yaml`, `Dockerfile`, `pyproject.toml` + `uv.lock` (thêm `dagster-postgres==0.29.28`)
- Modify: `docker-compose.yml` (bỏ service `dagster`; thêm `dagster-db`, `dagster-code`, `dagster-webserver`, `dagster-daemon`, volume `dagster-db-data`), `.env.example` (`TOHAKU_DAGSTER_DB_PASSWORD_FILE`), `infra/README.md` (bảng bộ nhớ), `pipelines/orchestration/dagster/README.md`
- Create: `pipelines/orchestration/dagster/tests/unit/test_instance_config.py`

**Interfaces:**
- Produces: service `dagster-webserver` (cổng host `${TOHAKU_DAGSTER_PORT:-13001}`), `dagster-daemon`, `dagster-code`; cùng `DAGSTER_HOME=/opt/dagster/home` và cùng `dagster.yaml`. Task 7 chạy exporter bằng ảnh này với cùng `DAGSTER_HOME`.

- [ ] **Step 1: Unit test `test_instance_config.py`** đọc `dagster.yaml` bằng PyYAML:
  - `test_storage_is_postgres`: `storage.postgres.postgres_db.password == {"env": "DAGSTER_PG_PASSWORD"}`, host `dagster-db`
  - `test_run_monitoring`: `enabled: true`, `start_timeout_seconds == 180`, `cancel_timeout_seconds == 180`, `poll_interval_seconds == 60`
  - `test_dbt_tag_limit_kept`: tag `tohaku/dbt-lake` limit 1 vẫn còn
- [ ] **Step 2: Chạy** `uv run pytest tests/unit/test_instance_config.py -q`. Expected: FAIL.
- [ ] **Step 3: Cài đặt.** `dagster-db`: `postgres:17.11` cùng digest với `lakekeeper-db`, `POSTGRES_PASSWORD_FILE`, healthcheck `pg_isready`, `mem_limit: 256m` (ghi căn cứ: một instance Dagster, lịch sử run vài nghìn run). `dagster-code`: `dagster code-server start -h 0.0.0.0 -p 4000 -m tohaku_lake.definitions`, mount dbt và profile như service cũ, `mem_limit: 2g` (dbt chạy trong run worker do code server sinh). `dagster-webserver`: `dagster-webserver -h 0.0.0.0 -p 3000 -w /opt/dagster/workspace.yaml`, `512m`. `dagster-daemon`: `dagster-daemon run -w ...`, `512m`. Mọi service chạy qua `entrypoint.sh`, user `${TOHAKU_SECRET_UID:-1000}`. Ghi trong README module: không migrate volume `dagster-home` cũ.
- [ ] **Step 4: Chạy unit.** Expected: PASS. **Runtime:** `docker compose --profile lake up -d --build dagster-db dagster-code dagster-webserver dagster-daemon`; `curl -sf http://127.0.0.1:13001/server_info` trả 200; `docker compose logs dagster-daemon` có `SchedulerDaemon` và `MonitoringDaemon` đang chạy.
- [ ] **Step 5: Commit** `orchestration: Dagster trên Postgres, tách webserver/daemon/code, bật run monitoring`.

### Task 5: Giới hạn thời gian, retry, bảo trì không bỏ dở

**Files:**
- Modify: `src/tohaku_lake/trino.py`, `src/tohaku_lake/maintenance.py`, `src/tohaku_lake/assets_dbt.py`, `dbt_profiles/profiles.yml`, `pipelines/transform/dbt/profiles.yml.example`
- Create: `tests/unit/test_maintenance_op.py`
- Modify: `tests/integration/test_dagster_lake.py` (IC-27)

**Interfaces:**
- Produces:
  - `trino.query(sql, trino_url=None, max_run_time: str = "30m")`, `trino.execute_all(statements, trino_url=None, max_run_time: str = "30m")`: đặt session property `query_max_run_time`, `request_timeout` của client bằng max_run_time + 60 giây.
  - `maintenance.MAINTENANCE_MAX_RUN_TIME = "2h"`
  - `class MaintenanceFailed(Exception)`: op raise cuối cùng, message liệt kê `<layer>.<table>: <bước>: <lỗi>`.
  - Tag trên job: `lake_dbt_job` `{"tohaku/dbt-lake": "1", "dagster/max_runtime": "1800"}`; `maintenance` `{"dagster/max_runtime": "10800", "dagster/max_retries": "2", "dagster/retry_strategy": "FROM_FAILURE"}`.

- [ ] **Step 1: Unit test `test_maintenance_op.py`** gọi op qua `build_op_context` với `LakeResource` giả và `monkeypatch` `trino.query` / `trino.execute_all`:
  - `test_one_table_failure_does_not_stop_others`: `optimize` của `raw.payment_intent` raise → các câu lệnh của `raw.payment_attempt`, `events.*` vẫn được gọi; op raise `MaintenanceFailed` có chuỗi `raw.payment_intent: optimize`.
  - `test_watermark_read_failure_skips_expire_of_that_table`: query watermark của `payment_attempt` raise → không có câu `expire_snapshots` nào cho `raw.payment_attempt`, có cho `raw.payment_intent`; op raise `MaintenanceFailed`.
  - `test_maintenance_uses_long_max_run_time`: mọi lời gọi trino trong op có `max_run_time="2h"`.
  - `test_job_tags`: `maintenance.tags` và `lake_dbt_job.tags` đúng như Interfaces.
- [ ] **Step 2: Chạy** `uv run pytest tests/unit/test_maintenance_op.py -q`. Expected: FAIL.
- [ ] **Step 3: Cài đặt** theo Interfaces. Profile dbt: `session_properties: {query_max_run_time: 30m}`.
- [ ] **Step 4: Chạy unit toàn bộ.** Expected: PASS.
- [ ] **Step 5: IC-27** `test_ic27_stuck_run_is_failed_by_monitoring` (cần các service ở Task 4; đánh dấu disruptive như IC-07): gửi `launchRun` của `lake_dbt_job` qua GraphQL tới `dagster-webserver` với tag `dagster/max_runtime: "5"` trên namespace test; trong 180 giây run thành `FAILURE`; gửi run thứ hai không tag → `SUCCESS`. Builder chọn cách trỏ run vào namespace test (run config của resource `lake`). Chạy `TOHAKU_ALLOW_DISRUPTIVE_TESTS=1 uv run pytest tests/integration/test_dagster_lake.py -k ic27 -q`. Expected: PASS.
- [ ] **Step 6: Commit** `orchestration: giới hạn thời gian Trino và run, bảo trì gom lỗi từng bảng, retry bảo trì`.

### Task 6: Check chạy độc lập với dbt

**Files:**
- Modify: `src/tohaku_lake/definitions.py`, `src/tohaku_lake/checks.py` (export job)
- Modify: `tests/unit/test_dbt_schedule.py`, `tests/integration/test_dagster_lake.py` (IC-29)

**Interfaces:**
- Produces: `lake_checks_job = define_asset_job("lake_checks_job", selection=AssetSelection.checks(*ALL_CHECKS))`, `lake_checks_schedule` cron `"5-59/10 * * * *"`, UTC, `default_status=SCHEDULE_STATUS`. Giữ check trong `lake_dbt_job` (lựa chọn của builder ghi ở đây: giữ, để mỗi lần nạp có kết quả ngay).

- [ ] **Step 1: Unit test** `test_checks_job_selects_only_checks` (job không chứa asset `lake_dbt`, chứa đủ 7 check, sau Task 14 là 8) và `test_checks_schedule_offset` (cron đúng chuỗi trên).
- [ ] **Step 2: Chạy.** Expected: FAIL.
- [ ] **Step 3: Cài đặt** và thêm vào `Definitions`.
- [ ] **Step 4: IC-29** `test_ic29_checks_run_when_dbt_fails`: làm dbt fail (ví dụ `expire_raw_snapshots` thủ công như IC-20), `lake_checks_job.execute_in_process` vẫn thành công về mặt chạy, `events_watermark_valid` đỏ. Chạy unit + `-k ic29`. Expected: PASS.
- [ ] **Step 5: Commit** `orchestration: job check riêng chạy mỗi 10 phút, không phụ thuộc dbt`.

### Task 6b: dbt kích hoạt theo dữ liệu `raw` (spec §4.4b)

**Files:**
- Create: `src/tohaku_lake/raw_observe.py`, `tests/unit/test_raw_observe.py`
- Modify: `src/tohaku_lake/assets_dbt.py` (translator trả `AutomationCondition.eager()` cho model; bỏ `lake_dbt_schedule`), `src/tohaku_lake/definitions.py`, `tests/unit/test_dbt_schedule.py`, `tests/integration/test_dagster_lake.py`, README module

**Interfaces:**
- `newest_data_snapshot_sql(table: str, prefix: str = "") -> str`: `SELECT snapshot_id FROM <raw$snapshots> WHERE operation <> 'replace' ORDER BY committed_at DESC LIMIT 1`
- `raw_sources: list[SourceAsset]` — một `observable_source_asset` cho mỗi bảng, key `["raw", <bảng>]`, trả `DataVersion(str(id))`, bảng chưa có thì `DataVersion("none")`.
- `raw_observe_job` (chọn `raw_sources`) và `raw_observe_schedule` cron `"* * * * *"`, `default_status=SCHEDULE_STATUS`.
- Dbt asset: `LakeTranslator.get_automation_condition` trả `AutomationCondition.eager()` cho model, `None` cho source.

- [ ] **Step 1: Unit test**: `test_newest_data_snapshot_sql` (chuỗi đúng, có `operation <> 'replace'`); `test_dbt_models_are_eager` (spec của mọi asset events/core có automation condition không rỗng); `test_no_time_schedule_for_dbt` (`Definitions` không còn `lake_dbt_schedule`, có `raw_observe_schedule`); bỏ các test lịch cũ của `evaluate_lake_schedule` nếu hàm bị xoá.
- [ ] **Step 2: Chạy.** Expected: FAIL.
- [ ] **Step 3: Cài đặt.**
- [ ] **Step 4: Tích hợp** `test_ic32_observation_changes_only_on_data`: observe hai lần không có dữ liệu mới → cùng data version; phát dữ liệu, chờ commit → data version mới; chạy `maintenance` (optimize) → data version không đổi. Chạy unit + `-k ic32`. Expected: PASS.
- [ ] **Step 5: Commit** `orchestration: dbt kích hoạt khi raw có snapshot dữ liệu mới, bỏ lịch 10 phút`.

### Task 7: Exporter trạng thái Dagster và alert

**Files:**
- Create: `src/tohaku_lake/metrics.py`, `tests/unit/test_metrics.py`
- Modify: `docker-compose.yml` (service `dagster-status-exporter`, profile `lake`, cùng ảnh, `python -m tohaku_lake.metrics --port 9406`, `128m`), `infra/monitoring/prometheus/prometheus.yml`, `alerts.yml`, `alerts.test.yml`, `infra/monitoring/grafana/dashboards/lake.json` (một hàng panel cho 5 metric)

**Interfaces:**
- Đọc Dagster **trong tiến trình** bằng `DagsterInstance.get()` (cùng Postgres, cùng `dagster.yaml`), không qua GraphQL. Lệch so với chữ spec §4.5 ("đọc qua GraphQL"), chọn vì cùng phiên bản được ghim, test được bằng `DagsterInstance.ephemeral()`; ghi vào Findings của spec.
- Produces:
  - `@dataclass(frozen=True) class Sample: name: str; labels: dict[str, str]; value: float`
  - `collect(instance, now: datetime) -> list[Sample]`
  - `render(samples: list[Sample]) -> str` (định dạng text Prometheus)
  - `main(argv: list[str] | None = None) -> int` (HTTP server stdlib như `tohaku_cdc/metrics.py`)
  - Metric: `tohaku_lake_job_last_success_timestamp_seconds{job}`, `tohaku_lake_job_last_run_failed{job}`, `tohaku_lake_check_failed{check,table,severity}`, `tohaku_lake_raw_expire_retention_hours{table}`, `tohaku_lake_exporter_up`. Task 10 thêm `tohaku_lake_catalog_backup_age_seconds`.

- [ ] **Step 1: Unit test `test_metrics.py`** trên `DagsterInstance.ephemeral()`, tạo run bằng `instance.add_run`/`execute_in_process` của job giả có tên `lake_dbt_job`:
  - `test_collect_without_runs`: không có sample `last_success` hay `last_run_failed`; `tohaku_lake_exporter_up == 1`
  - `test_last_success_and_failed`: run SUCCESS rồi run FAILURE → `last_success` = thời điểm kết thúc run SUCCESS, `last_run_failed == 1`
  - `test_dbt_last_success_from_materialization`: `last_success{job="lake_dbt"}` lấy từ lần materialize gần nhất của `events/payment_intent`, kể cả khi run không mang tên `lake_dbt_job`
  - `test_raw_last_change`: hai observation cùng data version rồi một observation khác version → `tohaku_lake_raw_last_change_timestamp_seconds` = thời điểm observation đổi version
  - `test_canceled_is_not_failed`: run gần nhất CANCELED → `last_run_failed == 0`
  - `test_check_failed`: đánh giá check `sink_lag` của `payment_intent` đỏ severity ERROR → `tohaku_lake_check_failed{check="sink_lag",table="payment_intent",severity="ERROR"} == 1`
  - `test_retention_from_observation`: observation `expire_retention_hours=202` → sample `{table="payment_intent"} == 202`
  - `test_render_format`: dòng `name{k="v"} value`, label được escape
  - `test_instance_error_sets_up_zero`: instance raise → chỉ có `tohaku_lake_exporter_up 0`
- [ ] **Step 2: Chạy.** Expected: FAIL.
- [ ] **Step 3: Cài đặt** `metrics.py` (API Dagster 1.13.28: `instance.get_runs(RunsFilter(...), limit=…)`, `instance.event_log_storage.get_asset_check_execution_history(...)`, `instance.fetch_observations(...)`; builder đối chiếu chữ ký thật trong bản đã ghim).
- [ ] **Step 4: Alert** trong `alerts.yml` nhóm `lake`, đúng 5 alert và ngưỡng ở Global Constraints. `LakeDbtStale`: `max(tohaku_lake_raw_last_change_timestamp_seconds) > tohaku_lake_job_last_success_timestamp_seconds{job="lake_dbt"}` và `time() - max(tohaku_lake_raw_last_change_timestamp_seconds) > 1800` (spec §4.4b). Mỗi alert có một ca bắn và một ca không bắn trong `alerts.test.yml`, kèm ca stack mới chưa có run (Review Focus 3).
- [ ] **Step 5: Chạy** unit; `promtool test rules infra/monitoring/prometheus/alerts.test.yml` (cách gọi như `cdc.yml`); runtime: `curl -s 127.0.0.1:<cổng>/metrics` (cổng host `127.0.0.1:${TOHAKU_DAGSTER_EXPORTER_PORT:-19406}`) có `tohaku_lake_exporter_up 1`; target trong Prometheus `up`. Expected: tất cả xanh.
- [ ] **Step 6: Commit** `monitoring: exporter trạng thái Dagster và alert cho dbt, bảo trì, check, ngưỡng giữ snapshot`.

## Phần C: hạ tầng

### Task 8: Sink: giữ metadata 7 ngày, endpoint qua cấu hình

**Files:**
- Modify: `pipelines/ingestion/iceberg-sink/connectors/cdc-oltp.json`, `scripts/render.sh`, `README.md`
- Modify: `pipelines/orchestration/dagster/tests/unit/test_sink_template.py`, `tests/support/sink.py` (nếu nó gọi `render.sh`)

**Interfaces:**
- `render.sh` đọc thêm env: `REGISTRY_URL` (mặc định `http://registry:8080`), `CATALOG_URI` (`http://lakekeeper:8181/catalog`), `S3_ENDPOINT` (`http://rustfs:9000`), `KAFKA_BOOTSTRAP` (`kafka:9092`), `CATALOG_CREDENTIAL_KEY` (rỗng = không xác thực; có giá trị = thêm `"iceberg.catalog.credential": "${file:/run/secrets/iceberg-sink.properties:<key>}"`). URL kiểm bằng regex `^https?://[A-Za-z0-9._:-]+(/[A-Za-z0-9._/-]*)?$`.

- [ ] **Step 1: Unit test** trong `test_sink_template.py`: `test_previous_versions_max_is_2016`; `test_endpoints_default_to_local`; `test_endpoints_from_env` (đặt cả 4 biến, JSON đúng giá trị, không còn `{{`); `test_catalog_credential_optional` (thiếu biến thì không có key `iceberg.catalog.credential`, có thì đúng chuỗi `${file:...}`); `test_unsafe_url_rejected` (`http://x;rm` → exit 2).
- [ ] **Step 2: Chạy.** Expected: FAIL.
- [ ] **Step 3: Cài đặt.** Placeholder `{{REGISTRY_URL}}`, `{{CATALOG_URI}}`, `{{S3_ENDPOINT}}`, `{{KAFKA_BOOTSTRAP}}` trong template; credential thêm bằng `jq` nếu có sẵn trong image công cụ, không thì sed trên dòng `iceberg.catalog.warehouse` (builder chọn, giữ JSON hợp lệ). README: bảng biến môi trường; runbook áp `previous-versions-max` cho bảng có sẵn trên stack local: `ALTER TABLE iceberg.raw."<bảng>" SET PROPERTIES ...` nếu Trino 484 cho đặt property này, nếu không thì dựng lại theo runbook §14 spec 2026-11-07; ghi cách đã dùng.
- [ ] **Step 4: Chạy unit**, rồi `uv run pytest tests/integration/test_sink.py -q`. Expected: PASS.
- [ ] **Step 5: Commit** `ingestion: sink giữ 2016 phiên bản metadata, endpoint và credential catalog qua biến môi trường`.

### Task 9: Connect chỉ đọc secret trong `/run/secrets`

**Files:**
- Modify: `infra/services/kafka-connect/worker.properties`, `infra/services/kafka-connect/README.md`
- Modify: `pipelines/orchestration/dagster/tests/integration/test_sink.py`

- [ ] **Step 1: Test tích hợp `test_ic30_file_provider_outside_secrets_rejected`**: `PUT /connectors/<tên test>/config` với một cấu hình sink hợp lệ cho namespace test nhưng một giá trị `${file:/etc/hostname:x}` → HTTP 4xx hoặc connector lỗi khởi tạo có thông báo về path không được phép; connector test được xoá trong `finally`.
- [ ] **Step 2: Chạy** `-k ic30`. Expected: FAIL (giá trị được resolve).
- [ ] **Step 3: Thêm** `config.providers.file.param.allowed.paths=/run/secrets`; tạo lại Connect theo README (overlay `lake.compose.yml`).
- [ ] **Step 4: Chạy** `uv run pytest tests/integration/test_sink.py -q`. Expected: PASS (sink thật vẫn đọc được secret).
- [ ] **Step 5: Commit** `infra: Connect chỉ resolve file trong /run/secrets`.

### Task 10: Backup và khôi phục `lakekeeper-db`

**Files:**
- Create: `infra/services/lakekeeper/scripts/backup.sh`, `infra/services/lakekeeper/scripts/restore.sh`
- Modify: `infra/services/lakekeeper/README.md`, `src/tohaku_lake/metrics.py`, `tests/unit/test_metrics.py`, `docker-compose.yml` (mount chỉ đọc thư mục backup vào exporter), `alerts.yml`, `alerts.test.yml`
- Create: `pipelines/orchestration/dagster/tests/integration/test_catalog_backup.py`

**Interfaces:**
- `backup.sh [out_dir]` (mặc định `${TOHAKU_BACKUP_DIR:-./.data}/lake/catalog-backup`): `pg_dump -Fc` qua `docker compose exec lakekeeper-db`, ghi `<UTC yyyymmddThhmmssZ>.dump` và `<cùng tên>.meta.json` = `{"created_at": ISO8601, "tables": <số dòng bảng tabular của Lakekeeper>}`; file tạm rồi `mv`, chỉ ghi `.meta.json` sau khi dump xong.
- `restore.sh <dump> <target_db>`: tạo DB rỗng `<target_db>` trong `lakekeeper-db`, `pg_restore`; từ chối nếu `<target_db>` là `lakekeeper`, trừ khi có `--force`.
- Metric: `tohaku_lake_catalog_backup_age_seconds` = now − `created_at` của `.meta.json` mới nhất; không có bản nào thì không phơi; alert dùng `absent` + ngưỡng 26 giờ.

- [ ] **Step 1: Unit test** trong `test_metrics.py`: `test_catalog_backup_age` (thư mục tạm có 2 meta, lấy bản mới nhất), `test_catalog_backup_missing` (không phơi sample). Ca alert trong `alerts.test.yml`.
- [ ] **Step 2: Chạy.** Expected: FAIL.
- [ ] **Step 3: Cài đặt** scripts, metric, alert, README (lịch: hằng ngày và trước mọi thay đổi catalog; lưu ngoài máy ở môi trường thật).
- [ ] **Step 4: IC-26** `test_ic26_catalog_restore_reads_tables_at_backup_time`: tạo namespace test, phát dữ liệu, chờ commit (N dòng); `backup.sh` vào thư mục tạm; phát thêm và chờ commit; `restore.sh` vào DB `lakekeeper_restore_<run_id>`; khởi một Lakekeeper tạm trỏ vào DB đó (builder chọn: container `docker run` cùng ảnh, cùng mạng compose) và đọc metadata bảng qua REST catalog: snapshot hiện tại của bảng là snapshot lúc backup, file metadata của nó còn tồn tại trên RustFS. Dọn DB và container trong `finally`. Chạy unit, `promtool`, `-k ic26`. Expected: PASS.
- [ ] **Step 5: Commit** `infra: backup và khôi phục catalog Lakekeeper, alert backup cũ`.

### Task 11: `replay.sh` an toàn, chép bản ghi hỏng vào quarantine

**Files:**
- Create: `src/tohaku_lake/quarantine.py`, `tests/unit/test_quarantine.py`
- Modify: `pipelines/ingestion/iceberg-sink/scripts/replay.sh`, `pipelines/ingestion/iceberg-sink/README.md`, `tests/integration/test_dagster_lake.py` (IC-22)

**Interfaces:**
- `quarantine.record_paths(root: Path, topic: str, partition: int, offset: int) -> tuple[Path, Path, Path]` → `<root>/<topic>/<partition>-<offset>.key.bin`, `.value.bin`, `.json`
- `quarantine.save(message, root: Path) -> Path` (ghi 3 file; `.json` = topic, partition, offset, timestamp, headers base64; ghi vào file tạm rồi rename; trả đường dẫn `.json`)
- `quarantine.main(argv) -> int`: `python -m tohaku_lake.quarantine <topic> <partition> <offset> [--root DIR] [--bootstrap HOST:PORT]`; đọc đúng 1 message bằng `confluent_kafka.Consumer` (assign + seek, không commit, `group.id` riêng mỗi lần chạy), timeout 30 giây; không đọc được → exit 1.
- `replay.sh <connector> <topic> <partition> <offset> [--force]`; env `QUARANTINE_CMD` (mặc định `uv run --project <repo>/pipelines/orchestration/dagster python -m tohaku_lake.quarantine`), `QUARANTINE_ROOT` (mặc định `<repo>/.data/lake/quarantine`).

- [ ] **Step 1: Unit test** `test_quarantine.py`: `test_record_paths`; `test_save_writes_three_files` (message giả có key/value bytes, header) với nội dung bytes khớp nguyên văn; `test_save_is_atomic` (không còn file `.tmp` sau khi lưu).
- [ ] **Step 2: Chạy.** Expected: FAIL.
- [ ] **Step 3: Cài đặt** `quarantine.py`. `replay.sh`: (a) `GET /offsets` trước khi stop, lấy offset hiện tại của `<topic,partition>`; offset đích > hiện tại + 1 và không có `--force` → exit 2 với thông báo; (b) offset đích = hiện tại + 1 (bỏ qua đúng 1 bản ghi) → chạy `QUARANTINE_CMD <topic> <partition> <hiện tại>` trước, lỗi thì exit 1 không stop connector; (c) `trap` ERR sau `PUT /stop`: thử `PUT /resume`, in trạng thái, exit 1. README: quy trình xử lý lại bản ghi trong quarantine.
- [ ] **Step 4: Đổi IC-22** `test_ic22_poison_pill_recovery`: sau `replay.sh` qua offset hỏng, file `.json` của offset đó tồn tại trong `QUARANTINE_ROOT` tạm của test và `.value.bin` khác rỗng; thêm `test_ic22_forward_jump_refused` (offset hiện tại + 5 không có `--force` → exit 2, connector vẫn RUNNING). Chạy unit + `TOHAKU_ALLOW_DISRUPTIVE_TESTS=1 ... -k ic22`. Expected: PASS.
- [ ] **Step 5: Commit** `ingestion: replay.sh chặn nhảy offset, tự resume khi lỗi, chép bản ghi hỏng vào quarantine`.

### Task 12: Yêu cầu môi trường thật và tài liệu trạng thái

**Files:**
- Modify: `infra/README.md` (mục mới "Yêu cầu môi trường thật"), `README.md`, `infra/services/{rustfs,lakekeeper,trino,kafka-connect}/README.md`, `pipelines/ingestion/iceberg-sink/README.md`, `pipelines/orchestration/dagster/README.md`

- [ ] **Step 1: Viết mục "Yêu cầu môi trường thật"**: bảng 4 cột (thiết lập local hiện tại | vì sao | môi trường thật phải làm gì | lát/ai làm), đủ 12 dòng của spec §5.2 với đúng giá trị đang có trong repo (RF, retention, heap, `mem_limit`, ngưỡng `core.stg_` 50 triệu dòng hoặc 30 giây). Phần quy mô: giả định số dòng/giây (lấy từ `docs/05` nếu có, ghi rõ nguồn), số file/ngày/bảng với commit 5 phút (288), kích thước file sau `optimize` (`target-file-size-bytes` 128 MB raw, 256 MB events).
- [ ] **Step 2: Đổi chữ "POC"** trong `README.md` và README các module sang mô tả trạng thái theo `AGENTS.md`; mỗi chỗ "chấp nhận cho POC" trỏ về dòng tương ứng trong bảng ở Step 1.
- [ ] **Step 3: Kiểm** `grep -rn "POC" README.md infra pipelines --include=*.md` chỉ còn các chỗ trích nguyên văn có chủ đích.
- [ ] **Step 4: Commit** `docs: yêu cầu môi trường thật cho lát lake, bỏ nhãn POC`.

## Phần D: hợp đồng dữ liệu với nguồn

### Task 13: Type map biết cột TOAST và cột bỏ qua; flatten chặn placeholder

**Files:**
- Create: `pipelines/transform/dbt/type_maps/column_handling.yml` (viết tay)
- Modify: `pipelines/orchestration/dagster/scripts/gen-type-map.py`, `type_maps/payment_intent.yml`, `type_maps/payment_attempt.yml` (sinh lại), `pipelines/transform/dbt/macros/cdc_flatten.sql`, `pipelines/transform/dbt/README.md`
- Modify: `tests/unit/test_type_map.py`, `tests/unit/test_cdc_flatten_render.py`

**Interfaces:**
- `column_handling.yml`: `{<bảng>: {ignored_columns: [{name, reason}], toast: {<cột>: fail}}}`. Giá trị duy nhất được hỗ trợ bây giờ là `fail`.
- `gen-type-map.py <avsc> --policy <column-policy.yaml> --handling <column_handling.yml>`; mỗi mục type map thêm `toast: fail | null`; `meta.ignored_columns` chép từ file handling; cột trong `ignored_columns` không vào `type_map`.
- Cột "dễ bị TOAST" theo `pg_type` trong policy: `TEXT`, `JSON`, `JSONB`, `BYTEA`, mọi kiểu kết thúc bằng `[]`, `VARCHAR` không có độ dài. Cột như vậy mà không có mục trong `toast:` → `ValueError` (exit 1). Bước sinh lại type map phải khai báo `fail` cho các cột `VARCHAR` không độ dài hiện có.
- Flatten: cột có `toast == 'fail'` bọc giá trị thô bằng `IF(<raw> = '__debezium_unavailable_value', CAST(fail('<bảng>.<cột>: unavailable TOAST value') AS varchar), <raw>)` trước khi cast (builder kiểm cú pháp `fail` trên Trino 484).

- [ ] **Step 1: Unit test** `test_type_map.py`: `test_toast_prone_without_handling_rejected` (avsc + policy có cột `TEXT`, handling rỗng → `ValueError` nêu tên cột); `test_toast_handling_marks_column`; `test_ignored_column_left_out_and_listed`; `test_committed_type_map_matches_avsc` cập nhật để truyền policy và handling thật. `test_cdc_flatten_render.py`: `test_toast_fail_wraps_raw_value` (SQL render có `__debezium_unavailable_value` và `fail(` cho cột đó, không có cho cột khác).
- [ ] **Step 2: Chạy.** Expected: FAIL.
- [ ] **Step 3: Cài đặt**, sinh lại hai type map bằng lệnh mới (ghi lệnh vào docstring và README dbt).
- [ ] **Step 4: Chạy** unit, `dbt parse` (như CI), `uv run pytest tests/integration/test_dbt_events.py -q`. Expected: PASS; thêm vào integration `test_toast_placeholder_fails_run`: phát một update có `after.<cột toast>` = `__debezium_unavailable_value` → `dbt run` fail, thông báo có tên cột, `events` không thêm dòng.
- [ ] **Step 5: Commit** `transform: type map khai báo cột TOAST và cột bỏ qua, flatten fail khi gặp placeholder`.

### Task 14: Check hợp đồng schema chặn dbt khi nguồn đổi

**Files:**
- Create: `src/tohaku_lake/schema_contract.py`, `tests/unit/test_schema_contract.py`
- Modify: `src/tohaku_lake/checks.py` (check thứ 8), `src/tohaku_lake/assets_dbt.py` (gọi trước `dbt build`), `pipelines/transform/dbt/README.md` (runbook gỡ)
- Modify: `tests/integration/test_dagster_lake.py` (IC-31)

**Interfaces:**
- `@dataclass(frozen=True) class Finding: severity: Literal["ERROR", "WARN"]; column: str; message: str`
- `parse_row_type(type_sql: str) -> dict[str, str]`: `row(a varchar, "b c" decimal(38,2), d row(x int))` → `{"a": "varchar", "b c": "decimal(38,2)", "d": "row(x int)"}`
- `expected_raw_type(entry: dict) -> str`: theo `raw_type` của type map: `string`→`varchar`, `long`→`bigint`, `int`→`integer`, `boolean`, `float`→`real`, `double`, `bytes`→`varbinary`; temporal theo kiểu Avro gốc trong `gen-type-map.TEMPORAL` (`MicroTimestamp`→`bigint`, `ZonedTimestamp`→`varchar`, `Date`→`integer`, `MicroTime`→`bigint`, `Timestamp`→`bigint`); decimal → `target_type`.
- `load_contract(dbt_project_dir: Path, table: str) -> tuple[list[dict], list[str]]` (type map, tên cột bỏ qua)
- `compare(type_map, ignored, raw_after: dict[str, str], latest_fields: set[str], events_columns: dict[str, str] | None) -> list[Finding]`:
  - cột trong map không có trong `latest_fields` (schema Avro mới nhất trên registry, subject `<topic>-value`) → ERROR "removed at source"
  - cột trong map có trong `raw_after` với kiểu khác `expected_raw_type` → ERROR "retyped"
  - cột trong `raw_after` không có trong map và không trong `ignored` → WARN "new column"
  - `events_columns` có cột trong map với kiểu khác `target_type` → ERROR
  - `before` không bao giờ được so (Review Focus 4)
- `contract_findings(lake: LakeResource, dbt_project_dir: Path) -> dict[str, list[Finding]]` (theo bảng; bảng `raw` chưa có → danh sách rỗng)
- `class SchemaContractError(Exception)`; `assert_contract(lake, dbt_project_dir) -> None` raise khi có ERROR, message liệt kê bảng.cột và runbook.
- Check `raw_schema_matches_type_map` (severity ERROR nếu có ERROR, WARN nếu chỉ có WARN) thêm vào `ALL_CHECKS`; `lake_dbt` gọi `assert_contract` trước `dbt.cli(...)`.

- [ ] **Step 1: Unit test `test_schema_contract.py`**: `test_parse_row_type_nested_and_quoted`; `test_expected_raw_type_temporal_and_decimal`; `test_compare_clean`; `test_compare_removed_at_source`; `test_compare_retyped` (`integer` → `bigint`); `test_compare_new_column_warn`; `test_compare_ignored_column_silent`; `test_compare_events_type_mismatch`; `test_compare_before_lags_after`; `test_assert_contract_raises_on_error` (monkeypatch `contract_findings`).
- [ ] **Step 2: Chạy.** Expected: FAIL.
- [ ] **Step 3: Cài đặt**; README dbt: runbook "check hợp đồng đỏ": xem metadata check, sửa avsc/policy/handling, sinh lại type map, PR, deploy; không có cờ bỏ qua.
- [ ] **Step 4: IC-31** `test_ic31_source_schema_change` trên subject test đã nới compatibility (như IC-22): (a) thêm field mới → check WARN, dbt chạy; (b) đổi `int` sang `long` cho một cột int có trong map → check ERROR, `materialize([lake_dbt])` fail với `SchemaContractError`, `events` không đổi số dòng; (c) đăng ký schema bỏ một field có trong map → ERROR. Chạy unit + `-k ic31`. Expected: PASS.
- [ ] **Step 5: Commit** `orchestration: check hợp đồng schema nguồn với type map, chặn dbt khi lệch`.

## Phần E: CI

### Task 15: Test tích hợp chạy hằng đêm trên CI, sửa test phụ thuộc thời gian

**Files:**
- Create: `ci.compose.yml` (gốc repo, cạnh `docker-compose.yml`), `.github/workflows/lake-integration.yml`
- Modify: `pipelines/orchestration/dagster/tests/integration/test_dagster_lake.py` (dòng ~412-421 và các `time.sleep` cố định), `.github/workflows/lake.yml` (comment trỏ sang workflow mới), `infra/README.md` (kết quả đo RAM)

**Interfaces:**
- `ci.compose.yml`: chỉ override `mem_limit` và heap: Kafka `KAFKA_HEAP_OPTS=-Xms512m -Xmx512m`, `mem_limit 1g`; Connect heap 768m, `1g`; Trino `-Xmx1G` (file `jvm.config` riêng cho CI mount đè) và `query.max-memory=512MB`, `1536m`; `dagster-code` `1g`. Đầu file: comment "chỉ dùng cho CI với dữ liệu test nhỏ; không dùng cho local/production; không dùng để đo hiệu năng".
- Workflow: `on: schedule (cron "0 19 * * *", tức 02:00 giờ VN) + workflow_dispatch`; `runs-on: ubuntu-latest`; `timeout-minutes: 90`; các bước: tạo `.secrets/` ngẫu nhiên cho run, `docker compose -f docker-compose.yml -f infra/services/kafka-connect/lake.compose.yml -f ci.compose.yml --profile lake up -d --build --wait`, bootstrap/register theo README, `uv sync --locked`, pytest 4 file tích hợp với `TOHAKU_ALLOW_DISRUPTIVE_TESTS=1`, nền `docker stats --no-stream` mỗi 30 giây ghi ra artifact, khi fail `docker compose logs` ra artifact.

- [ ] **Step 1: Sửa test thời gian.** Hàm `wait_until(predicate, timeout_s, interval_s=2, what="")` trong `tests/support/` thay mọi `time.sleep` chờ trạng thái; IC-09 tính `before_day` và số file kỳ vọng theo ngày `kafka_ts` thực của dữ liệu (`SELECT count(DISTINCT date(kafka_ts))`) thay cho "1 file". Chạy `uv run pytest tests/integration/test_dagster_lake.py -q` trên stack local. Expected: PASS.
- [ ] **Step 2: Viết** `ci.compose.yml` và chạy cục bộ: `docker compose ... -f ci.compose.yml --profile lake up -d --wait` rồi cả 4 file tích hợp. Expected: PASS; ghi đỉnh RAM từng container (`docker stats`) vào `infra/README.md`.
- [ ] **Step 3: Viết workflow**; `actionlint` nếu có, không thì kiểm YAML bằng `python -c "import yaml,sys; yaml.safe_load(open(sys.argv[1]))"`.
- [ ] **Step 4: Commit** `ci: test tích hợp lake chạy hằng đêm với override bộ nhớ chỉ cho CI`.
- [ ] **Step 5: Chạy workflow một lần** bằng `workflow_dispatch` (chỉ khi người yêu cầu cho push branch lên `customer`). Nếu OOM hoặc timeout: dừng, báo người yêu cầu về runner (spec §7); không cắt test.

### Task 16: Nghiệm thu toàn lát và ghi Findings

**Files:**
- Modify: `docs/superpowers/specs/2026-11-12-lake-production-hardening-design.md` (thêm §11 "Findings khi xây"), `README.md` (bảng trạng thái), plan này (tick checkbox)

- [ ] **Step 1: Chạy toàn bộ**: `ruff check` và `ruff format --check`, unit, `dbt parse`, `promtool test rules`, 4 file tích hợp + `test_catalog_backup.py` với `TOHAKU_ALLOW_DISRUPTIVE_TESTS=1`. Expected: tất cả xanh; ghi thời gian chạy.
- [ ] **Step 2: Ghi Findings**: điểm lệch so với spec (ít nhất: exporter đọc `DagsterInstance` thay vì GraphQL; check vẫn giữ trong `lake_dbt_job`; kết quả IC-24; cách áp `previous-versions-max`; đo RAM CI), kết quả từng IC mới.
- [ ] **Step 3: Cập nhật** bảng trạng thái trong `README.md` cho các thành phần đã đổi.
- [ ] **Step 4: Commit** `docs: nghiệm thu gia cố lát lake, ghi findings`.
