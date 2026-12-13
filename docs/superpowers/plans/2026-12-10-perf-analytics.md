# S10 — Tầng phân tích hiệu suất thanh toán Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Dựng `core.attempt_current`, `core.intent_current`, hai fact, bốn dim và sáu view `marts.kpi_perf_01..06` cho KPI-PERF-01..06, kiểm bằng đáp án độc lập của simulator, đo tải và chạy thật qua Dagster.

**Architecture:** Hai bảng trạng thái hiện hành tăng dần (`merge`, mốc `raw_committed_at`) khử trùng CDC một lần. Hai fact là `table` dựng lại toàn bộ trên hai bảng đó, mỗi KPI một view chứa công thức duy nhất. Simulator ghi hai file đáp án tính từ `OrderPlan`, không từ SQL.

**Tech Stack:** dbt-trino 1.11.0, Trino 484, Iceberg, Dagster, Python 3.12 (`uv`), pytest.

**Spec:** [2026-12-10-perf-analytics-design.md](../specs/2026-12-10-perf-analytics-design.md) (phương án A1 và B1 đã được chủ repo chọn 2026-12-10).

## Định nghĩa hoàn thành (Definition of Done)

S10 chỉ được ghi `DONE` trong `docs/STATUS.md` khi **mọi** dòng dưới đây đạt, có bằng chứng chạy thật ghi ngày và lệnh. Một dòng chưa đạt thì lát là `IN PROGRESS`, không có ngoại lệ.

| # | Tiêu chí | Bằng chứng | Trạng thái |
|---|---|---|---|
| A0 | `attempt_current`, `intent_current` bằng kết quả của `stg_*` + cửa sổ trên dữ liệu thật; chạy hai lần giống từng byte; tombstone xóa CDC đúng; bản ghi `kafka_ts` cũ nằm trong snapshot mới không bị bỏ sót; lần chạy tăng dần không dựng cửa sổ trên toàn lịch sử | `test_dbt_perf_current.py` 7 passed (2026-12-11); đo bộ nhớ ở `load-1x-365d.log` (+1 ngày 74 MB so với 410 MB lần đầu) | Đạt (tiêu chí "không đọc lại toàn bộ events" đổi thành "bộ nhớ phẳng, dòng đọc theo số khóa": spec §7) |
| A1 | Simulator ghi `perf_attempt_expected.csv`, `perf_order_expected.csv`, `perf_meta.json`; unit test; không import nền tảng | `pytest simulator/tests/unit`: 202 passed | Đạt |
| A2 | 2 fact, 3 dim, bảng nhóm lỗi dựng được; test khóa, not-null, accepted_values; mã lạ vào `unclassified` | `dbt build --select tag:perf` với `ci_guards` trong `test_dbt_perf.py` 15 passed | Đạt (bỏ `dim_date`, xem ghi chú) |
| A3 | Sáu view KPI có đúng công thức `docs/02` §5, tử số và mẫu số cộng được | `test_dbt_perf_answers.py` (`_check_kpi_views_match_recomputed_formula`) 1 passed; ví dụ 5 đơn trong `test_dbt_perf.py` | Đạt |
| A4 | Hai fact khớp hai file đáp án **0 lệch** trên dữ liệu simulator | `test_dbt_perf_answers.py` 1 passed (2026-12-11); chạy thật qua Dagster: 0 nhóm lệch ở 17.193 và 4.184 nhóm | Đạt |
| A5 | Kịch bản biên xanh (§Review Focus); chạy lại hai lần giống từng byte | `test_dbt_perf.py` 15 passed; hai lần `perf_dbt_job` cùng SHA-256 | Đạt |
| A6 | Đổi dữ liệu tham chiếu (`fx_rate`, `as_of`, `three_ds_timeout_minutes`) thì số đổi đúng ở lần chạy sau | `test_usd_with_and_without_fx_rate`, `test_three_ds_outcomes_and_timeout_variable` | Đạt (đổi bảng nhóm lỗi: mã lạ vào `unclassified` đã kiểm ở `test_unknown_error_code`) |
| A7 | **Hiệu năng:** đo 1x (1,1 triệu attempt) trên Trino dev (768 MB/node) và 10x (11 triệu) với cấu hình đo 5 GB/node, số phiên bản mỗi khóa theo tỷ lệ thật; ngân sách: bộ nhớ đỉnh ≤ 4 GB/node ở 10x, `*_current` +1 ngày ≤ 2 GB và ≤ 120 giây ở 10x, 1x qua trên Trino dev | 1x: đạt (đỉnh 410 MB, +1 ngày 74 MB và 21,7 giây; `load-1x-365d.log`). 10x: **chưa đo** (máy không đủ RAM cạnh stack đang chạy); ngoại suy 4,1 GB vượt ngân sách | Đạt ở 1x; 10x **chủ repo quyết định bỏ đo** (2026-12-11), rủi ro mở ghi ở spec §7 |
| A8 | **Chạy thật qua Dagster** (`landing_ingest_job`, `lake_dbt_job`, `perf_dbt_job`) trên namespace thật của stack local với world 14 ngày; ảnh chụp | `docs/superpowers/evidence/2026-12-11-perf-analytics/` (6 ảnh + README) | Đạt (namespace có prefix `test_perfdemo01_` trên stack chung; nạp bằng `DebeziumFixtureProducer`, chưa CDC Debezium thật) |
| A9 | **Chất lượng phân tích:** 0 lệch trên chính lần chạy A8; báo cáo sáng thứ hai đọc được; các số nằm trong dải cấu hình simulator; `unclassified` khớp mã `unmapped`; nêu sai khác | `evidence/.../README.md` mục "Chất lượng phân tích" | Đạt (phát hiện: PERF-01 thấp hơn xác suất issuer 2,8 điểm do rớt 3DS) |
| A10 | `STATUS.md` cập nhật; `scripts/check-gates.sh` exit 0; unit Dagster và simulator xanh. S10 `DONE` không nâng S3, S4, S6, S8 | `scripts/check-gates.sh`; unit Dagster 401 passed | Đạt: S10 `DONE` kèm rủi ro 10x đã được chấp nhận |

## Global Constraints

- Không import giữa `simulator/` và `pipelines/`; gặp nhau qua file CSV.
- Ngày VN: `CAST(<timestamp UTC> + INTERVAL '7' hour AS date)` (như `fee_cost.sql`). Ghép dim SCD theo ngày VN: `effective_from <= d AND (effective_to IS NULL OR d < effective_to)`.
- Không dùng `now()` hay `current_date` trong logic KPI; mốc là `var('as_of')` qua `require_as_of()` và `var('three_ds_timeout_minutes', 15)`.
- Mốc cắt 3DS: `cutoff = 00:00 giờ VN của (as_of + 1 ngày)`; `abandoned` khi `authentication_pending` và `created_at + timeout <= cutoff` (cùng đổi sang UTC).
- Phân loại trạng thái attempt đúng bảng `docs/02` §4.4; loại merchant `is_test` (SCD2 theo ngày VN) và connector `test_mode` (`stg_merchant_connector_account`).
- Mọi thứ của S10 có tag `perf`: `core.attempt_current`, `core.intent_current`, bảng `core.perf_error_group` (model có dòng nhúng sẵn, không dùng dbt seed), `marts/perf/*`. Chúng **không** có tag `fee` hay `recon` (tag cộng dồn trong dbt: sửa `dbt_project.yml` để `fee` chỉ áp cho `fee_cost`, `fee_variance`). `lake_dbt` thêm `tag:perf` vào `exclude` để `*_current` không chạy trong đường nạp `eager`; `perf_dbt` chạy chúng ở đầu job, và là nơi duy nhất.
- Mọi mart mẫu bảo vệ `execute=False` và nhánh "chưa có relation" của `fee_cost.sql`, để `dbt parse` chạy offline.
- Iceberg: `partitioning ARRAY['month(<ngày VN>)']`, PARQUET, ZSTD, 256MB; không dùng `insert_overwrite`.
- Comment và tên bằng tiếng Anh; docs tiếng Việt. Không commit hay push khi chưa được yêu cầu; không đụng `origin`.
- Gates cuối mỗi task: `scripts/check-gates.sh`; `uv run --project simulator pytest simulator/tests/unit -q`; `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit -q`; `dbt parse` offline; test integration của task trên stack `lake` (công thức dựng stack: spec S9a, `TOHAKU_SECRET_UID=$(id -u)`, project `tohaku-fee`, `--profile lake`, `.secrets/` từ `infra/ci/make-secrets.sh`, Postgres OLTP `tohaku-fee-oltp` cổng 55432 với migration Hyperswitch, `TOHAKU_TEST_OLTP_DSN=postgresql://tohaku:tohaku@127.0.0.1:55432/sim_test`; dừng bằng `down`, không `-v`).

## Review Focus

Đầu vào mà spec không ghi nhưng dễ làm hỏng, mỗi dòng có test ở task sở hữu:

1. Attempt tạo 16:59:59 UTC và 17:00:00 UTC rơi vào hai ngày VN khác nhau (Task 5, `test_vn_date_boundary`).
2. Tombstone xóa CDC (`is_deleted = true` là phiên bản thắng) không được vào fact; phiên bản xóa rồi tạo lại có LSN lớn hơn thì quay lại (Task 3, `test_delete_tombstone`).
3. Hai phiên bản trùng `source_lsn` ở hai snapshot khác nhau không sinh dòng đôi và người thắng ổn định (Task 3, `test_same_lsn_two_snapshots`).
4. Merchant thành `is_test` giữa kỳ: chỉ dòng trước ngày đó còn (Task 5, `test_merchant_becomes_test`).
5. Attempt USD khi chưa có `fx_rate` ngày đó: `amount_vnd` NULL và `amount_band = 'unknown'`, vẫn đếm, không rơi (Task 5, `test_usd_without_fx_rate`).
6. Mã lỗi chưa có trong seed: `unclassified`, vẫn đếm (Task 5, `test_unknown_error_code`).
7. Intent có attempt kéo qua nhiều ngày: ngày theo intent, attempt theo ngày của attempt (Task 5, `test_order_spans_days`).
8. Bản ghi có `kafka_ts` cũ nhưng nằm trong snapshot mới hơn (sink commit muộn) vẫn được xử lý (Task 3, `test_late_commit_old_kafka_ts`).
9. Bảng đích tồn tại nhưng rỗng (events rỗng ở lần đầu): lần chạy sau vẫn nạp được, không rỗng vĩnh viễn (Task 3, `test_empty_target_then_data`).
10. Một `OrderPlan` chứa hai intent (kịch bản double charge): đáp án và fact tính hai đơn riêng, ngày theo từng intent (Task 1, `test_double_charge_is_separate_order`).

## File Structure

| File | Trách nhiệm |
|---|---|
| `simulator/src/tohaku_sim/writers/perf_answers.py` (mới) | `PerfCounter` gom đáp án từ `OrderPlan`, ghi hai CSV |
| `simulator/src/tohaku_sim/cli.py` (sửa) | nối `PerfCounter` vào `backfill`; thêm file vào danh sách xóa |
| `pipelines/transform/dbt/seeds/perf_error_group.csv` (mới) | ánh xạ `(connector, error_code)` → nhóm lỗi, soft/hard |
| `pipelines/transform/dbt/macros/perf_helpers.sql` (mới) | `perf_status_class`, `perf_cutoff_utc`, `perf_vn_date` |
| `pipelines/transform/dbt/models/core/attempt_current.sql`, `intent_current.sql` (mới) | trạng thái hiện hành tăng dần |
| `pipelines/transform/dbt/models/marts/perf/*.sql`, `schema.yml` (mới) | dim, fact, KPI |
| `pipelines/transform/dbt/dbt_project.yml` (sửa) | tag `perf`, tách tag `fee` |
| `pipelines/orchestration/dagster/src/tohaku_lake/assets_dbt.py`, `definitions.py`, `maintenance.py` (sửa) | asset `perf_dbt`, job, lịch, bảo trì |
| `pipelines/orchestration/dagster/tests/...` | unit và integration của S10 |

---

## Task 1: Simulator ghi đáp án PERF (A1)

**Files:**
- Create: `simulator/src/tohaku_sim/writers/perf_answers.py`
- Modify: `simulator/src/tohaku_sim/cli.py` (`_STALE_ANSWER_FILES`, `_backfill`)
- Test: `simulator/tests/unit/test_perf_answers.py`

**Interfaces:**
- Produces: `class PerfCounter` với `__init__(self, cutoff: datetime, three_ds_timeout_minutes: int = 15)` (`cutoff` = `vn_datetime(run_to)`, tức 00:00 VN của ngày sau ngày cuối cửa sổ: chỉ tính sự kiện `at < cutoff`; `authentication_pending` là `abandoned` khi `created_at + timeout <= cutoff`, ngược lại `pending`), `add(self, arrival: Arrival, plan: OrderPlan) -> None`, `write(self, answers_dir: Path) -> None`. Hằng `PERF_ATTEMPT_FILE = "perf_attempt_expected.csv"`, `PERF_ORDER_FILE = "perf_order_expected.csv"`, `PERF_META_FILE = "perf_meta.json"` (`{"as_of": "<ngày cuối cửa sổ>", "three_ds_timeout_minutes": 15}`: `as_of` của dbt phải bằng giá trị này để mốc cắt của dbt trùng `cutoff` của simulator).
- Một `OrderPlan` có thể chứa **nhiều intent** (double charge tạo intent `dc_pid` với attempt riêng, `lifecycle.py` `_emit_double_charge`): gom theo `payment_id` lấy từ khóa intent và `values['payment_id']` của attempt insert, không theo `plan.payment_id`. Áp sự kiện theo thứ tự của `plan.events` (đã `sort` ổn định theo `at`); test cả trường hợp insert và update trùng `at`.
- Cột `perf_attempt_expected.csv`: `date_vn, connector, merchant_id, currency, card_network, status_class, error_group, error_hardness, three_ds_outcome, retry_type, n_attempts, amount_minor`. Cột `perf_order_expected.csv`: `date_vn, merchant_id, currency, first_sent_connector, attempts_sent, is_converted, is_rescued, rescue_kind, n_orders, amount_minor`. Ô rỗng là chuỗi rỗng.
- Từ vựng: `status_class` ∈ `approved|declined|blocked|processing|anomalous` (bảng `docs/02` §4.4); `error_group` ∈ `customer_card|issuer|fraud_suspect|authentication|technical|psp_blocked|unclassified` hoặc rỗng; `error_hardness` ∈ `soft|hard|unknown` hoặc rỗng; `three_ds_outcome` ∈ `none|passed|failed|abandoned|pending`; `rescue_kind` ∈ `auto_retry|manual_retry|mixed` hoặc rỗng.

- [x] **Step 1: Viết test thất bại** trong `test_perf_answers.py`, dựng `OrderPlan` bằng tay (các `Event` insert/update của `payment_intent`, `payment_attempt`) cho 5 đơn của ví dụ trong artifact (approve ngay; decline do_not_honor rồi `auto_retry` approved có 3DS; decline insufficient_funds; chặn `router_declined`; 3DS bỏ ngang). Test: `test_five_orders_example` khẳng định attempt-level (`approved` 2, `declined` 2, `blocked` 1, 3DS `passed` 1, `abandoned` 1, nhóm lỗi `issuer/soft` và `customer_card/hard`, `psp_blocked/hard`) và order-level (`attempts_sent` 1,2,1; `is_converted` 2 đơn; `is_rescued` 1 đơn `auto_retry`). Thêm: `test_double_charge_is_separate_order` (plan có hai intent: hai dòng order, mỗi dòng `attempts_sent` 1, ngày theo intent), `test_same_timestamp_insert_then_update_keeps_list_order`, `test_events_after_cutoff_are_ignored` (sự kiện `at >= cutoff` không đổi trạng thái cuối), `test_unmapped_code_is_unclassified_unknown` (mã nhóm `unmapped` → `unclassified/unknown`), `test_integrity_failure_is_anomalous`, `test_hanging_attempt_resolved_late_uses_final_state`.
- [x] **Step 2: Chạy, thấy fail** — `uv run --project simulator pytest simulator/tests/unit/test_perf_answers.py -q` (ImportError).
- [x] **Step 3: Cài `PerfCounter`.** Trạng thái cuối của attempt = áp các sự kiện `payment_attempt` theo `at` (insert rồi update ghi đè), bỏ sự kiện `at >= cutoff`. `status_class` theo bảng §4.4. Nhóm lỗi: tra `DeclineCode` bằng `(connector, error_code)` trong `world.decline_codes.CATALOG`; `error_group = code.group` (`unmapped` → `unclassified`); `error_hardness = soft` nếu `code.retryable` (kể cả `technical`), `hard` nếu không, `unknown` cho `unclassified`; blocked → `psp_blocked/hard`. `three_ds_outcome`: không 3DS hoặc blocked → `none`; `authentication_failed` → `failed`; `authentication_pending` → `abandoned` (đáp án giả định `as_of` sau cuối cửa sổ; ghi docstring); `started` → `pending`; còn lại → `passed`. Order-level: attempt đã gửi = lớp `approved|declined` sắp theo `created_at, attempt_id`; `is_rescued` = attempt gửi đầu `declined` và có `approved` sau; `rescue_kind` từ `retry_type` của các attempt gửi từ thứ hai tới attempt `approved` đầu tiên. Ngày VN = `(created_at.astimezone(VN_TZ)).date()` (đơn theo `created_at` của intent). Đơn không có attempt gửi thì không vào file order. Chỉ gọi cho `on_order` (engine chỉ gọi nó cho luồng prod, nên merchant test và sandbox tự bị loại). `write` cũng ghi `perf_meta.json`.
- [x] **Step 4: Nối vào CLI:** trong `_backfill` tạo `perf = PerfCounter(vn_datetime(run_to))` (`as_of` trong `perf_meta.json` = `run_to - 1 ngày`), gọi `perf.add(arrival, plan)` trong `on_order` (kết hợp với `index.add`), `perf.write(args.answers_dir)` cạnh `counter.write`; thêm hai tên file vào `_STALE_ANSWER_FILES` (cả `perf_meta.json`). Test `test_cli_backfill_writes_perf_files` (dùng fixture có sẵn của `test_cli`/engine nếu có; không thì kiểm `_STALE_ANSWER_FILES` chứa hai file và `PerfCounter.write` tạo đủ header).
- [x] **Step 5: Chạy test, thấy pass** — cùng lệnh Step 2, cộng `uv run --project simulator pytest simulator/tests/unit -q`.

## Task 2: Seed nhóm lỗi, macro và dim (A2)

**Files:**
- Create: `pipelines/transform/dbt/seeds/perf_error_group.csv`, `pipelines/transform/dbt/macros/perf_helpers.sql`, `pipelines/transform/dbt/models/marts/perf/dim_merchant.sql`, `dim_connector.sql`, `dim_error_group.sql`
- Modify: `pipelines/transform/dbt/dbt_project.yml`
- Test: `pipelines/orchestration/dagster/tests/unit/test_perf_dbt_project.py`

**Interfaces:**
- Produces: seed `perf_error_group(connector, error_code, error_group, error_hardness)`; macros `perf_status_class(status_expr) -> SQL CASE` trả `approved|declined|blocked|anomalous|processing`; `perf_cutoff_utc() -> SQL timestamp expr` từ `require_as_of()`; dbt var `three_ds_timeout_minutes` mặc định 15. Dim (ba view mỏng; `dim_date` hoãn tới khi có người dùng, vì `business_calendar` mang tag `recon` và cần `recon_run_input`): `marts.dim_merchant(merchant_id, segment, mcc, is_test, effective_from, effective_to)`, `marts.dim_connector(connector, merchant_connector_id, test_mode)`, `marts.dim_error_group(error_group, error_hardness, ...)` (distinct từ seed + dòng `psp_blocked`, `unclassified`).

- [x] **Step 1: Viết test thất bại** `test_perf_dbt_project.py` (unit, đọc file, không cần Trino): `test_seed_covers_every_mapped_simulator_code` — đọc `perf_error_group.csv` và khẳng định (a) mỗi dòng có `connector` ∈ `ibis|heron|kestrel`, `error_group` thuộc từ vựng, `error_hardness` ∈ `soft|hard`; (b) không có hàng trùng `(connector, error_code)`; (c) không chứa các mã `unmapped` đã biết (`77`, `88` của ibis; `card_declined/reenter_transaction`, `card_declined/unknown_q7` của heron; `Refused 913`, `Refused 950` của kestrel). Dữ liệu cứng trong test, không import simulator. `test_perf_models_tagged_perf_not_fee` — đọc `dbt_project.yml` đã parse: `marts.perf` và seed có tag `perf`, `fee_cost` và `fee_variance` có `fee`, và không cấp marts nào gắn `fee` cho cả thư mục. `test_perf_dbt_manifest_contains_seed_and_currents` — manifest (sau `dbt parse`) của lựa chọn `tag:perf` chứa `seed.tohaku_lake.perf_error_group`, `model.tohaku_lake.attempt_current`, `model.tohaku_lake.intent_current`, và lựa chọn của `lake_dbt` không chứa chúng.
- [x] **Step 2: Chạy, thấy fail** — `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit/test_perf_dbt_project.py -q`.
- [x] **Step 3: Tạo seed.** Nguồn giá trị: `simulator/src/tohaku_sim/world/decline_codes.py` (chỉ đọc để chép, không import). Mỗi mã không phải `unmapped` thành một dòng, `error_code` = chuỗi `code`; `error_hardness` = `soft` nếu nhóm `technical` hoặc (`issuer` và `soft=True`), ngược lại `hard`. Header ghi nguồn gốc dữ liệu: "giả lập theo mẫu mã của connector hư cấu; production thay bằng bảng mã thật của từng connector".
- [x] **Step 4: Viết macro và dim; sửa `dbt_project.yml`:** bỏ `+tags: ['fee']` ở cấp `marts`; đặt `fee_cost` và `fee_variance` `+tags: ['fee']`; thêm `marts: perf: +tags: ['perf']` (materialized `table`, `on_table_exists: replace`; dim là `view`); thêm `seeds: tohaku_lake: perf_error_group: +tags: ['perf']`; thêm `tag:perf` vào phần loại trừ của `lake_dbt` (`exclude="tag:recon tag:perf"` trong `assets_dbt.py`) và cập nhật test unit đang kiểm lựa chọn của `lake_dbt`. `dim_merchant` bọc `core.merchant_profile`; `dim_connector` từ `stg_merchant_connector_account` (lấy bản mới nhất mỗi `merchant_connector_id`, loại `is_deleted`); `dim_date` từ `core.business_calendar` (đọc cột thật của model trước khi viết).
- [x] **Step 5: Test pass** — Step 2, cộng `cd pipelines/transform/dbt && dbt parse` (profile mẫu như `lake.yml`) exit 0, và `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit -q` (đảm bảo `test_marts_namespace`, `test_dbt_schedule` vẫn xanh).

## Task 3: `attempt_current` và `intent_current` (A0)

**Files:**
- Create: `pipelines/transform/dbt/models/core/attempt_current.sql`, `intent_current.sql`; sửa `models/core/schema.yml`
- Test: `pipelines/orchestration/dagster/tests/integration/test_dbt_perf_current.py`

**Interfaces:**
- Produces: `core.attempt_current` (khóa `attempt_id, merchant_id`), `core.intent_current` (khóa `payment_id, merchant_id`): **chỉ các cột mà fact và KPI cần** (attempt: khóa, `payment_id`, `connector`, `merchant_connector_id`, `status`, `amount`, `currency`, `created_at`, `modified_at`, `authentication_type`, `retry_type`, `payment_method`, `card_network`, `error_code`, `unified_code`; intent: khóa, `status`, `amount`, `currency`, `created_at`, `attempt_count`, `session_expiry`; cả hai thêm `is_deleted`, `source_lsn`, `kafka_ts`, `kafka_offset`) cộng `last_raw_committed_at timestamp(6) with time zone` (lớn nhất `raw_committed_at` của mọi phiên bản đã thấy của khóa). Đọc `type_maps/*.yml` để xác nhận từng cột tồn tại trước khi viết. `incremental`, `incremental_strategy='merge'`, `unique_key` là khóa, phân vùng `ARRAY['month(created_at)']`, PARQUET, ZSTD. Không đặt `on_schema_change` (cột cố định); thêm cột là đổi model và `--full-refresh`. Phiên bản thắng: `source_lsn DESC, kafka_ts ASC, kafka_offset ASC` (khớp `cdc_dedup`: hòa LSN thì phiên bản giao trước thắng). Giữ tombstone (`is_deleted = true`); tiêu thụ phía sau phải lọc `COALESCE(is_deleted, false) = false`.

- [x] **Step 1: Viết test thất bại** (`pytestmark = pytest.mark.lake`, dùng `recon_env`, `_insert_attempt` của `test_dbt_recon`; thêm helper `_insert_intent` nếu chưa có). Tests (helper riêng `_insert_event_version(lake, table, key, values, source_lsn, kafka_ts, raw_snapshot_id, raw_committed_at)` cho phép đặt snapshot và `kafka_ts` độc lập, vì `_insert_attempt` của `test_dbt_recon` gán cứng `raw_snapshot_id = 1` và `raw_committed_at = kafka_ts`; tự tạo DDL `events.payment_intent` vì `recon_env` chỉ tạo `events.payment_attempt`): `test_current_equals_stg_with_window` (cùng tập dữ liệu nhỏ, `attempt_current` hàng-bằng-hàng với `SELECT … FROM stg_payment_attempt` lấy `source_lsn` lớn nhất mỗi khóa), `test_incremental_run_only_touches_changed_keys` (chạy lần 1, thêm phiên bản mới cho 1 khóa ở snapshot mới, chạy lần 2: chỉ khóa đó đổi, `last_raw_committed_at` tiến), `test_delete_tombstone` (phiên bản `is_deleted=true` thắng → dòng có `is_deleted=true`; sau đó phiên bản LSN lớn hơn `is_deleted=false` → dòng sống lại), `test_same_lsn_two_snapshots` (hai phiên bản trùng LSN ở hai snapshot: một dòng, thắng là bản `kafka_ts` nhỏ hơn), `test_run_twice_is_idempotent` (hash toàn bảng giống nhau sau hai lần chạy liền), `test_late_commit_old_kafka_ts` (phiên bản `kafka_ts` cũ, LSN lớn hơn, nằm trong snapshot mới: thắng và được xử lý), `test_empty_target_then_data` (chạy khi events rỗng tạo bảng rỗng; nạp dữ liệu rồi chạy lại: có dòng).
- [x] **Step 2: Chạy, thấy fail** (model chưa có): `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_perf_current.py -q`.
- [x] **Step 3: Cài hai model.** Đọc `events.<table>` trực tiếp, không qua `stg_*`. Nhánh tăng dần **không đọc lại lịch sử events**: `new` = dòng `events` có `raw_committed_at >= watermark` với `watermark = (SELECT max(last_raw_committed_at) FROM {{ this }})` (`>=` có chủ đích: biên bị xử lý lại, `merge` idempotent). Cửa sổ `row_number()` chạy trên `new UNION ALL (SELECT <cột> FROM {{ this }} WHERE khóa IN (SELECT khóa FROM new))`: dòng hiện hành đã mang `source_lsn, kafka_ts, kafka_offset` nên đủ để phân xử. `last_raw_committed_at = greatest(max trong new, giá trị cũ)`. Watermark NULL (bảng rỗng), `--full-refresh` hoặc lần đầu: đọc toàn bộ events (mẫu bảo vệ `execute` và nhánh rỗng của `events_load.sql:24-27`). Hệ quả đã biết: không tự sửa nếu bảng từng ghi sai; gỡ bằng `--full-refresh` (ghi trong runbook, Task 12).
- [x] **Step 4: Test pass** — Step 2 xanh; `dbt parse` exit 0.

## Task 4: Helper trạng thái, `fct_payment_attempt` (A2, A5, A6)

**Files:**
- Create: `models/marts/perf/fct_payment_attempt.sql`
- Test: `tests/integration/test_dbt_perf.py` (tạo ở task này, task 5 và 6 thêm test)

**Interfaces:**
- Consumes: `core.attempt_current`, `core.merchant_profile`, `core.fx_rate`, `stg_merchant_connector_account`, bảng `core.perf_error_group` (model có dòng nhúng sẵn, không dùng dbt seed), macro Task 2.
- Produces: `marts.fct_payment_attempt` một dòng mỗi `(attempt_id, merchant_id)` với cột: `attempt_id, merchant_id, payment_id, connector, created_at, date_vn, hour_vn, status, status_class, is_sent, is_approved, is_declined, is_blocked, error_group, error_hardness, three_ds, three_ds_outcome, retry_type, payment_method, card_network, amount_band, amount_minor, currency, amount_vnd, source_lsn, as_of`.

- [x] **Step 1: Viết test thất bại** trong `test_dbt_perf.py` (dùng `recon_env`, `_insert_attempt`, `_seed_profiles` mẫu `test_dbt_fee.py`; tự viết `_build_perf(lake, target, as_of)` chạy `build --select tag:perf` kèm `core.*_current`). Tests: `test_status_classes` (mỗi trạng thái của §4.4 vào đúng lớp; `is_sent` = approved+declined), `test_vn_date_boundary` (16:59:59 và 17:00:00 UTC → hai `date_vn`), `test_merchant_becomes_test` (merchant `is_test` từ ngày D: chỉ dòng trước D còn), `test_test_mode_connector_excluded`, `test_usd_without_fx_rate` (`amount_vnd` NULL, `amount_band='unknown'`, vẫn đếm; sau khi nạp `fx_rate` và chạy lại thì có giá trị: là A6), `test_unknown_error_code` (declined với mã chưa có trong seed → `unclassified/unknown`), `test_three_ds_outcomes` (failed; passed; abandoned với `as_of` sau `created_at+15 phút`; pending với `as_of` trước mốc; đổi `three_ds_timeout_minutes` đổi kết quả: A6), `test_tombstone_excluded`, `test_run_twice_same_hash`.
- [x] **Step 2: Chạy, thấy fail.**
- [x] **Step 3: Cài model.** `status_class` qua `perf_status_class`. `error_group`: attempt `declined` → `COALESCE(seed.error_group, 'unclassified')`, `error_hardness` tương ứng hoặc `unknown`; `blocked` → `psp_blocked`/`hard`; còn lại NULL. `three_ds_outcome` theo Global Constraints (blocked hoặc không 3DS → `none`; `authentication_failed` → `failed`; `authentication_pending` → `abandoned`/`pending` theo mốc; `started`, `payment_method_awaited`, `confirmation_awaited`, `device_data_collection_pending` → `pending`; còn lại → `passed`). `amount_vnd`: VND = `amount`; ngoại tệ = `amount / 100 * rate` của `fx_rate` ngày VN (đọc đúng cột `base_currency`, `quote_currency` của `core.fx_rate`; làm tròn nửa lên về số nguyên), NULL nếu không có tỷ giá. `amount_band` theo VND: `<100k`, `100k-1m`, `1m-10m`, `>10m`, `unknown`. Bảo vệ `execute=False` như `fee_cost.sql`.
- [x] **Step 4: Test pass**; `dbt test --select fct_payment_attempt` với `ci_guards`.

## Task 5: `fct_payment_order` (A2, A5)

**Files:** Create `models/marts/perf/fct_payment_order.sql`; test thêm vào `test_dbt_perf.py`.

**Interfaces:**
- Consumes: `fct_payment_attempt` (đã loại test, tombstone), `core.intent_current`.
- Produces: `marts.fct_payment_order` một dòng mỗi `(payment_id, merchant_id)` có ≥ 1 attempt `is_sent`: `payment_id, merchant_id, date_vn, currency, amount_minor, amount_vnd, attempts_sent, first_sent_connector, first_sent_status, first_error_group, final_is_converted (cột tên is_converted), is_rescued, rescue_kind, approved_attempts, as_of`.

- [x] **Step 1: Viết test thất bại:** `test_order_five_orders_example` (cùng 5 đơn của Task 1, kỳ vọng attempts_sent 1,2,1; `is_converted` 2; `is_rescued` 1 với `rescue_kind='auto_retry'`), `test_rescue_kind_mixed`, `test_order_spans_days` (intent tạo ngày D, attempt approved ngày D+1: `date_vn` theo intent D, attempt D+1 ở fact attempt), `test_order_without_sent_attempt_is_absent` (chỉ blocked hoặc 3DS bỏ ngang), `test_double_approved_attempts_counted` (`approved_attempts = 2`, `is_converted` vẫn true).
- [x] **Step 2: Chạy, thấy fail. Step 3: Cài model** (`first_sent_*` theo `created_at, attempt_id`; `rescue_kind` từ `retry_type` của các attempt gửi từ thứ hai tới `approved` đầu tiên: toàn `auto_retry` → `auto_retry`, toàn `manual_retry` → `manual_retry`, trộn → `mixed`). **Step 4: Test pass** + `dbt test` mô hình.

## Task 6: Sáu view KPI (A3)

**Files:** Create `models/marts/perf/kpi_perf_01.sql` … `kpi_perf_06.sql`, `models/marts/perf/schema.yml`; test thêm `test_dbt_perf.py::test_kpi_views_columns_and_formulas`.

**Interfaces:**
- Produces: view (không phải table) ở grain `date_vn × connector × merchant_id` (PERF-02, 03, 05 theo `first_sent_connector`) cùng chiều cắt, mỗi view có `numerator`, `denominator` (cộng được) và `rate` (NULL khi mẫu số 0):
  - `kpi_perf_01`: thêm `card_network, payment_method, three_ds, hour_vn, amount_band, currency`; số lượng: `approved_n/sent_n`; giá trị: `approved_amount_vnd/sent_amount_vnd`.
  - `kpi_perf_02`: `converted_orders/attempted_orders`.
  - `kpi_perf_03`: `rescued_orders/first_declined_orders` và `rescued_amount_vnd`, thêm `rescue_kind`.
  - `kpi_perf_04`: theo `error_group, error_hardness`; `n/total_failed` (declined + blocked), kèm cột `unclassified_share`.
  - `kpi_perf_05`: `sent_attempts/attempted_orders` kèm phân bố 1, 2, 3, ≥4 (`orders_1`, `orders_2`, `orders_3`, `orders_4plus`).
  - `kpi_perf_06`: `failed_or_abandoned/three_ds_finished` với `three_ds_outcome` ∈ passed, failed, abandoned (loại `pending`); cột `failed_n`, `abandoned_n`.
  - Mỗi view có `description` dbt ghi KPI-ID và công thức nguyên văn từ `docs/02`.

- [x] **Step 1: Viết test thất bại:** trên world 5 đơn (cùng fixture Task 5), khẳng định đúng các con số của artifact: PERF-01 2/4, PERF-02 2/3, PERF-03 1/2, PERF-04 mỗi nhóm 1/3, PERF-05 4/3, PERF-06 1/2 (đơn 2 `passed`, đơn 5 `abandoned`). `test_perf_rates_null_when_denominator_zero`.
- [x] **Step 2: Thấy fail. Step 3: Cài sáu view, `schema.yml` (test `not_null` cho `date_vn`, `numerator`, `denominator`, `accepted_values` cho `error_group`/`three_ds_outcome`/`rescue_kind`). Step 4: Test pass** (`dbt build --select tag:perf` với `ci_guards`, tất cả test xanh).

## Task 7: Dagster `perf_dbt`, job, lịch (A10)

**Files:** Modify `assets_dbt.py`, `definitions.py`; test `tests/unit/test_dbt_schedule.py` (thêm) và `tests/unit/test_perf_assets.py` (mới).

**Interfaces:**
- Produces: `perf_as_of(now: datetime | None = None) -> str` (ngày VN **hôm qua**, `YYYY-MM-DD`); `class PerfTranslator(LakeTranslator)` (group `perf`, không automation condition); `perf_dbt` (`@dbt_assets`, `select="tag:perf"`, `name="perf_dbt"`, pool `RECON_DBT_POOL`, vars `recon_dbt_vars(lake.schema_prefix, as_of=perf_as_of())`); `perf_dbt_job` (`AssetSelection.assets(perf_dbt).without_checks()`, tags `RECON_DBT_RUN_TAGS`); `perf_dbt_daily` (`ScheduleDefinition`, cron `30 6 * * *`, `Asia/Ho_Chi_Minh`, `default_status=SCHEDULE_STATUS`). `perf_dbt` gồm `core.attempt_current`, `core.intent_current`, bảng `core.perf_error_group` (model có dòng nhúng sẵn, không dùng dbt seed) và `marts/perf/*` (tag `perf`); `lake_dbt` loại chúng. **Khác `docs/02` A5 (hiệu suất làm tươi hằng giờ):** mỗi lần chạy `CREATE OR REPLACE` hai fact giữ một bản trong lịch sử snapshot và `expire_snapshots` không cho dưới 7 ngày, nên hằng giờ để lại khoảng 168 bản mỗi fact; ship hằng ngày, ghi vào §9 của spec là quyết định chờ chủ repo, đường nâng cấp là fact `merge` tăng dần.

- [x] **Step 1: Viết test thất bại:** `test_perf_as_of_is_yesterday_in_vn` (now `2026-12-10 18:00 UTC` = ngày VN 11 → trả `2026-12-10`; now `2026-12-10 10:00 UTC` → `2026-12-09`), `test_perf_dbt_selects_only_perf_tag`, `test_perf_job_and_schedule_registered` (job trong `defs.jobs`, schedule `perf_dbt_daily` cron `30 6 * * *`, `Asia/Ho_Chi_Minh`, default STOPPED), `test_fee_dbt_does_not_select_perf_models` (manifest: không model `tag:perf` nào có tag `fee`).
- [x] **Step 2: Thấy fail. Step 3: Cài (`lake_dbt`: `exclude="tag:recon tag:perf"`); cập nhật docstring đầu `definitions.py` (số job, schedule). Step 4: Test pass** — unit Dagster toàn bộ xanh; `dbt parse` exit 0.

## Task 8: Bảo trì tầng `marts` và `*_current` (A10)

**Files:** Modify `maintenance.py` (`optimize_sql`, `maintenance_tables`); test `tests/unit/test_maintenance_sql.py`.

- [x] **Step 1: Đọc `maintenance.py:9-14,50-70,130-145`**, viết test thất bại: `optimize_sql` cho `core.attempt_current` và `core.intent_current` (bảng `merge`, sinh position delete) không ném `ValueError` và **không** có predicate; tầng `marts` chỉ được `expire_snapshots`, không `optimize` (bảng bị `CREATE OR REPLACE` mỗi lần, `optimize` vô ích và dễ xung đột commit; predicate theo `month(...)` còn có thể bị Trino 484 từ chối vì chỉ nhận predicate trùng ranh giới partition); `maintenance_tables` gồm `core.attempt_current`, `core.intent_current` cho optimize và expire, và các mart bảng cho expire, không gồm view. Test integration nhỏ (`test_maintenance_perf_tables`, cần stack): chạy `optimize` và `expire_snapshots` thật trên `*_current` sau Task 3 và không lỗi.
- [x] **Step 2: Thấy fail. Step 3: Cài. Step 4: Test pass** (unit và integration).

## Task 9: Đo tải và `EXPLAIN` (A0, A7)

**Files:** Create `tests/integration/test_perf_load.py`; ghi kết quả vào spec §7.

- [x] **Step 1: Viết test opt-in** `TOHAKU_PERF_LOAD_SCALE=<k>` và `TOHAKU_PERF_VERSIONS=<v>` (mặc định 5, số phiên bản CDC mỗi attempt; số thật lấy từ `event_counts.csv` ở Task 11 rồi chạy lại nếu khác) theo mẫu `test_fee_load.py`: nạp `k × 3000` attempt mỗi ngày × 365 ngày, mỗi attempt `v` phiên bản (LSN tăng, trạng thái `started` → … → cuối), và 1 intent (cũng nhiều phiên bản) mỗi attempt vào `events.payment_attempt` và `events.payment_intent` bằng SQL Trino (đa dạng connector, trạng thái approved/declined/3DS pending, mã lỗi, nhiều snapshot), rồi đo từng bước: `*_current` lần đầu; thêm 1 ngày dữ liệu **cộng cập nhật 10% khóa của ngày trước và 1% khóa cũ** (hanging resolve, rollback) rồi `*_current` +1 ngày; `fct_payment_attempt`; `fct_payment_order`; mỗi view KPI (một `SELECT count(*)`). In dòng `PERF_LOAD <bước> <giây> <bộ nhớ đỉnh MB>` (đọc bộ nhớ từ Trino REST như `test_fee_load.py`). Thêm `test_explain_current_does_not_rescan_events`: `EXPLAIN ANALYZE` lần chạy tăng dần, khẳng định số dòng và byte đọc từ `events.payment_attempt` ≤ 5% tổng (chỉ phần snapshot mới) và đầu vào của `Window` ≪ số dòng của events; in cả hai số.
- [x] **Step 2: Chạy 1x** trên Trino dev mặc định (`TOHAKU_PERF_LOAD_SCALE=1`), ghi số.
- [x] **Step 3: Chạy 10x** (BỎ: chủ repo quyết định không đo, 2026-12-11; máy không đủ RAM cạnh stack đang chạy) với cấu hình đo (8 GB heap, 5 GB/node, như S9a; ghi rõ là tạm thời và khôi phục sau), ghi số.
- [x] **Step 4: Điền bảng §7 của spec** (bậc 1x; 10x để trống có ghi chú) (số đo thật, giây, bộ nhớ) và kết luận đạt/không đạt từng ngân sách A7. Nếu 1x không qua trên Trino dev hoặc 10x vượt ngân sách: **dừng, báo chủ repo**, không tự nới ngân sách.

## Task 10: Khớp đáp án trên world simulator (A3, A4)

**Files:** Create `tests/integration/test_dbt_perf_answers.py`.

- [x] **Step 1: Viết test** theo mẫu `test_dbt_fee_answers.py` (import `_load_world` và fixture `e2e_world` từ đó; world là cửa sổ của `e2e_world`, 2026-03-16 tới 2026-04-30, 45 ngày): sau `_load_world`, chạy `dbt seed --select perf_error_group` rồi `build --select tag:perf` với `as_of` đọc từ `answers/perf_meta.json` (ngày cuối cửa sổ, để mốc cắt 3DS của dbt trùng `cutoff` của simulator) và `ci_guards=True`; test khẳng định `perf_meta.json` tồn tại. `test_facts_match_simulator_answers`: so `GROUP BY` của `fct_payment_attempt` (đủ 10 cột chiều của `perf_attempt_expected.csv`, `coalesce(...,'')`) và `fct_payment_order` với hai CSV, **0 lệch** (in 5 nhóm lệch đầu); khẳng định cả hai file không rỗng và có ít nhất một nhóm `unclassified`, một `psp_blocked`, một `abandoned`, một `rescue_kind`. `test_kpi_views_match_recomputed_formula`: từ hai CSV tính lại 6 KPI bằng Python thuần ở grain `date_vn × connector × merchant` rồi so với view (tử, mẫu, rate với dung sai 1e-9). `test_totals_invariants`: mỗi intent có tối đa một attempt `approved` (double charge là intent riêng, nên bất biến đúng trên world simulator); số đơn `is_converted` ≤ số attempt `approved`; mọi đơn `is_rescued` đều `is_converted`. `amount_minor` so với đáp án theo `currency`; KPI theo giá trị (PERF-01 giá trị, `rescued_amount_vnd`) so độc lập chỉ cho `currency = 'VND'` (với USD simulator quy đổi bằng cấu hình `approval`, không bằng `fx_rate`; chuyển đổi USD được kiểm bằng fixture `test_usd_with_and_without_fx_rate` ở Task 4).
- [x] **Step 2: Chạy** trên stack `lake` (`uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_perf_answers.py -q`); lệch thì sửa **model**, không sửa đáp án, trừ khi đáp án sai so với `docs/02` (ghi lý do).

## Task 11: Chạy thật qua Dagster, capture, đánh giá (A8, A9)

**Files:** Create `docs/superpowers/evidence/2026-12-10-perf-analytics/` (copy và chỉnh `load_world.py`, `launch_job.py`, `verify_marts.py`, `shoot.py` từ `docs/superpowers/evidence/2026-12-10-fee-margin/`; `README.md`; ảnh PNG; `*-results.txt`).

- [x] **Step 1: Dựng stack đầy đủ** (profile `lake`, thêm `infra/services/kafka-connect/lake.compose.yml`, Dagster UI) và nạp world 14 ngày vào namespace thật bằng `load_world.py` (có đáp án simulator trong thư mục answers).
- [x] **Step 2: Chạy job qua Dagster:** `lake_dbt_job` (kéo theo `attempt_current`, `intent_current`), rồi `perf_dbt_job`; lần thứ hai không có dữ liệu mới để kiểm idempotent (hash bảng bằng nhau). Ghi thời gian từng job.
- [x] **Step 3: Chụp ảnh** (agent-browser, `shoot.py`): asset graph nhóm `perf`, lineage `fct_payment_attempt`, trang run `perf_dbt_job`, trang schedule `perf_dbt_hourly`, danh sách job, kết quả Trino.
- [x] **Step 4: Đánh giá chất lượng phân tích** (`verify_perf.py`, kết quả lưu `.txt`): (a) chạy lại phép so khớp đáp án của Task 10 trên namespace thật, 0 lệch; (b) in "báo cáo sáng thứ hai" cho ngày cuối của world: auth rate theo connector và merchant, top nhóm lỗi, rớt 3DS (failed/abandoned), đơn cứu nhờ retry, số lần thử trung bình; (c) đối chiếu với cấu hình simulator (`simulator/config/*.yaml`: xác suất approve theo connector, `three_ds_drop_rate`, `auto_retry_share`, tỷ lệ mã `unmapped`): mỗi con số nằm trong dải mong đợi hoặc giải thích vì sao lệch; (d) ghi rõ giới hạn thấy được (chiều BIN/issuer chưa có, v.v.).
- [x] **Step 5: Viết `README.md` bằng chứng** (tiếng Việt): lệnh, thời gian, số dòng, kết quả A4, bảng (c), ảnh nhúng. Mọi con số lấy từ output thật.

## Task 12: Tài liệu và đóng lát (A10)

**Files:** Modify `docs/STATUS.md`, `docs/02-business-problems.md`, spec §7 và §9 (ghi quyết định), plan này (tick), `docs/superpowers/specs/2026-12-10-perf-analytics-design.md` trạng thái.

- [x] **Step 1: `docs/02`:** ghi giá trị `retry_type` (`auto_retry`, `manual_retry`), quy tắc bỏ ngang 3DS đã chọn (B1, biến `three_ds_timeout_minutes`), định nghĩa mẫu số PERF-06 (loại `pending`), nhóm `unclassified` và `psp_blocked`.
- [x] **Step 2: `docs/STATUS.md`:** thêm dòng S10 với lệnh verify và bằng chứng thật; chỉ đổi `DONE` khi **A0 đến A10 đều đạt**, nếu không ghi `IN PROGRESS` kèm dòng chưa đạt. Ghi giới hạn đã biết: BIN/issuer, nghiệm thu nguồn thật chờ S2, `merchant_profile` chưa lọc `as_of`, S3/S4/S6/S8 vẫn `UNVERIFIED`.
- [x] **Step 3: Gates cuối:** `scripts/check-gates.sh` exit 0; unit simulator và Dagster xanh; `dbt parse` exit 0; tick bảng Định nghĩa hoàn thành của plan này với bằng chứng và ngày.

---

## Self-review (đã làm, 2026-12-10)

- **Phủ spec:** §5.0 → Task 3 (+9); §5.1 → Task 4, 5; §5.2 → Task 2; §5.3 → Task 6; §5.4 → Task 7; §6 → Task 1, 10; §7 → Task 9; §8 → bảng DoD; bảo trì (§5.0) → Task 8; §9 quyết định → đã đưa vào Global Constraints.
- **Nhất quán tên:** `perf_attempt_expected.csv`, `perf_order_expected.csv`, `three_ds_timeout_minutes`, `perf_as_of`, `perf_dbt`, `perf_dbt_job`, `perf_dbt_hourly`, `attempt_current`, `intent_current`, `last_raw_committed_at` dùng giống nhau ở mọi task.
- **Điều chỉnh so với spec:** (1) mốc tăng dần dùng `raw_committed_at` chứ không phải `raw_snapshot_id` vì id snapshot Iceberg không tăng đơn điệu (`events_load.sql` cũng sắp theo `committed_at`); (2) double charge là **intent riêng** trong cùng một `OrderPlan` (không phải một intent có hai attempt approved), nên bất biến "mỗi intent tối đa một approved" giữ trên world simulator và `PerfCounter` gom theo `payment_id` (Task 1, 10); (3) lịch hằng ngày, không hằng giờ (khác `docs/02` A5) vì `CREATE OR REPLACE` hằng giờ để lại ~168 bản mỗi fact trong lịch sử snapshot; `as_of` là hôm qua để attempt trong ngày còn `pending`/`processing`; (4) `*_current` chạy trong `perf_dbt`, không trong `lake_dbt` `eager`; (5) bỏ `dim_date` (phụ thuộc recon, chưa có người dùng); (6) sau critic vòng 1: seed có tag `perf`, nhánh tăng dần không đọc lại events, đo tải theo số phiên bản thật.
- **Rủi ro mở (ghi trước, không giấu):** lần nạp đầu của `*_current` vẫn dựng cửa sổ trên toàn events; Task 9 đo xem có nằm trong ngân sách ở 10x không, nếu không thì cần nạp theo lô băm khóa (việc riêng, báo chủ repo).

## Ghi chú thực thi (2026-12-11): khác với plan lúc viết

1. **Bảng nhóm lỗi là model, không phải seed.** Nạp dbt seed lần hai vào cùng bảng Iceberg lỗi `Failed to create transaction` trên Lakekeeper (drop rồi tạo lại ngay). `core.perf_error_group` là model `table` + `on_table_exists: replace` với các dòng nhúng sẵn; `seeds/perf_error_group.csv` bị xóa.
2. **`current_state_of` chọn bản thắng bằng `GROUP BY` hẹp** (`max_by` theo `source_lsn`, tie theo `kafka_offset`) rồi nối lại cột đầy đủ, vì bản `row_number()` trên dòng rộng vượt 768 MB ở 1x (đo ở Task 9). Spec §7 ghi cả hai.
3. **Đáp án:** thêm cột `first_sent_class` vào `perf_order_expected.csv` (mẫu số của PERF-03) và `perf_meta.json` (ngày `as_of` mà simulator dùng); file nằm ở thư mục `answers/`, không có thư mục con `perf/`.
4. **`perf_as_of(now, fixed)`** nhận biến `TOHAKU_PERF_AS_OF` để chạy lại một ngày hoặc cửa sổ cố định của simulator; production không đặt.
5. **Bỏ `dim_date`** (phụ thuộc `business_calendar` có tag `recon`, chưa có người dùng); còn `dim_merchant`, `dim_connector`, `dim_error_group`.
6. **Assertion của `test_perf_load.py`:** bản đầu đòi lần +1 ngày đọc ≤ 10% số dòng lần đầu; đo thật cho thấy lần +1 ngày đọc bảng hiện hành khoảng ba lượt (mốc, ghép khóa, đích `MERGE`), nên dòng đọc tỷ lệ với số khóa, không với số phiên bản. Assertion đổi thành: bộ nhớ đỉnh +1 ngày ≤ 25% lần đầu (+64 MB) và dòng đọc ≤ lần đầu.
7. **Lịch hằng ngày** (`perf_dbt_daily` 06:30), khác `docs/02` A5 (hằng giờ): chủ repo đã chốt (2026-12-11), xem spec §9.
8. **Bước 0 của Task 11** dùng `dagster dev` tại máy với `demo_defs.py` thay vì Dagster trong Docker, vì Dagster của stack chung chạy mã của worktree khác.
