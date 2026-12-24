# S9 — Phí và biên lợi nhuận Implementation Plan (S9a rồi S9b)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Dựng tầng `marts` đầu tiên cho KPI-FEE-01..04, tách hai lát: **S9a** (không cần vùng thẻ): hạ tầng, `fee_cost`, `fee_variance`; **S9b**: SMT vùng thẻ, `fee_revenue`, `fee_margin_daily`, D5, D4.

**Architecture:** dbt-trino trên Iceberg. `fee_cost` dựng từ `stg_payment_attempt` LEFT JOIN `connector_cost` và `recon_internal` (không sửa `recon_capture_event`, S6 giữ nguyên). Mọi mart là bảng tính lại toàn bộ (`table` + `replace`, như `connector_cost`), dùng chung `as_of` và `run_id` của recon; chỉ chuyển incremental khi số đo ở Task 0.3 cho thấy cần. Simulator ghi `fee_expected.csv` làm đáp án, theo `docs/06`.

**Tech Stack:** dbt-trino 1.11.0, Trino 484, Python 3.12 (`uv`), Dagster, pytest.

**Spec:** [2026-12-08-fee-margin-design.md](../specs/2026-12-08-fee-margin-design.md)

## Định nghĩa hoàn thành (Definition of Done)

Task S9 "phí và biên" xong khi cả 4 KPI của `docs/02` §7 có mart chạy được, test pass trên stack thật và khớp đáp án của simulator. Chia hai lát; mỗi lát có tiêu chí riêng.

**S9a (PR #17), xong khi:**

| # | Tiêu chí | Bằng chứng | Trạng thái |
|---|---|---|---|
| A1 | KPI-FEE-02: `marts.fee_cost` đủ 5 `cost_status`, thay ước tính bằng phí thật khi file về | `test_dbt_fee.py` 9 passed (2026-12-10) | Đạt |
| A2 | KPI-FEE-04: `marts.fee_variance` chỉ giữ chênh lệch trên ngưỡng | `test_dbt_fee.py` | Đạt |
| A3 | Idempotent: cùng đầu vào và `as_of` cho cùng kết quả; dòng không còn đủ điều kiện biến mất | `test_dbt_fee.py` | Đạt |
| A4 | Không phá S6 | recon test 22 + 19 passed | Đạt |
| A5 | Dagster: `recon_fee_dbt_job`, lỗi mart không chặn watermark S6 | unit Dagster 384 passed | Đạt |
| A6 | **Khớp đáp án độc lập của simulator** (`fee_expected.csv`, `recon_breaks.csv`) trên dữ liệu `tohaku-sim settle` | `test_dbt_fee_answers.py` 1 passed | Đạt (2026-12-10) |
| A7 | `dbt test --select marts` với `ci_guards` (6.5); `assert_source3_dq` của S8 (0.2) | `test_dbt_fee.py` 9 passed; `test_dbt_source3_dq.py` 1 passed | Đạt (2026-12-10) |
| A8 | Đo tải, chốt full-recompute hay incremental | Task 0.3, spec §7.1 | Đạt: full-recompute chịu khoảng 1 triệu attempt ở Trino cỡ dev, 11 triệu ở 5 GB/node; giới hạn chung với S6 là `stg_payment_attempt` (task riêng) |
| A9 | Chủ repo xác nhận tách lát và sửa `docs/05` | Task 0.1 | Đạt (2026-12-10) |

S9a chỉ được đổi `IN PROGRESS` thành `DONE` trong `docs/STATUS.md` khi A6 đến A8 đạt (kể cả `assert_source3_dq` của A7).

**S9b, xong khi:** KPI-FEE-01 (`fee_revenue`) và KPI-FEE-03 (`fee_margin_daily`, biên và biên % trên GMV) có mart, test D4/D5 khớp `fee_expected.csv`, và vùng thẻ đến từ SMT (decision 013). Chưa bắt đầu; phụ thuộc S2 (đang BLOCKED). Cho tới lúc đó, KPI-FEE-01 và FEE-03 chưa có.

## Global Constraints

- Không import giữa `simulator/` và `pipelines/`; giao tiếp qua file.
- Mọi so khớp hiệu lực dùng ngày VN: `CAST(ts AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date)`.
- Không bỏ im lặng capture thiếu biểu phí hoặc chi phí; gắn cờ.
- Hạt là attempt. `cost_status` lấy mốc từ `as_of` của `recon_run_input`, không dùng `current_date`.
- Model mart theo mẫu bảo vệ `execute=False` và nhánh "chưa có relation" của `recon_capture_event.sql`, kèm `-- depends_on: {{ ref('recon_run_input') }}`, để `dbt parse` trong `lake.yml` không vỡ.
- Iceberg theo mẫu `recon_capture_event`: `partitioning ARRAY['month(<ngày>)']`, PARQUET, ZSTD, 256MB. Không dùng `insert_overwrite` (không hỗ trợ Iceberg). Incremental (nếu sau này cần) là task riêng sau spike `merge` vs `delete+insert`.
- Comment và tên tiếng Anh. Không commit/push khi chưa được yêu cầu.
- Test integration: `pipelines/orchestration/dagster/tests/integration/`; unit: `.../tests/unit/`.
- Gates cuối mỗi task (`check-gates.sh` chạy ruff, test PII và `dbt parse` offline khi dbt đổi; chưa chạy test unit hay integration):
  - `scripts/check-gates.sh`
  - `uv run --project simulator pytest simulator/tests/unit -q`
  - `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit -q`
  - `cd pipelines/transform/dbt && dbt parse` (profile mẫu như `lake.yml`)
  - test integration của task, trên stack profile `lake` local.

# S9a — không cần vùng thẻ

## Task 0: Cổng (làm trước mọi task)

- [x] **0.1** (chủ repo đồng ý cả hai, 2026-12-10) Chủ repo xác nhận spec §8.7 (tách lát) và §8.8 (sửa `docs/05` theo code). Chưa xác nhận thì dừng; Task 1.2 và Task 2 đã làm trước nên đánh dấu "chờ 0.1", làm lại nếu chủ repo chọn hướng khác (vd. chi phí phụ thuộc vùng).
- [x] **0.2** (2026-12-10: S6 `test_dbt_recon.py` 22 passed; `assert_source3_dq` xanh trên dữ liệu simulator nạp thật bằng `test_dbt_source3_dq.py` 1 passed, 14 phút 51 giây, có đối chứng âm; `test_dbt_recon_history/settlement/recon_verify_lake/recon_ibis_e2e` không chạy lại vì không đổi model recon nào, kết quả 2026-12-09 còn nguyên. S3/S4 vẫn `UNVERIFIED`, không chạy: S9a phụ thuộc phần đó, xem STATUS) Chạy lại verify S6, S8 và các phần S9a dùng, ghi vào `docs/STATUS.md`. **Task 3 trở đi chỉ bắt đầu khi xanh**:
  - `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_recon.py pipelines/orchestration/dagster/tests/integration/test_recon_ibis_e2e.py pipelines/orchestration/dagster/tests/integration/test_dbt_recon_history.py pipelines/orchestration/dagster/tests/integration/test_dbt_settlement.py pipelines/orchestration/dagster/tests/integration/test_recon_verify_lake.py -q` (kỳ vọng: `N passed`, 0 failed)
  - `dbt test --select fx_rate mcc merchant_profile merchant_pricing assert_source3_dq --vars '{"ci_guards": true}'` (kỳ vọng: 0 error)
  - S3 và S4 đang `UNVERIFIED` ở STATUS: chạy `lake-integration.yml` đầy đủ (hoặc ghi rõ lát S9 phụ thuộc phần chưa kiểm).
- [x] **0.3** (2026-12-10, đo theo bậc 1x–30x, kết quả ở spec §7.1; `test_fee_load.py`) Gate **nghiệm thu S9a** (Task 4 vẫn làm được khi chưa đo, nhưng S9a không được đánh dấu xong ở STATUS cho tới khi có số đo) (đo, không đoán). `fee_cost` có hạt attempt, cỡ bảng sự thật, nên full rebuild chỉ là **tạm thời**. Ghi vào spec §7 (số đo; không phải §5): (a) tải mục tiêu do chủ repo cung cấp (attempt/ngày, số ngày lịch sử; repo chưa có con số, `docs/05` chỉ nêu cỡ sandbox); (b) cách sinh dữ liệu cỡ đó (tăng cấu hình simulator, chạy `backfill`); (c) ngưỡng đạt: thời gian `fee_dbt` nằm trong cửa sổ lịch hàng ngày và đỉnh bộ nhớ Trino dưới giới hạn compose; (d) mốc N attempt mà vượt thì chuyển incremental (task riêng: spike `merge` với `delete+insert`, tình huống merchant chuyển `is_test`, và mở rộng `recon_affected_keys` cho tín hiệu pricing/profile/fx, vì S6 đã có cơ chế này). Người cung cấp (a) là chủ repo; chưa có thì STATUS ghi "S9a chưa đo tải".

## Task 1: Quy ước và nợ kỹ thuật

- [x] **1.1** Viết `docs/06-fee-margin-rules.md` (tiếng Việt): công thức MDR và chi phí, làm tròn, quy đổi FX, `fx_surcharge_pct`, hạt attempt, `cost_status`. Thứ tự làm tròn đã chốt ở `docs/06` §3: chi phí làm tròn half-up mỗi attempt (`round_half_up(g*p/100) + f`, số nguyên); doanh thu và phụ phí FX giữ decimal, cộng theo dòng ngày rồi làm tròn một lần. Simulator và mart cùng làm theo văn bản này, không copy logic của nhau.
- [x] **1.2** `docs/decisions/015-ibis-cost-region-independent.md` (011 đã dùng ở nhánh `feat/cdc-slice-2-impl` của S2, nên trước lấy 012, sau đánh số lại thành 015 vì trùng với `012-money-event-ledger-and-fraud-ground-truth.md`): chi phí Ibis không phụ thuộc vùng, là nợ kỹ thuật, xem lại ở lát IC++; `docs/05` đã sửa theo code. Số 013 dành cho SMT ở S9b.
- [x] **1.3** `simulator/tests/unit/test_fee_d5.py` kiểm **cấu hình kịch bản** của simulator (dấu biên từng nhóm thẻ trước/sau 2026-01-01 và 2026-04-01). Đây không phải đáp án độc lập cho mart; đáp án độc lập là `fee_expected.csv` (Task 2). Bảng kết quả theo tỷ trọng thẻ (đọc từ config) còn thiếu: thêm vào spec §6 khi làm D5 ở S9b.

## Task 2: Simulator ghi đáp án chi phí

**Files:** `simulator/src/tohaku_sim/writers/answers.py`, `cli.py` (`_SETTLE_ANSWER_FILES`), `simulator/tests/unit/test_settle_faults.py`, `simulator/README.md`.

- [x] **2.1** `settle` ghi `fee_expected.csv` (cột `date_vn, merchant_id, connector, card_network, currency, gmv_minor, expected_cost_minor, file_cost_minor, file_attempts`, chỉ Ibis), tổng khớp phép tính `Decimal` độc lập theo `docs/06`. Test: `uv run --project simulator pytest simulator/tests/unit/test_settle_faults.py -q -k fee_expected` (kỳ vọng `1 passed`).
- [x] **2.2** Chỉ `expected_cost_minor` là đáp án có giá trị kiểm cách tính. `file_cost_minor` là phí đã nằm trong file nên với dòng `actual` so với nó gần như tautology: dùng nó chỉ để kiểm `fee_variance`.
- [x] **2.3** `uv run --project simulator pytest simulator/tests/unit -q` và `scripts/check-gates.sh` xanh.

## Task 3: Namespace `marts` và hạ tầng

**Files:** `pipelines/transform/dbt/dbt_project.yml`, `resources.py` (`LakeResource.namespaces`), `metrics.py` (`CHECK_LAYERS`), `checks.py`, bootstrap Lakekeeper (`maintenance.py` chưa đổi: `core` cũng không có bảo trì; quyết định cho `marts` ở Task 0.3) (`infra/services/lakekeeper/`), `pipelines/orchestration/dagster/tests/unit/test_lake_fixture.py` (hiện khẳng định `namespaces == (raw, events, core)`, phải sửa) và `tests/unit/test_marts_namespace.py` (mới).

- [x] **3.1** Khối `marts:` trong `dbt_project.yml`: `+schema: marts`, `+materialized: table`, `+on_table_exists: replace`, `+tags: ['fee']` (không dùng `recon`: `recon_dbt` chọn `tag:recon` và `recon_verify` build `tag:recon --full-refresh`, mart sẽ bị kéo vào build recon và chặn `record_recon_run`), theo đúng mẫu `connector_cost`/`settlement_line`. Mọi mart dùng chung `as_of` và `run_id` của recon (đọc `core.recon_run_input`); **không có `fee_run` và không có tín hiệu `min_changed_*`**: tính lại toàn bộ nên đổi giá, đổi hồ sơ, đổi tỷ giá, merchant lật `is_test` và dòng cũ biến mất đều tự đúng. Mỗi model có `-- depends_on: {{ ref('recon_run_input') }}` và nhánh `execute=False` theo `recon_capture_event.sql`.
- [x] **3.2** Thêm namespace `marts` ở mọi nơi liệt kê (bootstrap Lakekeeper, `LakeResource.namespaces`, bảo trì compaction/expire snapshot, dọn dẹp test). Rà `CHECK_LAYERS` và `checks.py` xem `marts` có cần data check không. Test: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit/test_lake_fixture.py pipelines/orchestration/dagster/tests/unit/test_marts_namespace.py -q` (kỳ vọng `N passed`; `marts` có prefix test như ba namespace kia).
- [x] **3.3** Test unit khẳng định `recon_dbt` không chứa model `marts/`. `record_recon_run` (`on-run-end`) đã là no-op khi `results` không có `recon_run_input` (đã đọc macro), nên `fee_dbt` không ghi watermark. `dbt parse` exit 0 (`scripts/check-gates.sh` đã chạy lệnh này khi dbt đổi).

## Task 4: `fee_cost`

**Files:** `models/marts/fee_cost.sql`, `models/marts/schema.yml`, `macros/fee_minor.sql` (đã làm tròn half-up mỗi attempt rồi cộng phí cố định, khớp `docs/06` §3 cho chi phí; kiểm lại bằng test), `tests/integration/test_dbt_fee.py`.

- [x] **4.1** Test trước trong `test_dbt_fee.py` (lệnh `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_fee.py -q`, kỳ vọng ban đầu fail, cuối `N passed`): các capture `actual`, `estimated_pending`, `estimated_missing_in_file`, `estimated_missing_tariff`, `no_cost_source` (connector khác Ibis). Chuyển trạng thái không cần attempt mới (`estimated_pending` → `estimated_missing_in_file` khi `due_date ≤ as_of`, → `actual` khi file về). Cùng đầu vào và `as_of` chạy hai lần cho cùng kết quả. Merchant lật `is_test` giữa kỳ: dòng cũ biến mất sau lần chạy kế (bảng tính lại toàn bộ). Khoá duy nhất `(connector, connector_transaction_id)`.
- [x] **4.1b** `fee_cost` có hai cột phí: `expected_cost_minor` (luôn theo biểu phí `connector_cost`, làm tròn từng attempt) và `cost_minor` (phí trong file nếu `cost_status = 'actual'`, ngược lại bằng `expected_cost_minor`), cùng `file_cost_minor` (NULL khi chưa có file) và các cột chiều `merchant_id`, `card_network`, `currency`, `event_date_vn`. Test 6.3 so `expected_cost_minor` với đáp án `expected_cost_minor`, và `file_cost_minor` với `file_cost_minor` của đáp án.
- [x] **4.2** Cài đặt từ `stg_payment_attempt` (khử trùng theo `source_lsn`, loại `test_mode`, loại merchant `is_test` qua `merchant_profile` SCD2 theo ngày VN) LEFT JOIN `connector_cost` và `recon_internal`, `as_of` lấy từ `recon_run_input`.
- [x] **4.3** Nhất quán với S6, không sửa `recon_capture_event`: test khẳng định tập khoá Ibis của `fee_cost` ⊇ tập khoá của `recon_capture_event` và phần chênh chỉ là `estimated_missing_tariff`. Nếu luật chọn capture tách được thành macro dùng chung mà không đụng hành vi S6 thì tách; không thì giữ test này làm gate.
- [x] **4.4** `partial_charged` bị loại; attempt từng `charged` rồi rollback vẫn được tính, giống `recon_capture_event` (spec §9.9 đã sửa, test ghim hành vi).
- [x] **4.5** Gate hồi quy S6: `... pytest .../test_dbt_recon.py .../test_dbt_recon_history.py -q` vẫn pass.

## Task 5: `fee_variance`

**Files:** `models/marts/fee_variance.sql`, schema, `tests/integration/test_dbt_fee_variance.py`.

- [x] **5.1** Test trước (lệnh `... pytest .../test_dbt_fee_variance.py -q`, kỳ vọng ban đầu fail): chỉ ghi dòng có `|file_fee − expected_fee|` vượt ngưỡng (mặc định 1 minor unit); `variance_reason = 'other'`; `gross_mismatch` đúng; dòng `diff_type = 'both'` không vào tổng chính.
- [x] **5.2** Cài đặt từ `fee_cost` (có `merchant_id`, `card_network`, `currency`, `expected_cost_minor`, `file_cost_minor`; `recon_internal` không có các chiều này) lọc dòng `cost_status = 'actual'` và độ lệch vượt ngưỡng, kèm `gross_mismatch` lấy từ `recon_internal`; `double_fee`/`downgrade` thuộc S9b.

## Task 6: Dagster, đối chiếu đáp án chi phí, STATUS (S9a)

**Files:** `pipelines/orchestration/dagster/src/tohaku_lake/assets_dbt.py`, `definitions.py`, `metrics.py`, `tests/unit/test_dbt_schedule.py`, `tests/integration/test_dbt_fee_answers.py`, `pipelines/transform/dbt/README.md`, `docs/STATUS.md`.

- [x] **6.1** `fee_dbt` là asset riêng (tag `fee`) (`@dbt_assets(select="marts")`, translator key `marts/<model>`, pool, run tags, `dbt_vars` có `as_of`), chạy **sau** `recon_dbt` thành công: ưu tiên đặt cùng một job, bước sau chỉ chạy khi bước trước thành công (đơn giản hơn); chỉ dùng `run_status_sensor` (repo chưa có, grep trong `src` không ra) nếu cần tách lịch; lịch ngày STOPPED. Không gộp vào build recon: một test hay lỗi SQL của mart sẽ làm hỏng lần chạy và chặn `record_recon_run` (watermark S6), tức mart làm hỏng recon. Mỗi model có `-- depends_on: {{ ref('recon_run_input') }}`. Xác nhận trước: `recon_dbt` đang dùng lệnh dbt nào và `record_recon_run` chạy lúc nào (`assets_dbt.py`).
- [x] **6.2** Test unit trong `test_dbt_schedule.py` (`uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit/test_dbt_schedule.py -q`, kỳ vọng `N passed`): select gồm `marts`, key `marts/...`, và `fee_dbt` không chạy khi `recon_dbt` lỗi (kiểm chính cơ chế sensor).
- [x] **6.3** (2026-12-10: 1 passed trên stack đầy đủ + Postgres OLTP như CI; so theo từng tiền tệ gốc; test FX dời sang S9b (Task 9.1) vì `fee_cost` chưa quy đổi VND) `test_dbt_fee_answers.py`: chạy `tohaku-sim settle` cấu hình nhỏ, nạp, chạy dbt, so từng dòng `fee_cost` gộp theo ngày với `expected_cost_minor` của `fee_expected.csv` (sai số 0). Đối chiếu `fee_variance` tổng với `file_cost_minor − expected_cost_minor` của đáp án (kiểm lỗi cài sẵn ở mức tích hợp). Test FX riêng với tỷ giá cố định (đáp án chỉ ở tiền tệ gốc).
- [x] **6.4** Tài liệu mart ở `pipelines/transform/dbt/README.md` (cột, dấu, giới hạn: Ibis, blended, bỏ `partial_charged` và attempt rollback, chưa phí refund/chargeback). Cập nhật `docs/STATUS.md` dòng S9a với lệnh đã chạy thật.
- [x] **6.5** (chạy trong `test_cost_status_of_each_case`) `dbt test --select marts --vars '{"ci_guards": true}'` và toàn bộ gates xanh; ghi output vào PR.

# S9b — cần vùng thẻ (sau S9a)

> **Phụ thuộc và phạm vi nghiệm thu:** SMT (Task 7) sửa ingestion của S2, đang `BLOCKED` ở `docs/STATUS.md` (CDC-01..14 cần nguồn thật). S9b chỉ nghiệm thu ở mức fixture; KPI-FEE-01 và KPI-FEE-03 trên nguồn thật `BLOCKED` cùng S2. Trước khi chốt decision 013 phải tra tài liệu chính thức Kafka Connect/Debezium (SMT trích trường từ JSON-string, chạy với Avro + Schema Registry, JSON không lọt vào Kafka/DLQ/log) và dán link vào decision.

## Task 7: Decision 013 và SMT (một PR ingestion riêng, merge trước phần còn lại của S9b)

- [ ] **7.1** Rà 487 cột `column-policy.yaml` tìm cột quốc gia phát hành có sẵn (đã thấy chỉ có quốc gia merchant/billing, không đúng nghĩa); ghi kết quả vào decision.
- [ ] **7.2** `docs/decisions/013-...md`: SMT Kafka Connect trích mã alpha-2 từ `payment_method_data` (đường JSON chính xác `card.card_issuing_country_code` như simulator ghi) rồi bỏ JSON; chứng minh JSON không lọt vào Kafka, DLQ, log. Thiếu trường thì giá trị NULL và `pricing_status = 'missing_region'`.
- [ ] **7.3** Cài SMT, `column-policy.yaml`, Avro và fixture, type map; mở rộng privacy canary đúng đường SMT; `reconcile` tính lại cùng giá trị; snapshot lại dữ liệu lịch sử. Gates: test CDC (`test-stack.sh unit`) và test PII.

## Task 8: `fee_revenue`

- [ ] **8.1** Test trước (fixture nhỏ): merchant lật `is_test`; capture USD; capture 23:30 UTC ngày cuối biểu phí cũ; `pricing_model != 'BLENDED'` làm dbt test fail; khoá duy nhất `(connector, connector_transaction_id)`; join có `currency`; `pricing_status` ∈ `matched`, `missing_tariff`, `missing_region`, `non_card` (Napas + USD, `card_network` NULL). Test A6: doanh thu không đổi khi có refund; `refund_mdr_returned = true` là dbt singular test severity error, không dùng `raise_compiler_error`.
- [ ] **8.2** Cài đặt: `region_type` suy ra (`'VN'` là DOMESTIC), join `merchant_pricing` đủ khoá, macro mới `fee_decimal` (giữ decimal, vì `fee_minor()` đã làm tròn và chỉ đúng cho chi phí), `fx_surcharge_pct` khi `currency <> 'VND'`. Bảng tính lại toàn bộ như `fee_cost`.

## Task 9: `fee_margin_daily`

- [ ] **9.1** Test trước: tổng khớp mức capture; FX đúng (USD cent / 100 × rate), fallback ≤ 7 ngày rồi `fx_status = 'stale'`; hai cột `margin_pct_of_costed_gmv` và `margin_pct_of_total_gmv`; `margin_coverage_pct`.
- [ ] **9.2** Cài đặt, khoá `[event_date_vn, merchant_id, connector, card_network, currency]`, partition `month(event_date_vn)`, tính lại toàn bộ cùng `as_of` (không cần tập ngày dựng lại).

## Task 10: Đáp án doanh thu, D5, D4, STATUS (S9b)

- [ ] **10.1** Mở rộng `fee_expected.csv` với `revenue_minor` và `margin_minor`; test như Task 2.
- [ ] **10.2** D5: so dấu với bảng của `test_fee_d5.py`; kết luận kèm `margin_coverage_pct` của merchant. D4: `pytest.skip` có lý do tới khi Kestrel/Heron vào `main`, kèm `double_fee`/`downgrade` cho `fee_variance`.
- [ ] **10.3** Cập nhật `docs/STATUS.md` dòng S9b và toàn bộ gates.

## Review Focus

1. Bảng tính lại toàn bộ cùng `as_of` với recon; dòng cũ biến mất khi merchant chuyển `is_test`; khoá NULL (`card_funding`) so bằng `IS NOT DISTINCT FROM`.
2. Số đo khối lượng ở Task 0.3 làm cơ sở cho quyết định full rebuild so với incremental.
3. Join biểu phí không nhân bản dòng VND/USD; biên ngày VN đúng.
4. Capture thiếu biểu phí hoặc chi phí không bị rơi im lặng.
5. `recon_capture_event` không bị sửa; test S6 xanh.
6. `marts` không chạy khi recon lỗi; chạy lại cùng `as_of` cho cùng kết quả.
