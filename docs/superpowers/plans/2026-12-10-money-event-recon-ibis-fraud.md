# Lát A: sổ sự kiện tiền, đối soát đa sự kiện, Ibis đầy đủ, fraud report — Implementation Plan

> **For agentic workers:** làm từng task theo thứ tự; mỗi task kết thúc bằng lệnh kiểm chứng và kết quả kỳ vọng. Steps dùng checkbox (`- [ ]`).

**Goal:** simulator sinh file và đáp án từ sổ sự kiện tiền của engine (không đọc OLTP); `core.money_event` và đối soát theo khoá `(connector, event_type, external_ref)`; Ibis đủ loại dòng `05` §7.1, D3, `unit_x100`; fraud report đi trọn tới `core.fraud_report`; hợp đồng `settlement_line` v2 và `connector_cost` v2 đủ cho Lát B.

**Spec:** `docs/superpowers/specs/2026-12-10-money-event-recon-ibis-fraud-design.md`. **Phương án và review:** `docs/research/2026-12-10-input-flows-completion-options.md`. **Lát kế tiếp:** `docs/superpowers/plans/2026-12-10-kestrel-heron-bank-statement.md`.

**Tech Stack:** như S6: Python 3.12, numpy, Dagster 1.13.28, PyIceberg 0.12.0, dbt-trino 1.11.0, Trino 484, Lakekeeper.

## Global Constraints

- Branch riêng cho lát (ví dụ `feat/money-event-recon`), cắt từ nhánh chứa S6, S8. Không đụng remote `origin` của khách; không commit hay push khi chưa được yêu cầu (`AGENTS.md`).
- Simulator và `pipelines/` không import lẫn nhau (`banned-api` trong `pyproject.toml`); pipeline không đọc `.data/answers/`.
- Mỗi model dbt mới hoặc đổi logic có test tích hợp chạy hai lần liền, lần hai không đổi kết quả (`AGENTS.md` quy tắc 7; mẫu `test_second_run_without_new_input_merges_zero_rows`).
- Trước khi báo xong mỗi task: `scripts/check-gates.sh` xanh.
- Không đổi định dạng mã phía connector trong OLTP (spec §1).
- `raw` chỉ ghi thêm (`decisions/009`).

## Review Focus

1. Sổ sự kiện và `core.money_event` cùng luật "lần đầu đạt trạng thái", cùng luật `capture_method`, cùng loại sandbox (Task 2, 8, 13).
2. Incremental = full-refresh sau khi đổi khoá; "phiên bản đầu tiên" của dispute nhiều phiên bản không trượt qua các run (Task 8, 9, 13).
3. Bảng điều phối landing không làm rỗng bốn bảng S8 (Task 6).
4. Tiến hoá schema `raw.ref_connector_cost` v1 → v2 không mất cột (Task 3).

---

### Task 0: Mốc xanh trước khi đổi

- [ ] Dựng stack `lake` theo `pipelines/orchestration/dagster/README.md`.
- [ ] Chạy: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/{test_dbt_settlement,test_dbt_recon,test_dbt_recon_history,test_recon_verify_lake,test_recon_ibis_e2e,test_reference_source_3_lake}.py -q`
- [ ] Thêm: `TOHAKU_TEST_OLTP_DSN=... uv run --project simulator pytest simulator/tests -q` (S1) và `.../tests/integration/test_dbt_events.py` (S4).
- [ ] Kỳ vọng: tất cả passed, 0 skipped. Ghi ngày và số test vào `docs/STATUS.md` (S1, S4, S6, S8). Đỏ thì dừng lát, ghi `BLOCKED` và nguyên nhân.

### Task 1: Ghi quyết định

**Files:** `docs/decisions/011-multi-event-recon-key.md`, `docs/decisions/012-money-event-ledger-and-fraud-ground-truth.md` (mẫu của `010`); `docs/05-fake-data-rules.md` thêm đoạn [bổ sung] ở §7.2 (phí refund, chargeback, payout theo tiền tệ) và §7.4 (fraud ground truth tối thiểu, đơn vị `amount`) trỏ tới `012`.

- [ ] Viết theo spec §12; nêu phương án bị loại (tài liệu phương án Q1–Q3, P2/P5/P6).
- [ ] Kiểm: `grep -n "012" docs/05-fake-data-rules.md` có 2 dòng; `ls docs/decisions/01[12]-*.md` có 2 file.

### Task 2: Sổ sự kiện tiền và `money-log` (simulator)

**Files:** `simulator/src/tohaku_sim/ledger/money_events.py` (mới), `engine.py` (truyền `on_event`, `on_day_done`), `cli.py` (lệnh `money-log`, `backfill` ghi sổ), `writers/answers.py` (`schema_version`), `simulator/README.md` (bảng §3.1 của spec). Test: `simulator/tests/unit/test_money_events.py`, `simulator/tests/integration/test_money_log_equivalence.py`.

- [ ] Test trước (đỏ): chuỗi sự kiện tự dựng cho từng dòng bảng §3.1: attempt `charged` (`automatic`), `manual_multiple` 3 capture, attempt bị lùi `charged → authorized → charged`, refund `failure` rồi refund thứ hai `success`, dispute `pre_dispute → dispute → challenged → won` (≥ 4 phiên bản), attempt qua MCA `test_mode`. Kỳ vọng đúng số dòng, đúng `external_ref`, `parent_ref`, dấu, `event_at_utc` là lần đầu; sandbox không có dòng.
- [ ] Test bất biến: `manual_multiple` mà attempt `charged` trước `captures` ⇒ exception.
- [ ] Cài đặt; ghi `.data/answers/money_events/<date>.csv.gz` qua file tạm + `os.replace`, `gzip.GzipFile(mtime=0)`; bố cục đáp án theo thư mục (spec §3.1); `duplicate_charges.csv`.
- [ ] Test tương đương: `backfill` 3 ngày rồi `money-log` cùng seed ⇒ sổ giống từng byte; backfill chia hai đoạn (resume) ⇒ sổ giống chạy một lần.
- [ ] Test `schema_version`: đọc đáp án `schema_version = 1` bằng hàm đọc v2 ⇒ lỗi rõ ràng (fail-fast).
- [ ] Kiểm: `TOHAKU_TEST_OLTP_DSN=... uv run --project simulator pytest simulator/tests/unit/test_money_events.py simulator/tests/unit/test_answers.py simulator/tests/integration/test_money_log_equivalence.py -q` ⇒ passed, 0 skipped (test tích hợp tự `skip` khi thiếu DSN, `simulator/tests/integration/conftest.py:11-13`). Đo dung lượng và thời gian `money-log` 1 tháng, ghi vào "Findings khi xây" của spec.

### Task 3: `connector_cost` v2, luật khớp biểu phí, tiến hoá schema `raw`

**Files:** `simulator/src/tohaku_sim/world/connector_cost.py` (cột mới, `match_cost` theo luật spec §3.3), `writers/landing.py` (header v2); `pipelines/.../landing/reference.py:20` (`EXPECTED_HEADERS` v2), `landing/store.py` (`ensure_tables` gọi `update_schema().union_by_name`, `append_rows` lỗi khi dòng có cột ngoài schema); `pipelines/transform/dbt/models/core/connector_cost.sql`, `schema.yml`. Test: `simulator/tests/unit/test_connector_cost.py`, `pipelines/.../tests/unit/test_landing_reference.py`, `pipelines/.../tests/integration/test_landing_lake.py` (ca v1 → v2).

- [ ] Test đơn vị luật khớp: dòng cụ thể thắng wildcard; hai dòng cùng mức cụ thể ⇒ lỗi; `IC_PLUS_PLUS` tổng ba thành phần = `expected_fee_pct`.
- [ ] Test parser: header v1 ⇒ `RejectedFile("schema_mismatch")`.
- [ ] Test tích hợp: tạo `raw.ref_connector_cost` v1, nạp file v2 ⇒ cột `chargeback_fee_minor`, `day_cutoff_tz` khác NULL ở dòng mới; dòng cũ NULL.
- [ ] dbt test mới: đẳng thức IC++ trên `core.connector_cost` (test khớp biểu phí của `money_event` nằm ở Task 8, khi bảng đã có).
- [ ] Test tích hợp mới `tests/integration/test_dbt_connector_cost.py`: `core.connector_cost` v2 chạy hai lần liền không đổi kết quả (quy tắc 7); `test_landing_lake.py`, `test_reference_source_3_lake.py` hiện có vẫn xanh với header v2.
- [ ] Kiểm: `uv run --project simulator pytest simulator/tests/unit/test_connector_cost.py -q`; `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit/test_landing_reference.py -q`; `... tests/integration/test_landing_lake.py -k schema_evolution -q` ⇒ passed.

### Task 4: File Ibis đầy đủ từ sổ

**Files:** `simulator/src/tohaku_sim/settle/plan.py` (đọc sổ, bỏ `_READ_IBIS_CAPTURES_SQL`), `settle/faults.py` (lỗi rải theo `event_type`, D3, `unit_x100`), `writers/ibis_stl.py` (`EVENT_CODES` §3.4, payout theo tiền tệ), `writers/answers.py` (`recon_breaks` v2, `scenarios.csv` có D3, `file_events` có `unit_x100`). Test: `simulator/tests/unit/test_settle_plan.py`, `test_settle_faults.py`, `test_ibis_stl.py`, `test_answers.py` (sửa); `simulator/tests/integration/test_settle_read.py` (đang kiểm việc đọc OLTP) thay bằng test khẳng định `settle` chỉ đọc sổ.

- [ ] Test: mỗi `event_type` ra đúng mã, chiều, `transaction_id`, `paypal_reference_id`, ngày quyết toán (refund T+3, chargeback/phí/hoàn T+1, dồn ngày nghỉ); phí refund 0; phí chargeback = `chargeback_fee_minor`; mỗi tiền tệ một `I0400` và footer khớp.
- [ ] Test D3: tỷ lệ dòng trễ theo tháng đúng tham số, dòng trễ ở T+5..T+7, không dòng D3 nào có lỗi cài.
- [ ] Test `unit_x100`: file 2026-08-07 mọi dòng VND × 100, footer khớp, bản sửa ngày sau.
- [ ] Test `--truncate` chỉ xoá `answers/settle/ibis/`, `landing/ibis/`, giữ `landing/reference/`; vector làm tròn phí khác tiền tệ (spec §5.2) cho hàm simulator.
- [ ] Test lặp lại: cùng seed ⇒ cùng byte; `settle` không mở kết nối Postgres (patch `psycopg.connect` để raise).
- [ ] Kiểm: `uv run --project simulator pytest simulator/tests/unit/test_settle_plan.py simulator/tests/unit/test_settle_faults.py simulator/tests/unit/test_ibis_stl.py simulator/tests/unit/test_answers.py -q` ⇒ passed.

### Task 5: Fraud ground truth và file fraud report

**Files:** `simulator/src/tohaku_sim/rng.py` (`Domain.FRAUD = 5`), `simulator/src/tohaku_sim/settle/fraud.py` (mới), `writers/fraud_report.py` (mới), `writers/answers.py` (`fraud_labels.csv`, `fraud_reports_expected.csv`), `config.py` (`p_nd`, tỷ lệ 0,7), `cli.py` (`settle` sinh fraud report). Test: `simulator/tests/unit/test_fraud_report.py`.

- [ ] Test: F_d đúng tập dispute `is_fraud_reason`; khoá RNG theo `sha256(payment_id)` (đổi cửa sổ không đổi nhãn của đơn chung); ngày report trong [capture+5, capture+60] và trước ngày mở dispute; tỷ lệ report không dispute trong [0,25; 0,35] trên 6 tháng; lỗi file cài (1 gửi lại, 1 muộn, 5 dòng hỏng) có trong `file_events.csv`.
- [ ] Kiểm: `uv run --project simulator pytest simulator/tests/unit/test_fraud_report.py -q` ⇒ passed.

### Task 6: Bảng điều phối landing và parser fraud report

**Files:** `pipelines/.../landing/ingest.py` (bảng điều phối, quét mọi thư mục con, `unknown_source`), `landing/fraud_report.py` (mới, parser thuần), `landing/store.py` (`raw.fraud_report_line`), `assets_landing.py` (asset key `raw/fraud_report_line`), `models/landing_sources.yml`. Test: `tests/unit/test_landing_ingest.py`, `tests/unit/test_landing_fraud_report.py`, `tests/integration/test_landing_lake.py`, `tests/integration/test_reference_source_3_lake.py`.

- [ ] Test: thư mục lạ ⇒ một bản ghi `rejected/unknown_source`, file sau vẫn nạp; reference vẫn ghi `connector = ref_<kind>`; header fraud report sai ⇒ `schema_mismatch`; dòng hỏng ⇒ ghi nguyên văn, `bad_row_count`.
- [ ] Test hồi quy S8: sau khi đổi, số dòng `core.fx_rate`, `mcc`, `merchant_profile`, `merchant_pricing` bằng mốc 375 / 981 / 33 / 504 (`docs/STATUS.md` S8) trên cùng bộ file tham chiếu.
- [ ] Kiểm: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit -k landing -q`; `... tests/integration/test_reference_source_3_lake.py tests/integration/test_landing_lake.py -q` ⇒ passed.

### Task 7: `core.settlement_line` v2 và staging khoá

**Files:** `models/core/stg_ibis_settlement_line.sql` (bảng mã §3.4, cột v2, payout theo tiền tệ), `settlement_line.sql`, `settlement_line_rejected.sql` (mới, view), `stg_settlement_keys.sql` (mới, `view`; chỉ dùng `ephemeral` nếu đã kiểm trên dbt-trino 1.11.0), `schema.yml`. Hai view mới miễn quy tắc 7 vì không lưu trạng thái; `settlement_line` có ca chạy hai lần. Test: `tests/integration/test_dbt_settlement.py`.

- [ ] Test: số dòng hợp lệ của batch hiện hành ở `raw.ibis_stl_line` = `settlement_line` + `settlement_line_rejected` (không mất dòng).
- [ ] Test: mỗi mã ra đúng `event_type`, dấu, `external_ref`, `parent_ref`; mã lạ vào `settlement_line_rejected` và test `WARN`; cột Ibis không có là NULL; `batch_net_equals_payout` không còn `WARN` trên ngày có USD; chạy hai lần không đổi.
- [ ] Kiểm: `dbt parse` (qua `scripts/check-gates.sh`); `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_settlement.py -q` ⇒ passed.

### Task 8: Đổi khoá đối soát nguyên khối: `money_event`, `recon_*`, watermark theo bảng

Gộp Task 8 và 9 cũ sau plan-critic: thêm `money_event` và đổi mọi model đang `ref('recon_capture_event')` trong **cùng một task**, để không có trạng thái giữa chừng làm `dbt parse` của `scripts/check-gates.sh` hỏng.

**Files:** `models/core/money_event.sql` (mới), xoá `recon_capture_event.sql`; `recon_internal.sql`, `recon_file_line.sql`, `recon_affected_keys.sql` (nguồn khoá từ `stg_settlement_keys`, bỏ `element_at(fields, 1)`, bỏ lọc cứng `connector = 'ibis'`), `recon_status_history.sql`; `recon_run_input.sql`, `recon_run.sql`, `macros/record_recon_run.sql`, `macros/recon_helpers.sql` (watermark `source_lsn` riêng cho `stg_payment_attempt`, `stg_captures`, `stg_refund`, `stg_dispute`); `schema.yml`; `tohaku_lake/recon_verify.py` (danh sách bảng). Test: `tests/integration/test_dbt_money_event.py` (mới), `test_dbt_recon.py`, `test_dbt_recon_history.py`, `test_recon_verify_lake.py`.

- [ ] `core.recon_run` là append `full_refresh=false`, `on_schema_change` mặc định `ignore` (https://docs.getdbt.com/docs/build/incremental-models): cột watermark mới **không** tự được thêm. Đặt `on_schema_change='append_new_columns'` cho `recon_run`, sửa danh sách cột cố định ở `record_recon_run.sql`; bước chuyển đổi bảng có sẵn ghi ở runbook Task 12.
- [ ] dbt test: mọi `(connector, card_network, currency)` của `money_event` khớp đúng một dòng biểu phí.
- [ ] Test vector làm tròn phí khác tiền tệ (bảng trong `simulator/README.md`) cho macro dbt; cùng vector ở test simulator Task 4.
- [ ] Test `money_event` với fixture Avro: bảng §3.1 trên dữ liệu CDC; `manual_multiple` khoá theo `connector_capture_id`, attempt thường theo `connector_transaction_id`; sandbox bị loại; Kestrel, Heron không có biểu phí ⇒ không có dòng; dispute ≥ 3 phiên bản đến qua hai run ⇒ `event_at_utc` không đổi; `due_date` theo `day_cutoff_tz` và lịch; merchant trong 90 ngày từ `onboarded_on` ⇒ `new_merchant_delay_days` (fixture `merchant_profile` có `onboarded_on` gần ngày sự kiện); capture 00:00–06:59 VN đúng ngày; `manual_multiple` `charged` không có `captures` ⇒ test `WARN`.
- [ ] Test đối soát: chargeback, phí, hoàn cùng `connector_dispute_id` không bị `duplicate`; hai refund một phần cùng `parent_ref` ghép riêng; `payout` là `not_applicable`; dòng trùng thật vẫn `duplicate`; **refund hoặc dispute có `source_lsn` mới trong khi `payment_attempt` không có dòng mới vẫn vào tập khoá bị ảnh hưởng ở run sau**; `subject_key` mới trong lịch sử.
- [ ] Test độ hợp lý số tiền `unit_x100` (spec §5.3): fixture một file có gross VND × 100 ⇒ test `WARN` bắn; file thường ⇒ không.
- [ ] Mỗi model đổi (`money_event`, `recon_internal`, `recon_file_line`, `recon_status_history`, `recon_run_input`, `recon_run`) có ca chạy hai lần liền không đổi kết quả; incremental = full-refresh; `recon_verify_job` so đúng ba bảng mới.
- [ ] Kiểm: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/{test_dbt_money_event,test_dbt_recon,test_dbt_recon_history,test_recon_verify_lake}.py -q` ⇒ passed, 0 skipped.

### Task 9: (gộp vào Task 8)

### Task 10: `core.fraud_report` và asset Dagster

**Files:** `models/core/fraud_report.sql` (mới, tag `fraud`), `schema.yml`, `tohaku_lake/assets_dbt.py` (asset `fraud_dbt` chạy sau `landing_ingest`; `lake_dbt` đổi `exclude="tag:recon tag:fraud"` để không hai asset cùng giữ một key; translator của `fraud_dbt` `.ignore()` cập nhật CDC của `stg_payment_attempt` như `ReconTranslator`, `assets_dbt.py:147-164`), `checks.py` (độ tươi fraud report, `WARN`), `metrics.py`. Test: `tests/integration/test_dbt_fraud_report.py` (mới), `tests/unit/test_dbt_schedule.py` (sửa: asset và điều kiện chạy của `fraud_dbt`).

- [ ] Xác minh API `AutomationCondition` ở Dagster 1.13.28 (spec §11 mục 6); ghi link vào "Findings khi xây".
- [ ] Test `test_dbt_schedule.py`: không key nào thuộc hai asset dbt; `fraud_dbt` không chạy khi chỉ CDC đổi.
- [ ] Test: file gửi lại không nhân dòng; `report_id` lặp giữ bản mới nhất; `link_status = unmatched` khi không có attempt; chạy hai lần không đổi.
- [ ] Kiểm: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_fraud_report.py pipelines/orchestration/dagster/tests/unit/test_dbt_schedule.py -q` ⇒ passed.

### Task 11: Compaction cho bảng `core` của đối soát

**Files:** `tohaku_lake/maintenance.py` (hiện `optimize_sql` chỉ nhận layer `raw`, `events` và `raise ValueError` với layer khác, `maintenance.py:50-66`), `tests/unit/test_maintenance_sql.py`.

- [ ] Thêm layer `core` cho `money_event` (`month(event_date_vn)`), `recon_internal` (`month(due_date)`), `recon_file_line` (`month(settlement_date)`), `recon_status_history` (`month(computed_at)`): `optimize` chỉ trên partition tháng hiện tại và tháng trước (predicate theo đúng cột partition từng bảng); `expire_snapshots` cùng ngưỡng giữ snapshot đang dùng cho `events`.
- [ ] Test mới `test_optimize_sql_core_recon_tables`: câu SQL đúng bảng, đúng predicate từng bảng; layer lạ vẫn `ValueError`.
- [ ] Kiểm: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit/test_maintenance_sql.py -k core_recon -q` ⇒ 1 passed; sau Task 13 chạy job `maintenance` một lần trên stack `lake`, số file của `recon_internal` giảm, ghi vào "Findings khi xây".

### Task 12: Runbook chuyển đổi

**Files:** `pipelines/transform/dbt/README.md` (mục "Đổi khoá đối soát"), `scripts/` không thêm gì mới nếu lệnh dbt đủ.

- [ ] Viết các bước spec §6: đổi tên `core.recon_*` (gồm `recon_run`, `recon_capture_event`) sang `_v1`, dựng `recon_run` mới với cột watermark theo bảng, chuỗi `as_of` hằng tháng, `--full-refresh` vào `core_verify` để so.
- [ ] Chạy runbook trên stack local, namespace mặc định đã nạp bằng `tohaku-sim backfill` cửa sổ 2026-01-01 → 2026-03-31 và `settle` **phiên bản trước lát**, rồi nâng code. Kỳ vọng: so `core_verify` với bảng chính 0 sai khác; ghi thời gian mỗi run vào "Findings khi xây".

### Task 13: Test toàn tuyến và cập nhật trạng thái

**Files:** `tests/integration/test_money_event_recon_e2e.py` (mới), `test_recon_ibis_e2e.py` (đổi sang đáp án v2, cửa sổ ngắn cho PR), `.github/workflows/lake-integration.yml` (thêm test mới), `docs/STATUS.md` (thêm lát, S6 về `UNVERIFIED` tới khi có bằng chứng mới), `README.md`.

- [ ] Đo hiệu năng spec §5.1 trên cửa sổ 9 tháng của test này (thay cho 12 tháng; ghi ở "Findings khi xây" kèm ước lượng tuyến tính cho 12 tháng).
- [ ] Hiện thực spec §8: cửa sổ 2026-01-01 → 2026-09-30, `as_of` cuối mỗi tháng tới 2026-10-31, các khẳng định A10, sandbox, `unit_x100`, D3, fraud report, incremental = full-refresh.
- [ ] Kiểm: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_money_event_recon_e2e.py -q` ⇒ passed; recall và báo nhầm in ra, ghi vào `docs/STATUS.md` kèm ngày.
- [ ] `scripts/check-gates.sh` xanh; bàn giao theo `AGENTS.md` (file đã đổi, test đã chạy, phần còn `BLOCKED`).
