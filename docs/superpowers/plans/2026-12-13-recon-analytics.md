# S11 Recon Analytics Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Tầng phân tích đối soát: hai fact, năm view KPI-RECON-01..05 và danh sách khoản lệch, kiểm bằng đáp án KPI độc lập của simulator.

**Architecture:** Thư mục dbt `models/marts/recon/` (tag `recon_mart`) đọc `core.recon_internal`, `core.recon_file_line`, `core.recon_bank_batch`, không tính lại trạng thái. Mọi tuổi và hạn tính theo một `report_date` = var `as_of` lấy bằng `recon_as_of(lake)`. Asset Dagster `recon_mart_dbt` chạy trong `recon_fee_dbt_job` sau `recon_dbt`, giống `fee_dbt`. Simulator ghi đủ trường theo từng khóa vào đáp án; test tự tính trạng thái và KPI kỳ vọng bằng Python từ đáp án đó (không đọc SQL), rồi so với fact và view.

**Tech Stack:** dbt-trino, Trino/Iceberg, Dagster (`dagster_dbt`), Python 3.12 simulator, pytest.

**Spec:** `docs/superpowers/specs/2026-12-13-recon-analytics-design.md` (đã duyệt 2026-12-13). Đọc kèm.

## Global Constraints

- Simulator và nền tảng không import lẫn nhau (`banned-api` trong `pyproject.toml`).
- Tag `recon_mart`, không bao giờ `recon` (mart lỗi không chặn `record_recon_run`).
- Mart không định nghĩa lại trạng thái hay việc ghép dòng; `settlement_date` lấy từ `core.recon_file_line` có `status = 'matched'`.
- Một `report_date` mỗi lần chạy = `DATE '{{ var("as_of") }}'` (qua `require_as_of()`); không dùng cột `as_of` theo dòng của core (đổi tên thành `last_evaluated_on`).
- Mọi số tiền là giá trị tuyệt đối. VND quy bằng `core.fx_rate.rate` **không trừ spread**, khóa `rate_date = <ngày>`, `base_currency = currency`, `quote_currency = 'VND'`; VND giữ nguyên; USD minor → VND = `minor / 100 * rate`, làm tròn `ROUND_HALF_UP` về số nguyên (Trino: `CAST(round(x) AS bigint)`, round của Trino là half-up cho decimal). Đáp án đọc tỷ giá từ `landing/reference/fx_rate/fx_rate_YYYYMMDD.csv` (CSV, cột `rate_date,base_currency,quote_currency,rate,source,data_origin`, `writers/landing.py:149,222`; simulator đã lấp ngày cuối tuần bằng `carry_forward`, `world/fx_rate.py:120`); nhiều file thì `rate_date` của file có stamp mới nhất thắng (như `fx_rate.sql:37`). Sự kiện quy theo `event_date_vn`, dòng chỉ phía file theo `settlement_date`.
- Đối chiếu với đáp án ở **một** `as_of` = ngày VN của lần giao file cuối cùng (`recon_meta.json`, Task 1). Lý do: tập file hiện hành của simulator (`_active_file_specs`, `answers.py:170-191`) là tập sau mọi lần giao; cắt ở một `as_of` giữa chừng phải dựng lại luật gửi lại / truncated của simulator, tức là chép logic. `as_of` giữa chừng được kiểm bằng fact so với core (Task 3), không so với simulator. Ghi giới hạn này vào spec §6.
- Nhóm tuổi: `0-2`, `3-7`, `8-30`, `>30` ngày.
- Mọi ngày theo giờ VN (`Asia/Ho_Chi_Minh`).
- Code, comment tiếng Anh; `docs/` tiếng Việt. Commit không có dòng attribution AI. Không push.
- Sau mỗi task: `scripts/check-gates.sh` exit 0, rồi commit.
- Test tích hợp chạy từng file một (stack `lake` dùng chung; không chạy song song với phiên khác).

## Review Focus

1. Khoản lệch không được core tính lại (`last_evaluated_on` cũ hơn `report_date`): tuổi phải theo `report_date`. Test ở Task 3 (`test_age_uses_report_date_not_last_evaluated_on`).
2. Dòng D3 giao muộn: ở `as_of` giữa chừng (trước ngày giao muộn, sau hạn hợp đồng) core phải báo `missing_in_file`; kiểm bằng fact so với core ở Task 3 (`test_d3_late_line_is_open_before_its_delivery`). Đáp án simulator chỉ dùng ở lần giao cuối, nơi dòng D3 là `matched` với `due_date` = hạn hợp đồng (`contract_due_date`, Task 1).
3. Sự kiện USD thiếu tỷ giá: build phải fail, không ra VND NULL im lặng. Test schema Task 3 (`not_null` có điều kiện, severity `error`).
4. Join `recon_file_line` `status='matched'` nhân bản dòng: test `unique` trên khóa của `fct_recon_event` (Task 3).
5. Dòng batch-level (`not_applicable`) lọt vào KPI phía file: test ở Task 3 (`accepted_values` trên `status` của `fct_recon_file_line`).

---

### Task 1: Simulator: đáp án đủ trường cho KPI

**Files:**
- Modify: `simulator/src/tohaku_sim/writers/answers.py:262-400` (`write_settle_answers`), `simulator/src/tohaku_sim/cli.py` (sau vòng `for c in CONNECTORS`, khoảng dòng 420)
- Test: `simulator/tests/unit/test_settle_answers_columns.py`

**Interfaces:**
- Produces (thêm cột ở **cuối**, reader `csv.DictReader` hiện có không đổi):
  - `settlement_expected.csv.gz`: `card_network` (từ `p.event.card_network`, rỗng nếu None), `settlement_date` (ngày của file hiện hành chứa dòng đầu của khóa; rỗng nếu không có), `contract_due_date` (hạn hợp đồng: `Planned.contract_due_date` nếu có, ngược lại `due_date`). `Planned` thêm field `contract_due_date: date | None = None`; `apply_d3` (`settle/faults.py:158-170`) đặt nó bằng `due_date` cũ trước khi dời.
  - `recon_breaks.csv`: `currency`, `delivered_at_utc` (của file chứa dòng lệch; rỗng khi `missing_in_file`). Tra theo `file_name` trong các spec đã giao; `currency` từ field `currency` của line (Ibis `StlLine.currency` `ibis_stl.py:69`; Kestrel/Heron xác minh bằng grep, nếu line không có field thì lấy từ `Planned.currency` cùng khóa).
  - `answers/settle/recon_meta.json`: `{"schema_version": 1, "last_delivery_vn": "YYYY-MM-DD"}` = max ngày VN của `delivered_at` trên mọi spec của cả ba connector; ghi file tạm rồi `os.replace`.

- [ ] **Step 1: Viết test hỏng**: `test_settlement_expected_has_settlement_date_and_card_network` (1 `Planned` Ibis `card_network="visa"` có dòng trong `FileSpec` ngày `2026-04-03` → `settlement_date == "2026-04-03"`, `card_network == "visa"`; 1 `Planned` không dòng → `settlement_date == ""`); `test_recon_breaks_have_currency_and_delivered_at` (`Break` `duplicate_in_file` trong file giao `2026-04-04T01:00:00Z` → `currency == "VND"`, `delivered_at_utc == "2026-04-04T01:00:00Z"`; `Break` `missing_in_file` → hai cột rỗng); `test_recon_meta_is_the_last_delivery_vn_date` (spec giao `2026-04-09T18:30:00Z` → `"2026-04-10"`, đổi sang giờ VN). Dựng fixture theo test hiện có (`grep -rn write_settle_answers simulator/tests`).
- [ ] **Step 2: Chạy** `uv run --project simulator pytest simulator/tests/unit/test_settle_answers_columns.py -q` → FAIL.
- [ ] **Step 3: Sửa writer và CLI.**
- [ ] **Step 4: Chạy lại** → PASS; `uv run --project simulator pytest simulator/tests -q` → PASS toàn bộ.
- [ ] **Step 5: Commit** `feat(s11): settlement answers carry card network, settlement date, break currency and the last delivery date`.

### Task 2: Đáp án kỳ vọng tính trong test (Python thuần)

**Files:**
- Create: `pipelines/orchestration/dagster/tests/support/recon_expected.py`
- Test: `pipelines/orchestration/dagster/tests/unit/test_recon_expected.py`

**Interfaces:**
- Consumes: thư mục `answers/settle/` (Task 1) và đường dẫn file `ref_fx_rate` trong landing.
- Produces:
  - `load_rates(landing_dir: Path) -> dict[tuple[date, str], Decimal]` (đọc CSV `ref_fx_rate` simulator đã ghi; khóa `(rate_date, base_currency)`).
  - `expected_events(settle_dir: Path, as_of: date, rates) -> list[ExpectedEvent]`, `ExpectedEvent` (dataclass): `connector, event_type, external_ref, card_network, event_date_vn, due_date, settlement_date, status, diff_kind, gross_vnd, amount_diff_abs_vnd, fee_diff_abs_vnd`.
  - `expected_file_lines(settle_dir: Path, as_of: date, rates) -> list[ExpectedLine]`: `connector, event_type, external_ref, file_name, status ∈ {missing_internal, duplicate}, settlement_date, delivered_date_vn, gross_vnd`.
  - `expected_kpis(events, lines, as_of) -> dict[str, dict[tuple, tuple]]`: khóa `recon_01..05` với grain đúng như view ở Task 4.
- Luật (độc lập với SQL): sự kiện có `file_name` trong `settlement_expected` → `matched`, hoặc `matched_with_diff` nếu khóa có break `amount_diff`/`fee_diff`/`fx_diff`/`fee_downgrade` (diff_kind theo thứ tự ưu tiên của core `both > amount > fee_downgrade > fee > fx`, `recon_internal.sql:133-141`); không có `file_name` → `missing_in_file` khi `due_date < as_of`, ngược lại `pending`; `due_date` kỳ vọng = `contract_due_date`. Dòng file: break `missing_internal` → `missing_internal`; `duplicate_in_file`/`duplicate_across_files` → `duplicate`.

- [ ] **Step 1: Viết test hỏng** với `settle_dir` dựng tay (Ibis, `as_of = 2026-04-10`, VND): A có dòng, due 04-02; B có dòng + break `amount_diff` file 101.000 / kỳ vọng 100.000; C không dòng, due 04-03, gross 200.000; D không dòng, due 04-20; dòng `missing_internal` 50.000 giao 04-02; dòng `duplicate_in_file` 30.000 giao 04-05. Khẳng định chính xác:
  - status: A `matched`, B `matched_with_diff`/`amount`, C `missing_in_file`, D `pending`.
  - `recon_01` (due_date 04-02): matched 1 / due 1; (04-03): 0 / 1; B theo due của nó.
  - `recon_02`: `missing_in_file` 200000, `amount` 1000, `missing_internal` 50000, `duplicate` 30000.
  - `recon_03`: C tuổi 7 → `3-7`; dòng `missing_internal` tuổi 8 → `8-30`; dòng `duplicate` tuổi 5 → `3-7`.
  - `test_usd_converts_with_the_rate_of_the_event_date`: 1 sự kiện USD 12.345 minor, rate 25.000 → `gross_vnd == 3086250`.
  - `test_missing_rate_raises`: sự kiện USD không có tỷ giá → `KeyError`.
- [ ] **Step 2: Chạy** `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit/test_recon_expected.py -q` → FAIL.
- [ ] **Step 3: Viết `recon_expected.py`** (stdlib `csv`, `gzip`, `Decimal`; không import `tohaku_sim`).
- [ ] **Step 4: Chạy lại** → PASS.
- [ ] **Step 5: Commit** `test(s11): independent recon KPI answers computed from the simulator answer files`.

### Task 3: dbt: hai fact

**Files:**
- Create: `pipelines/transform/dbt/models/marts/recon/fct_recon_event.sql`, `fct_recon_file_line.sql`, `schema.yml`
- Modify: `pipelines/transform/dbt/dbt_project.yml` (khối `marts:` thêm `recon: +tags: ['recon_mart']`, fact `table`, partition)
- Test: `pipelines/orchestration/dagster/tests/integration/test_dbt_recon_mart.py`

**Interfaces:**
- Produces `marts.fct_recon_event`: `connector, event_type, external_ref, parent_ref, merchant_id, card_network, currency, event_date_vn, due_date, settlement_date, status, diff_type, gross_minor, gross_vnd, amount_diff_abs_vnd, fee_diff_abs_vnd, is_due, is_open_break, age_days, report_date, last_evaluated_on`. Partition `month(due_date)`.
- Produces `marts.fct_recon_file_line`: `file_name, line_no, connector, event_type, external_ref, settlement_date, delivered_date_vn, status ∈ {matched, missing_internal, duplicate}, gross_minor, currency, gross_vnd, age_days (NULL khi matched), report_date`. Partition `month(settlement_date)`.

- [ ] **Step 1: Viết test hỏng** trong `test_dbt_recon_mart.py`, dựng world bằng `_load_world` của `test_dbt_fee_answers` rồi build recon tại `as_of` cố định (mẫu `test_dbt_perf_answers.py:41-60`), rồi `dbt build --select tag:recon_mart --vars {"as_of": ...}`:
  - `test_run_twice_gives_the_same_rows`: chạy build mart hai lần, `SELECT * ... ORDER BY` khóa của cả hai fact giống hệt (mẫu `test_dbt_perf.py:325`).
  - `test_age_uses_report_date_not_last_evaluated_on`: chạy recon ở `D`, rồi recon ở `D + 5` (không có file mới giữa hai lần), build mart → có ít nhất một dòng `is_open_break` với `last_evaluated_on = D` và mọi dòng `is_open_break` có `age_days = (D+5) − due_date`.
  - `test_report_date_not_before_last_evaluated_on`: test schema (dbt `expression_is_true` tự viết hoặc singular test) `report_date >= last_evaluated_on` trên cả hai fact.
  - `test_d3_late_line_is_open_before_its_delivery`: chọn một khóa D3 từ `settlement_expected` (`contract_due_date < due_date`), chạy recon và mart ở `as_of` = `contract_due_date + 1` → dòng fact `missing_in_file`, `is_open_break`, `age_days = 1`; ở `as_of` = ngày giao cuối → `matched`.
  - `test_event_fact_has_one_row_per_recon_internal_row`: `count(*)` bằng `core.recon_internal`.
- [ ] **Step 2: Chạy** `TOHAKU_RUN_LAKE_INTEGRATION=1 TOHAKU_TEST_OLTP_DSN=... uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_recon_mart.py -q` → FAIL (model chưa có).
- [ ] **Step 3: Viết hai model và `schema.yml`**: tests `unique` (combination) trên `(connector, event_type, external_ref)` và `(file_name, line_no)`; `accepted_values` cho `status`; `not_null` `gross_vnd` với `config: {where: "currency <> 'VND'", severity: error}` (và ngược lại VND luôn có giá trị).
- [ ] **Step 4: Chạy lại** test → PASS; `scripts/check-gates.sh` → exit 0.
- [ ] **Step 5: Commit** `feat(s11): recon facts over core recon outputs with one report date`.

### Task 4: dbt: view KPI và danh sách khoản lệch

**Files:**
- Create: `pipelines/transform/dbt/models/marts/recon/kpi_recon_01.sql` … `kpi_recon_05.sql`, `recon_break_list.sql`
- Modify: `dbt_project.yml` (các model này `+materialized: view`), `models/marts/recon/schema.yml`
- Test: `test_dbt_recon_mart.py`

**Interfaces:**
- Consumes: hai fact của Task 3.
- Produces (grain và công thức theo spec §5.3, §5.4):
  - `kpi_recon_01(due_date, connector, event_type, merchant_id, matched_count, due_count, rate, matched_vnd, due_vnd, rate_amount, report_date)`
  - `kpi_recon_02(connector, break_kind, amount_vnd, report_date)`, `break_kind ∈ {missing_in_file, missing_internal, amount, fee, duplicate}`
  - `kpi_recon_03(connector, age_band, break_count, amount_vnd, report_date)`
  - `kpi_recon_04(report_day, connector, break_kind, break_count, amount_vnd, report_date)`, `break_kind` gồm `diff_type` của core
  - `kpi_recon_05(month, connector, card_network, matched_count, avg_days, p90_days, avg_commit_days, late_rate, report_date)`; p90 bằng `approx_percentile(..., 0.9)`
  - `recon_break_list(subject, connector, event_type, external_ref, batch_id, status, diff_type, amount_minor, currency, amount_vnd, due_or_delivered_date, age_days, report_date)`, `subject ∈ {money_event, file_line, bank_batch}`; batch chỉ `missing_in_bank`, `amount_diff`.

- [ ] **Step 1: Viết test hỏng** `test_kpi_views_match_recomputed_formula`: đọc fact bằng Python, tính lại tổng từng view (mẫu `test_dbt_perf_answers.py:180-237`), khẳng định bằng nhau tuyệt đối; `test_break_list_has_every_open_break`: số dòng `subject='money_event'` bằng `count_if(is_open_break)` của fact.
- [ ] **Step 2: Chạy** → FAIL.
- [ ] **Step 3: Viết sáu view.**
- [ ] **Step 4: Chạy lại** → PASS; `check-gates.sh` exit 0.
- [ ] **Step 5: Commit** `feat(s11): KPI-RECON-01..05 views and the read-only break list`.

### Task 5: Dagster: `recon_mart_dbt` trong `recon_fee_dbt_job`

**Files:**
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/assets_dbt.py:228-288`, `definitions.py:24-140` (`metrics.py:34` liệt kê tên job; job không đổi tên nên không sửa)
- Test: `pipelines/orchestration/dagster/tests/unit/test_dbt_schedule.py`

**Interfaces:**
- Produces: `RECON_MART_TRANSLATOR` (group `recon_mart`, không automation condition, cùng kiểu `FeeTranslator`); `recon_mart_dbt` (`select="tag:recon_mart"`, `name="recon_mart_dbt"`, `pool=RECON_DBT_POOL`, vars `recon_dbt_vars(lake.schema_prefix, as_of=recon_as_of(lake))`); `recon_fee_dbt_job` selection `AssetSelection.assets(recon_dbt, fee_dbt, recon_mart_dbt).without_checks()`.

- [ ] **Step 1: Viết test hỏng** theo mẫu `test_dbt_schedule.py:196-225`: `test_recon_marts_are_their_own_asset` (keys là `marts/fct_recon_*`, `marts/kpi_recon_0*`, `marts/recon_break_list`; `recon_dbt` không có key `marts`); `test_recon_marts_have_no_automation_condition`; `test_recon_fee_job_includes_recon_marts` (graph của `recon_fee_dbt_job` chứa `core/recon_internal` và `marts/fct_recon_event`); `test_recon_mart_dbt_reads_the_as_of_of_the_latest_recon_run` (mẫu test fee cùng tên).
- [ ] **Step 2: Chạy** `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit/test_dbt_schedule.py -q` → FAIL.
- [ ] **Step 3: Thêm asset, translator, đăng ký trong `definitions.py` (`assets=[...]`).**
- [ ] **Step 4: Chạy lại** → PASS; toàn bộ unit Dagster PASS; `check-gates.sh` exit 0.
- [ ] **Step 5: Commit** `feat(s11): run the recon marts after recon in recon_fee_dbt_job`.

### Task 6: Đối chiếu đáp án, CI, tài liệu

**Files:**
- Modify: `test_dbt_recon_mart.py`, `.github/workflows/lake-integration.yml:132-137`, `docs/STATUS.md`, spec §7.2 (kết quả đo)

- [ ] **Step 1: Viết test** `test_recon_marts_match_the_simulator_answers`: `_load_world(..., source3=True)`, recon và mart ở `as_of = last_delivery_vn` (`recon_meta.json`); dùng `tests/support/recon_expected.py` (Task 2): (a) so `fct_recon_event` và `fct_recon_file_line` theo khóa (status, diff_type, VND; 0 khóa lệch, in tối đa 20 khóa lệch đầu tiên khi fail); (b) so từng ô của `kpi_recon_01..05` (count và VND chính xác; tỷ lệ sai số `≤ 1e-9`; trung bình ngày `≤ 1e-6`; p90 `≤ 1` ngày vì `approx_percentile`).
- [ ] **Step 2: Chạy** cả file `test_dbt_recon_mart.py` → PASS. Nếu lệch: tìm nguyên nhân gốc (đáp án hay mart), không nới sai số.
- [ ] **Step 3: Đo tải**: ghi thời gian bước `recon_mart_dbt` ở world 14 ngày và một world khoảng 10 lần (theo cách `test_fee_load.py`) vào spec §7.2.
- [ ] **Step 4: Thêm `tests/integration/test_dbt_recon_mart.py` vào `lake-integration.yml`; thêm dòng S11 vào `docs/STATUS.md` (lệnh, kết quả, ngày, phần chưa làm).**
- [ ] **Step 5: `check-gates.sh` exit 0; commit** `test(s11): recon marts match the simulator KPI answers; CI and status`.
