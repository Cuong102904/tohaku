# Tầng phân tích refund, dispute và chargeback (S12): kế hoạch thực hiện

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Xây hai fact `fct_refund` và `fct_dispute`, năm view `kpi_disp_01..05`, view `dispute_work_list`, job `disp_dbt_job` chạy hằng ngày. Mọi ô KPI được kiểm bằng đáp án độc lập của simulator.

**Architecture:**
- Fact là table dựng lại toàn bộ. Fact gom theo khóa trên `stg_refund` và `stg_dispute`: trạng thái hiện tại lấy bằng `max_by(…, source_lsn)`, các mốc thời gian lấy bằng `min_by(modified_at, source_lsn) FILTER (…)`. Mọi phiên bản sau 00:00 VN của ngày `as_of + 1` bị cắt bỏ.
- View KPI chỉ đọc fact.
- Simulator ghi lại mọi phiên bản refund và dispute, cùng phí chargeback có trong file settlement. Helper ở phía test tính lại từng ô KPI bằng Python thuần.

**Tech Stack:** dbt-trino, Iceberg, Dagster (`dagster-dbt`), Python 3.13, pytest, uv.

**Spec:** `docs/superpowers/specs/2026-12-15-disp-analytics-design.md`

## Global Constraints

- Comment, docstring và tên trong code viết bằng tiếng Anh. Tài liệu trong `docs/` viết tiếng Việt.
- Commit không có dòng `Co-Authored-By` hay dòng attribution nào. Chỉ push lên remote `customer`, không bao giờ đụng `origin`. Không commit hay push khi chưa được yêu cầu.
- Simulator và `pipelines/` không import lẫn nhau. Ranh giới này do `banned-api` chặn. Hai bên chỉ trao đổi qua file trong `answers/`.
- Mọi ngày là ngày VN `Asia/Ho_Chi_Minh`. Ngày báo cáo là biến dbt `as_of` (YYYY-MM-DD). Model không đọc đồng hồ hệ thống.
- Điểm cắt là `modified_at < (as_of + 1 ngày) 00:00 VN`, so sánh ở UTC.
- Mốc thời gian của mỗi trạng thái là `modified_at` của phiên bản **đầu tiên** đạt trạng thái đó, xếp theo `source_lsn`.
- Loại khỏi mọi fact:
  - merchant có `is_test` vào ngày của sự kiện (SCD2, `core.merchant_profile`);
  - connector account có `test_mode`;
  - phiên bản là tombstone (`is_deleted`).
- Ngưỡng chargeback là biến dbt: `disp_warning_rate` (mặc định `0.0065`) và `disp_breach_rate` (mặc định `0.009`).
- KPI-02 tính theo tháng VN mà vụ việc lên stage `dispute`.
- Tỷ lệ tính theo từng tiền tệ gốc. Cột tổng tiền quy về VND bằng `core.fx_rate` của ngày sự kiện, theo đúng mẫu `marts/fee_cost.sql`.
- Phí chargeback là `fee_total_minor` của dòng `chargeback_fee` trong `core.settlement_line`, nối với dispute bằng `external_ref = connector_dispute_id` (`ledger/money_events.py:284`). Dispute chưa có dòng phí thì phí là NULL và `fee_status = 'pending_file'`. Không lấy biểu phí điền vào chỗ trống.
- Mỗi model mới có test tích hợp chạy hai lần liền. Lần hai phải cho cùng nội dung từng dòng (AGENTS.md, quy tắc 7).

## Review Focus

1. Một refund `success` rồi bị UPDATE thêm lần nữa (ví dụ sửa `modified_at`): `refund_date_vn` phải giữ ngày của lần đầu đạt `success`. Test nằm ở Task 3 và Task 6.
2. Một dispute `pre_dispute` có `challenge_required_by` bị đặt lại khi lên stage `dispute`: KPI-04 phải dùng giá trị hiện tại tính tới `as_of`, không dùng giá trị cũ. Test nằm ở Task 4 và Task 6.
3. Chạy với một `as_of` nằm giữa vòng đời dispute (đã mở, chưa đóng): vụ đó vẫn là `dispute_opened` và có mặt trong `dispute_work_list`. Test nằm ở Task 7, chạy với 2 giá trị `as_of`.
4. Một ngày không có GMV nhưng có refund: tỷ lệ là NULL, không lỗi chia cho 0. Một ngày GMV nhỏ: tỷ lệ được phép lớn hơn 1. Test nằm ở Task 4.
5. Dòng `chargeback_fee` chưa về file: phí là NULL và `fee_status = 'pending_file'`. Tổng ở KPI-05 không âm thầm tính phần phí này bằng 0 mà không đánh dấu. Test nằm ở Task 1, Task 3 và Task 4.

---

### Task 1: Simulator ghi đáp án refund và dispute

**Files:**
- Create: `simulator/src/tohaku_sim/writers/disp_answers.py`
- Modify:
  - `simulator/src/tohaku_sim/cli.py`: tạo `DispCounter` cạnh `PerfCounter` (khoảng dòng 210), gọi `disp.add(ev)` trong `on_event`, gọi `disp.write(args.answers_dir)` cạnh `perf.write`, và thêm 2 tên file vào `_STALE_ANSWER_FILES`;
  - ghi thêm `disp_chargeback_fee_expected.csv` ở ba chỗ, mỗi chỗ ghi sau khi đã áp lỗi:
    - `write_kestrel_answers` (`settle/kestrel.py:553`);
    - `write_heron_answers` (`settle/heron.py:327`);
    - đoạn Ibis ghi trực tiếp trong `cli.py` (khoảng dòng 408-420).

    Một helper chung `append_chargeback_fees(answers_dir, connector, lines)` đặt trong `writers/disp_answers.py`. Nó append và loại trùng theo `(connector, connector_dispute_id)`, để chạy lại `settle` cho một connector vẫn idempotent.
- Test: `simulator/tests/unit/test_disp_answers.py`

**Interfaces:**
- Produces, tất cả trong `answers/`:
  - `disp_refund_versions.csv`: mỗi phiên bản refund là một dòng. Cột:
    `schema_version, merchant_id, refund_id, payment_id, attempt_id, connector, merchant_connector_id, currency, refund_amount, refund_status, refund_reason, at_utc` (ISO-8601 UTC).
  - `disp_dispute_versions.csv`: mỗi phiên bản dispute là một dòng, lấy giá trị **sau khi** áp UPDATE. Cột:
    `schema_version, dispute_id, connector_dispute_id, merchant_id, payment_id, attempt_id, connector, merchant_connector_id, dispute_currency, dispute_amount, dispute_stage, dispute_status, connector_reason_code, challenge_required_by_utc, at_utc`.
  - `answers/settle/disp_chargeback_fee_expected.csv`. Cột:
    `schema_version, connector, connector_dispute_id, fee_minor, fee_currency, settlement_date`.
    Lấy từ dòng `chargeback_fee` **đã ghi vào file**, tức là sau khi áp lỗi cài sẵn. Một dòng bị bỏ khỏi file thì không có ở đây.
  - Class `DispCounter`:
    - `DispCounter.add(ev: Event) -> None`: bỏ qua mọi bảng khác `refund` và `dispute`. Gộp UPDATE vào trạng thái đang có của khóa rồi ghi ra một phiên bản đầy đủ.
    - `DispCounter.write(answers_dir: Path) -> None`.

- [ ] **Step 1: Viết test hỏng.**
  - `test_refund_versions_merge_updates`: một INSERT `pending` cộng một UPDATE `success` cho ra 2 dòng. Dòng 2 có `refund_status == "success"` và giữ `refund_amount` của dòng 1.
  - `test_dispute_pre_dispute_resets_challenge`: chạy `schedule_dispute_events` với seed cố định, buộc `pre_dispute_share=1` và `pre_dispute_escalate_share=1`. Dòng có `dispute_stage == "dispute"` phải có `challenge_required_by_utc` khác dòng đầu.
  - `test_ignores_other_tables`: một Event của bảng `payment_attempt` không tạo ra dòng nào.
  - `test_fee_answer_skips_dropped_line[ibis|kestrel|heron]`: khi lỗi cài sẵn bỏ một dòng `chargeback_fee` khỏi file, `connector_dispute_id` đó không có trong CSV. Các dòng còn lại có `fee_minor` bằng phí trong file.
- [ ] **Step 2: Chạy và xem test hỏng.** `uv run --project simulator pytest simulator/tests/unit/test_disp_answers.py -q`. Mong đợi: FAIL vì không có module.
- [ ] **Step 3: Viết `DispCounter`.** Mẫu ghi file theo `writers/perf_answers.py` (`csv.writer`, `SCHEMA_VERSION`). Sau đó viết phần ghi phí chargeback trong bước `settle`.
- [ ] **Step 4: Chạy lại test.** Unit simulator phải xanh hết: `uv run --project simulator pytest simulator/tests/unit -q`.
- [ ] **Step 5: Commit** với message `feat(sim): write refund and dispute version answers for S12`.

### Task 2: Seed lý do dispute

**Files:**
- Create: `pipelines/transform/dbt/seeds/dispute_reason.csv`. Cột: `connector,connector_reason_code,reason_category,is_fraud`. Có 18 dòng, chép tay theo `world/dispute_reasons.py` `CATALOG` và `docs/05` §6.
- Test: `simulator/tests/unit/test_dispute_reason_seed.py`

- [ ] **Step 1: Viết test.** `test_seed_matches_catalog` đọc file CSV bằng đường dẫn `Path(__file__).parents[3] / "pipelines/transform/dbt/seeds/dispute_reason.csv"`, rồi khẳng định tập `(connector, code, category, is_fraud)` bằng đúng tập lấy từ `CATALOG`.
- [ ] **Step 2: Chạy và xem test hỏng** (chưa có file). Sau đó tạo seed và chạy lại cho PASS.
- [ ] **Step 3: Kiểm parse.** `scripts/check-gates.sh` phải pass, trong đó `dbt parse` exit 0.
- [ ] **Step 4: Commit** với message `feat(dbt): dispute reason seed checked against the simulator catalog`.

### Task 3: `fct_refund` và `fct_dispute`

**Files:**
- Create:
  - `pipelines/transform/dbt/models/marts/disp/fct_refund.sql`
  - `pipelines/transform/dbt/models/marts/disp/fct_dispute.sql`
  - `pipelines/transform/dbt/models/marts/disp/schema.yml`
- Modify: `pipelines/transform/dbt/dbt_project.yml`: thêm `marts: disp: +tags: ['disp']` và gắn tag `disp` cho seed `dispute_reason`. Thêm 2 biến ngưỡng.
- Test: `pipelines/orchestration/dagster/tests/integration/test_dbt_disp.py`. Task này viết phần fixture tay, Task 7 viết phần end-to-end.

**Interfaces:**
- Produces `marts.fct_refund`, partition `month(created_date_vn)`, một dòng cho mỗi `(refund_id, merchant_id)`:
  - định danh: `refund_id, merchant_id, payment_id, attempt_id, connector, merchant_connector_id, card_network`;
  - ngành hàng: `mcc`;
  - lý do và trạng thái: `refund_reason, refund_status` (trạng thái tính tới `as_of`);
  - ngày: `created_date_vn, refund_date_vn` (NULL khi chưa `success`);
  - số tiền: `currency, refund_amount_minor, refund_amount_vnd`.
- Produces `marts.fct_dispute`, partition `month(opened_date_vn)`, một dòng cho mỗi `dispute_id`:
  - định danh: `dispute_id, connector_dispute_id, merchant_id, payment_id, attempt_id, connector, card_network`;
  - lý do: `connector_reason_code, reason_category, is_fraud`;
  - trạng thái: `dispute_stage, dispute_status` (tính tới `as_of`);
  - mốc thời gian: `challenge_required_by` (giá trị hiện tại), `opened_at, dispute_stage_at, closed_at`;
  - ngày và tháng: `opened_date_vn, closed_date_vn, chargeback_month_vn` (`date_trunc('month', …)`);
  - cờ: `is_chargeback`;
  - tiền tranh chấp: `dispute_currency, dispute_amount_minor, dispute_amount_vnd`;
  - phí: `chargeback_fee_minor, fee_currency, fee_status`. `fee_status` là `'from_file'`, `'pending_file'` hoặc `'not_applicable'`. Giá trị `'not_applicable'` dành cho vụ chưa bao giờ là chargeback.
- Card network lấy bằng join `stg_payment_attempt` theo `(attempt_id, merchant_id)`, chọn phiên bản mới nhất.

- [ ] **Step 1: Viết test tích hợp hỏng.** `test_fct_dispute_milestones_and_cutoff` nạp các phiên bản viết tay vào `events.dispute` theo cách của `test_dbt_recon_mart.py`. Khẳng định:
  - một vụ `pre_dispute` → `dispute` → `dispute_challenged` → `dispute_won` có `dispute_stage_at` bằng giờ của phiên bản lên stage `dispute`, và `closed_at` bằng giờ `won`;
  - khi `as_of` là ngày nằm trước `won`, cùng vụ đó có `dispute_status = 'dispute_challenged'` và `closed_at IS NULL`;
  - vụ không có dòng phí có `fee_status = 'pending_file'` và `chargeback_fee_minor IS NULL`.

  `test_fct_refund_first_success_date` khẳng định một refund `success` bị UPDATE lại ngày hôm sau vẫn giữ `refund_date_vn` của lần đầu.

  `test_second_run_unchanged`: build `tag:disp` hai lần, nội dung `fct_*` giống nhau từng dòng.
- [ ] **Step 2: Chạy và xem test hỏng.** Cần stack `lake`. Lệnh: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_disp.py -q -k "milestones or first_success or second_run"`. Mong đợi: FAIL vì model không tồn tại.
- [ ] **Step 3: Viết hai model.**
  - Đầu file gọi `{%- set _ = require_as_of() -%}`.
  - Lọc `is_test` và `test_mode` theo mẫu `marts/perf/fct_payment_attempt.sql`.
  - Quy VND theo mẫu `marts/fee_cost.sql`.
  - Trong `schema.yml`, đặt test `unique` và `not_null` trên khóa. Thêm test singular `pipelines/transform/dbt/tests/assert_refund_le_captured.sql`: tổng refund `success` của mỗi `attempt_id` không vượt tổng `amount_minor` của các dòng `settled` trong `core.money_event` của attempt đó. Dự án không có `dbt_utils`.
- [ ] **Step 4: Chạy lại test cho PASS.** Chạy từng file một.
- [ ] **Step 5: Commit** với message `feat(dbt): fct_refund and fct_dispute with as_of cut-off (S12)`.

### Task 4: View KPI và danh sách công việc

**Files:**
- Create, trong `pipelines/transform/dbt/models/marts/disp/`:
  - `kpi_disp_01.sql` … `kpi_disp_05.sql`
  - `dispute_work_list.sql`
- Modify: `marts/disp/schema.yml`

**Interfaces.** Mỗi view có `numerator` và `denominator` (để test cộng lại được) và một cột tỷ lệ bằng `numerator / NULLIF(denominator, 0)`.

| View | Khóa nhóm | Tử số / mẫu số và các cột khác |
|---|---|---|
| `kpi_disp_01` | `refund_date_vn, merchant_id, mcc, refund_reason, currency` | `refund_amount_minor` / `gmv_minor`, kèm `refund_count` / `capture_count` |
| `kpi_disp_02` | `chargeback_month_vn, merchant_id, card_network` | `chargeback_count` / `capture_count`, kèm `level` ∈ {`ok`, `warning`, `breach`} |
| `kpi_disp_03` | `closed_month_vn, merchant_id, connector, reason_category` | `won` / (`won` + `lost`); `accepted` / `closed` |
| `kpi_disp_04` | một dòng cho `as_of` | `due_in_3d_count`, `expired_count` |
| `kpi_disp_05` | `closed_month_vn, merchant_id, reason_category` | `lost_amount_vnd`, `chargeback_fee_vnd`, `fee_pending_count` |
| `dispute_work_list` | một dòng cho mỗi vụ | vụ thuộc `due_in_3d`, kèm `days_left` |

Định nghĩa chi tiết:
- **GMV và `capture_count` (KPI-01, KPI-02):** lấy từ `core.money_event` với `event_type = 'settled'`. `event_date_vn` là ngày VN của phiên bản `charged` đầu tiên (`money_event.sql:159-187, 271`).
  - GMV là tổng `amount_minor`.
  - `capture_count` = `count(DISTINCT attempt_id)`: với `manual_multiple`, một payment có nhiều dòng `settled`, nhưng đếm là 1 giao dịch.
  - KPI-02 chỉ tính giao dịch thẻ bằng điều kiện `card_network IS NOT NULL`, và nhóm theo `card_network`.
  - Ngày cũ có thể bị tính lại khi một phiên bản `charged` đến muộn. Đây là hành vi đúng (spec §6).
- **`due_in_3d` (KPI-04):** `dispute_status = 'dispute_opened'` **và** `challenge_required_by` lớn hơn hoặc bằng `cutoff` **và** nhỏ hơn `cutoff + 3 ngày`, với `cutoff` = 00:00 VN của `as_of + 1` (spec §6).
- **`expired_count` (KPI-04):** số vụ có `dispute_status = 'dispute_expired'` và `closed_date_vn` thuộc tháng của `as_of`.
- **`closed` (KPI-03):** tập trạng thái {won, lost, accepted, expired, cancelled}.
- **`lost_amount_vnd` (KPI-05):** tổng `dispute_amount_vnd` của các vụ lost, accepted và expired, cộng `chargeback_fee_vnd`.

- [ ] **Step 1: Viết test hỏng** trong `test_dbt_disp.py`:
  - `test_kpi04_uses_reset_deadline`: vụ `pre_dispute` có hạn cũ nằm trong 3 ngày, nhưng hạn mới (sau khi lên stage `dispute`) nằm ngoài 3 ngày, thì không có trong `dispute_work_list`.
  - `test_kpi01_zero_gmv_is_null`: một ngày có refund nhưng không có `settled` cho ra `refund_rate IS NULL`.
  - `test_kpi02_level`: 7 chargeback trên 1.000 capture cho ra `level = 'warning'`; 10 trên 1.000 cho ra `'breach'`.
  - `test_kpi05_flags_pending_fee`: một vụ `dispute_lost` chưa có dòng phí cho ra `fee_pending_count = 1`, và `chargeback_fee_vnd` chỉ cộng phí của các vụ đã có file.
- [ ] **Step 2: Chạy và xem test hỏng. Viết các view. Chạy lại cho PASS.**
- [ ] **Step 3: Commit** với message `feat(dbt): KPI-DISP-01..05 views and dispute work list`.

### Task 5: Job Dagster `disp_dbt_job`

**Files:**
- Modify:
  - `pipelines/orchestration/dagster/src/tohaku_lake/assets_dbt.py`: thêm `DispTranslator` (group `disp`), asset `disp_dbt` (`select="tag:disp"`, `as_of=perf_as_of()`, cùng `pool=RECON_DBT_POOL`), và `disp_dbt_job`. Thêm `tag:disp` vào `exclude` của luồng nạp tự động (dòng 119).
  - `pipelines/orchestration/dagster/src/tohaku_lake/definitions.py`: thêm `disp_dbt_daily` theo mẫu `perf_dbt_daily`, chạy sau giờ của `perf_dbt_daily`, và đăng ký asset, job, schedule.
- Test: `pipelines/orchestration/dagster/tests/unit/test_dbt_schedule.py`

- [ ] **Step 1: Viết test hỏng.**
  - `test_disp_assets_disjoint`: khóa của `disp_dbt` không giao với khóa của `perf_dbt`, `fee_dbt` và `recon_mart_dbt`.
  - `test_disp_schedule_registered`: `disp_dbt_daily` có trong `defs` và trỏ tới `disp_dbt_job`.
- [ ] **Step 2: Chạy và xem test hỏng. Viết code. Chạy lại cho PASS.** Lệnh: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit -q`.
- [ ] **Step 3: Commit** với message `feat(dagster): daily disp_dbt_job`.

### Task 6: Helper đáp án KPI

**Files:**
- Create:
  - `pipelines/orchestration/dagster/tests/support/disp_expected.py`
  - `pipelines/orchestration/dagster/tests/unit/test_disp_expected.py`

**Interfaces:**
- Đọc 3 file của Task 1, `answers/money_events/` (ledger, sự kiện `settled` cho GMV) và seed `dispute_reason.csv`.
- `expected_facts(answers_dir: Path, as_of: date) -> tuple[list[dict], list[dict]]`: trả về `(refunds, disputes)` với đúng các cột của Task 3, trừ các cột `_vnd`.
- `expected_kpis(answers_dir: Path, as_of: date, warning: float = 0.0065, breach: float = 0.009) -> dict[str, list[dict]]`: khóa của dict là tên view, giá trị là các dòng có cùng khóa nhóm và cùng cột `numerator` / `denominator` như Task 4.
- Merchant `is_test` lấy từ `answers/reference` theo cách `recon_expected.py` đang làm.

- [ ] **Step 1: Viết test hỏng trên dữ liệu nhỏ viết tay** (thư mục tạm):
  - `test_cutoff_hides_future_versions`;
  - `test_first_success_date_kept`;
  - `test_reset_deadline_used`;
  - `test_closed_set_includes_cancelled`;
  - `test_fee_pending_when_absent`.
  Mỗi test khẳng định giá trị cụ thể của một ô.
- [ ] **Step 2: Chạy và xem test hỏng. Viết helper. Chạy lại cho PASS.**
- [ ] **Step 3: Commit** với message `test(disp): independent KPI answers from simulator files`.

### Task 7: Test toàn tuyến, bằng chứng và STATUS

**Files:**
- Modify:
  - `pipelines/orchestration/dagster/tests/integration/test_dbt_disp.py`
  - `docs/STATUS.md`: thêm dòng S12; gộp hai dòng S8 bị trùng; sửa mục "Chưa bắt đầu".
- Create: `docs/superpowers/evidence/2026-12-16-disp-analytics/README.md`

- [ ] **Step 1: Viết `test_disp_marts_match_the_simulator_answers`** theo mẫu `test_dbt_perf_answers.py`. Import `_load_world` và `_read_csv` từ `test_dbt_fee_answers`, và fixture `e2e_world` từ `test_recon_ibis_e2e`. Build `tag:disp` với hai giá trị `as_of`:
  - ngày cuối của world;
  - ngày cuối trừ 5.

  Với mỗi `as_of`, khẳng định:
  - fact khớp `expected_facts` từng dòng;
  - mọi ô của 5 view khớp `expected_kpis` (0 ô lệch);
  - lần build thứ hai cùng `as_of` cho cùng nội dung;
  - có ít nhất 1 vụ trong `dispute_work_list` ở một trong hai `as_of`, để test có nghĩa.
- [ ] **Step 2: Chạy.** `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_disp.py -q -s`. Mong đợi: tất cả PASS. Ghi lại thời gian chạy và số dòng.
- [ ] **Step 3: Chạy thật qua Dagster** như bằng chứng của S11: chạy `disp_dbt_job` hai lần. Ghi kết quả và ảnh vào thư mục evidence.
- [ ] **Step 4: Cập nhật STATUS và chạy cổng.** Ghi kết quả thật vào `docs/STATUS.md`. Chạy `scripts/check-gates.sh`, mong đợi exit 0.
- [ ] **Step 5: Commit** với message `docs(status): S12 disp analytics evidence`.
