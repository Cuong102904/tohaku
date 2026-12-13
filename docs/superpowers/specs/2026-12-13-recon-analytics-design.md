# Thiết kế lát S11 — Tầng phân tích: đối soát (`marts.fct_recon_*`, `marts.kpi_recon_*`)

- **Ngày:** 2026-12-13
- **Trạng thái:** Bản nháp v2: qua hai vòng `plan-critic` (vòng 2 APPROVE); vòng 1 sửa (BLOCKER ngày báo cáo, MAJOR Dagster, ghép dòng, kiểm chứng); chờ chủ repo duyệt.
- **Tham chiếu:** [02-business-problems.md](../../02-business-problems.md) §2, §6 (KPI-RECON-01..05, §6.2 luật chung); [decisions/010](../../decisions/010-recon-incremental-and-status-history.md); spec S10 [2026-12-10-perf-analytics-design.md](2026-12-10-perf-analytics-design.md) (mẫu tầng gold); spec Lát A/B (`money_event`, Kestrel/Heron, bank statement).

## 1. Mục tiêu và lý do

Đội Tài chính / đối soát (`docs/02` §2) cần mỗi ngày trả lời: *hôm nay khớp được bao nhiêu, khoản nào lệch, lệch bao nhiêu, tồn bao lâu*. Sau Lát A và Lát B, tầng `core` đã có kết quả đối soát từng khoản cho cả ba connector (`recon_internal`, `recon_file_line`, `recon_bank_batch`), nhưng chưa có tầng phân tích: chưa có con số tổng, chưa quy VND, chưa có nhóm tuổi.

Lát này **chỉ báo cáo trên dữ liệu đang có** để chỉ ra vấn đề và chuyển cho bên khác xử lý (chủ repo chốt 2026-12-13).

## 2. Phạm vi

### Goals
1. Hai fact: `marts.fct_recon_event` (grain: một sự kiện tiền nội bộ) và `marts.fct_recon_file_line` (grain: một dòng file settlement).
2. Năm view `marts.kpi_recon_01..05`, mỗi view định nghĩa công thức của đúng một KPI một lần.
3. View `marts.recon_break_list`: danh sách khoản lệch chỉ đọc, khóa ổn định `(connector, event_type, external_ref)` để tính năng xử lý sau này join được.
4. Đáp án độc lập từ simulator ở cấp KPI, tính tại một `as_of` cho trước; test so khớp tuyệt đối.
5. Test chạy hai lần không đổi kết quả (CLAUDE.md quy tắc 7).

### Non-goals
- Đánh dấu "đã xử lý" / đóng khoản lệch, đòi tiền acquirer, bút toán điều chỉnh: tính năng khác, nguồn dữ liệu khác (chủ repo chốt 2026-12-13). Khoản lệch chỉ tự hết khi dữ liệu đổi (file đến muộn khớp).
- Chuỗi tuổi theo từng ngày trong quá khứ ("ngày 1/4 có bao nhiêu khoản > 30 ngày"): `docs/02` RECON-03 chỉ yêu cầu tại ngày báo cáo. Xem §8.
- Dashboard Metabase, cảnh báo realtime, KPI cho tầng bank statement (`docs/02` chưa định nghĩa).
- Sửa logic đối soát ở `core` (xem §7.1).

### Anti-goals
- Tính lại trạng thái đối soát trong mart. Trạng thái chỉ có một nơi định nghĩa: `core.recon_internal` / `core.recon_file_line`.
- Tính KPI từ `recon_status_history` (lý do ở §4.2).

## 3. Hiện trạng (đã đọc code)

- `core.recon_internal`: incremental merge theo `(connector, event_type, external_ref)`, chỉ giữ **trạng thái mới nhất** tính tại `reporting_date` của lần chạy (`models/core/recon_internal.sql:4`, `:128-131`). Có `event_date_vn`, `due_date`, `gross_minor`, `file_gross_minor`, `file_fee_minor`, `expected_fee_minor`, `status`, `diff_type`, `as_of`. Ghép **dòng file đầu tiên** của mỗi khóa (`match_rank = 1`, sắp theo `delivered_at, file_name, line_no`, `:57-63`). Không có cột quy VND; `fx_rate` chỉ dùng để so `fx_diff` (`:79-87`).
- `core.recon_file_line`: grain dòng file; `duplicate` khi `dup_rank > 1` cùng khóa (`recon_file_line.sql:29-32`, `:75`), `missing_internal` khi không có `money_event`, dòng cấp batch là `not_applicable`. Không có số tiền, tiền tệ hay `delivered_at`; lấy từ `core.settlement_line` theo `(file_name, line_no)`.
- `core.recon_status_history`: append, `full_refresh=false`; ghi mọi khóa ở lần chạy đầu và khóa đổi `status`/`diff_type` ở các lần sau (`recon_status_history.sql:3-4`, `:104-128`). Không có số tiền.
- `core.money_event`: có `merchant_id`, `card_network`, `currency`, `amount_minor`, `event_date_vn` (`money_event.sql:127`, `:154-155`, `:264`).
- `core.fx_rate`: tỷ giá theo `rate_date`.
- S10 (đã merge, PR #20): `models/marts/perf/`, tag `perf` theo folder; fact là `table` dựng lại toàn bộ, dim và KPI là `view` (`dbt_project.yml:96-110`); job Dagster riêng `select="tag:perf"`, tag này bị loại khỏi đường nạp eager (`pipelines/orchestration/dagster/src/tohaku_lake/assets_dbt.py:119`, `:308-326`). Dim dùng lại được: `dim_connector`, `dim_merchant`.
- Simulator ghi `answers/settle/<connector>/recon_breaks.csv`, `scenarios.csv` (`simulator/src/tohaku_sim/writers/answers.py:262-293`). Simulator **không** chia một capture thành nhiều dòng; chỉ cài dòng trùng thật `duplicate_in_file`, `duplicate_across_files` (`simulator/src/tohaku_sim/settle/faults.py:38-39`, `docs/05` §10).

## 4. Phương án

### 4.1 Cách xây

| Phương án | Cách làm | Chi phí vận hành | Rủi ro dữ liệu | Độ phức tạp |
|---|---|---|---|---|
| **A. Fact `table` + KPI `view` theo mẫu S10** *(chọn)* | Fact đọc `core.recon_*`, join thêm số tiền, VND, merchant; KPI là view trên fact | Một job dbt sau recon, dựng lại toàn bộ | Thấp: không tính lại trạng thái | Thấp |
| B. Bảng KPI vật lý dựng mỗi ngày | Như A nhưng KPI cũng là bảng | Thêm bảng phải tính lại khi file đến muộn sửa ngày cũ | Có chỗ thứ hai lệch với fact | Trung bình |
| C. Chờ S10 merge | — | — | — | Không còn lý do: S10 đã merge |
| Giữ nguyên | Tài chính tự truy vấn `core` | Không | Mỗi người tự định nghĩa công thức | — |

Khuyến nghị và chủ repo chọn: **A** (2026-12-13).

### 4.2 Nguồn của KPI theo ngày: trạng thái hiện tại, không phải history

Chủ repo chốt (2026-12-13): KPI của một ngày là **kết quả đúng nhất theo dữ liệu hiện có**, đúng `docs/02` §6.2 ("kết quả đối soát của một ngày cũ được phép thay đổi khi file đến muộn"). `recon_status_history` giữ nguyên, dùng cho audit "lúc đó hệ thống đã báo gì".

Không tính KPI từ history vì: (a) `as_of` trong history là ngày chạy, không phải ngày đổi trạng thái; bỏ chạy vài ngày thì chuyển `pending → missing_in_file` ghi sai ngày (`recon_affected_keys.sql:72-78`); (b) file đến muộn không sửa dòng history cũ; (c) dòng file bị xóa bởi `cleanup_stale_recon_file_lines` (`recon_file_line.sql:7`) không để lại dấu; (d) `--full-refresh` không reset history.

## 5. Thiết kế

Thư mục `models/marts/recon/`, tag `recon_mart` theo folder. **Không dùng tag `recon`**: `recon_dbt` chọn `tag:recon` và lỗi ở mart không được chặn `record_recon_run` (`dbt_project.yml:85-86`). Không cần sửa danh sách exclude của `lake_dbt`: nó chỉ chọn `events core`, không chọn `marts` (`assets_dbt.py:115-119`).

### 5.0 Ngày báo cáo: một ngày cho mỗi lần chạy

Cột `as_of` ở `core.recon_internal` / `recon_file_line` là ngày **tính lại gần nhất của từng khóa**, không phải ngày báo cáo: hai bảng merge theo khóa và chỉ ghi lại khóa có trong `recon_affected_keys`, mà tập này chỉ lấy lại khoản `pending` đã quá hạn, không lấy lại khoản lệch đang mở (`recon_affected_keys.sql:55-76`, `recon_internal.sql:143`). Một khoản `matched_with_diff` không bị chạm lại giữ `as_of` cũ mãi.

Vì vậy mart dùng **một** ngày báo cáo `report_date` = var `as_of` của dbt, lấy bằng `recon_as_of(lake)` (ngày của lần recon đã commit gần nhất, `assets_dbt.py:247-264`), như `fee_dbt`. Mọi `is_due`, `age_days`, nhóm tuổi tính theo `report_date`. Cột `as_of` của core đưa vào fact với tên `last_evaluated_on`, chỉ để tra cứu. Trạng thái `pending`/`missing_in_file` của core vẫn đúng tại `report_date`, vì cùng lần chạy recon vừa chuyển hết `pending` quá hạn.

### 5.1 `fct_recon_event` (table, dựng lại toàn bộ, partition `month(due_date)`)

Một dòng mỗi dòng `core.recon_internal`. Cột thêm:
- `merchant_id`, `card_network`, `currency`: join `core.money_event` theo khóa.
- `settlement_date`: join `core.recon_file_line` có `status = 'matched'` theo `(connector, event_type, external_ref)`. Dòng đó chính là dòng đầu của khóa mà `recon_internal` đã ghép (cùng thứ tự `delivered_at, file_name, line_no`: `recon_internal.sql:57-64`, `recon_file_line.sql:29-32`, `:74-78`), nên mart không định nghĩa lại việc ghép.
- `gross_vnd`, `amount_diff_abs_vnd` (`|file_gross_minor − gross_minor|`), `fee_diff_abs_vnd` (`|file_fee_minor − expected_fee_minor|`): quy VND bằng `core.fx_rate` tại `event_date_vn`, cùng quy tắc ngày tỷ giá mà recon dùng (`recon_internal.sql:86-87`). VND giữ nguyên.
- `is_due = due_date < report_date`; `is_open_break = status IN ('missing_in_file', 'matched_with_diff')`; `age_days = report_date − due_date` khi `is_open_break`.
- `report_date`, `last_evaluated_on`.

### 5.2 `fct_recon_file_line` (table, dựng lại toàn bộ, partition `month(settlement_date)`)

Một dòng mỗi dòng `core.recon_file_line` có `status IN ('missing_internal', 'duplicate', 'matched')`, join `core.settlement_line` theo `(file_name, line_no)` lấy `gross_minor`, `currency`, `delivered_at`. Cột thêm: `delivered_date_vn` (giờ VN), `gross_vnd` (tỷ giá tại `settlement_date`, ngày nghiệp vụ của dòng), `age_days = report_date − delivered_date_vn` cho dòng lệch (*quyết định của mình*: tuổi tính từ lúc pipeline biết dòng tồn tại; dòng chỉ có phía file không có hạn quyết toán).

### 5.3 View KPI

| View | Công thức (`docs/02` §6) | Grain |
|---|---|---|
| `kpi_recon_01` | Tử: `matched`; mẫu: sự kiện `is_due` (gồm `matched_with_diff`, `missing_in_file`). Theo số lượng và theo VND (`gross_vnd` nội bộ) | `due_date` × connector × event_type × merchant |
| `kpi_recon_02` | Tổng VND: `gross_vnd` của `missing_in_file` + `gross_vnd` của dòng `missing_internal` + `amount_diff_abs_vnd` + `fee_diff_abs_vnd` của `matched_with_diff` + `gross_vnd` của dòng `duplicate` | connector × loại lệch, tại `report_date` |
| `kpi_recon_03` | Khoản lệch đang mở (sự kiện `is_open_break` và dòng `missing_internal`/`duplicate`), nhóm tuổi 0–2, 3–7, 8–30, > 30; số lượng và VND | connector × nhóm tuổi, tại `report_date` |
| `kpi_recon_04` | Số khoản và VND theo loại: `missing_in_file`, `missing_internal`, `duplicate`, và `diff_type` của core (`amount`, `fee`, `fee_downgrade`, `fx`, `both`) | ngày (`due_date`, hoặc `delivered_date_vn` cho dòng chỉ phía file) × connector × loại |
| `kpi_recon_05` | Với `matched`: `settlement_date − event_date_vn` trung bình và p90; cam kết = trung bình `due_date − event_date_vn` (hạn đã tính ở core, không đọc lại hợp đồng); tỷ lệ trễ = `settlement_date > due_date` ÷ matched | connector × card_network × tháng của `event_date_vn` |

Quyết định của mình, ghi để chủ repo kiểm:
- Mọi số tiền là giá trị tuyệt đối (`docs/02` RECON-02); dấu của refund/chargeback không ảnh hưởng.
- `both` là một loại riêng ở RECON-04, đếm một lần, không cộng vào cả `amount` lẫn `fee`; RECON-02 vẫn cộng cả hai phần chênh.
- Lệch `fx`: RECON-04 đếm khoản; RECON-02 tính 0 cho khoản này (phần chênh tiền chỉ lấy ở `amount`/`both` và phần chênh phí ở `fee`/`fee_downgrade`/`both`). Đo tiền lệch do tỷ giá cần core xuất tỷ giá, để sau.
- View phụ `recon_open_item` (không phải KPI) gom mọi khoản lệch đang mở của phía sự kiện và phía file thành một dạng, để RECON-02/03/04 và `recon_break_list` cộng đúng cùng tập dòng.
- Tầng bank statement không có KPI; batch `missing_in_bank` và `amount_diff` của `core.recon_bank_batch` (cột `payout_minor`, `diff_minor`, `due_date`) vào `recon_break_list` với `subject = 'bank_batch'`.

### 5.4 `recon_break_list` (view)

Hợp ba nguồn: sự kiện `is_open_break`, dòng file `missing_internal`/`duplicate`, batch lệch. Cột: `subject`, khóa, `status`, `diff_type`, số tiền gốc và VND, `due_or_delivered_date`, `age_days`, `report_date`. Ghi chú trên view: tuổi tính theo dữ liệu, chưa trừ khoản đã xử lý ngoài hệ thống.

### 5.5 Dagster

Theo mẫu `fee_dbt`, không theo `perf_dbt` (`perf_dbt` tự lấy ngày theo đồng hồ, không nối với recon): asset `recon_mart_dbt` (`select="tag:recon_mart"`, vars `recon_dbt_vars(..., as_of=recon_as_of(lake))`, pool `RECON_DBT_POOL`), thêm vào `recon_fee_dbt_job` sau `recon_dbt` (`assets_dbt.py:267-288`). Dagster chỉ chạy bước mart khi recon thành công; mart lỗi không chặn `record_recon_run`.

## 6. Trả lời các câu hỏi thiết kế dữ liệu

- **Idempotent:** fact dựng lại toàn bộ từ `core` với một `report_date`; view không lưu gì. Chạy lại cùng `core` và cùng `report_date` cho cùng kết quả.
- **Chạy lại, backfill:** không có trạng thái riêng. Chạy lại một ngày cũ = chạy với `as_of` của ngày đó; `core` luôn là trạng thái mới nhất, nên kết quả là "ngày cũ theo dữ liệu hiện có" (đúng §4.2).
- **Dữ liệu đến muộn:** file đến muộn đổi trạng thái ở `recon_internal`; fact dựng lại nên KPI ngày cũ tự sửa. `fx_rate` đến muộn: lần chạy sau điền VND.
- **Schema đổi:** fact chọn cột tường minh.
- **Múi giờ:** mọi ngày theo giờ VN; `delivered_date_vn` đổi từ UTC sang `Asia/Ho_Chi_Minh`.
- **Thiếu tỷ giá:** test `not_null` trên các cột VND với severity `error` cho dòng có tiền tệ khác VND, để RECON-02 không hụt mà không ai thấy. GIẢ ĐỊNH: `core.fx_rate` đủ mọi ngày, kể cả cuối tuần; cần xác minh. Nếu thiếu thì sửa ở `fx_rate`, không vá trong mart.
- **Kiểm chứng và tính độc lập:** simulator ghi đủ trường theo từng khóa vào đáp án (`settlement_expected.csv.gz` thêm `card_network`, `settlement_date`; `recon_breaks.csv` thêm `currency`, `delivered_at_utc`; `recon_meta.json` với ngày giao cuối). Test tự tính trạng thái và KPI kỳ vọng bằng Python thuần từ các file đó và file tỷ giá simulator đã ghi (không đọc SQL, không import simulator), rồi so với fact theo khóa và với từng ô của năm view. Phủ RECON-01 (số lượng và VND), 02, 03, 04, 05. Dòng D3 xét theo hạn hợp đồng như `test_recon_ibis_e2e`. Giới hạn: đối chiếu với đáp án chỉ ở `as_of` = ngày giao file cuối, vì tập file hiện hành của simulator là tập sau mọi lần giao (gửi lại, truncated); `as_of` giữa chừng được kiểm bằng fact so với core.
- **Test:** `pipelines/orchestration/dagster/tests/integration/test_dbt_recon_mart.py`: (1) chạy hai lần không đổi kết quả (CLAUDE.md quy tắc 7, mẫu `test_dbt_perf.py::test_run_twice_gives_the_same_rows`); (2) mart khớp `recon_kpi_expected.csv` từng ô. Lệnh: `TOHAKU_RUN_LAKE_INTEGRATION=1 TOHAKU_TEST_OLTP_DSN=... uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_recon_mart.py -q`; kỳ vọng mọi test pass, 0 ô lệch.

## 7. Rủi ro và giới hạn đã biết

### 7.1 Quyết toán một capture thành nhiều dòng
`docs/02` §6.2 cho phép, nhưng core ghép dòng đầu và coi dòng sau cùng khóa là `duplicate`. KPI-RECON-02/04 sẽ báo nhầm "trùng" nếu acquirer thật chia dòng. Simulator không sinh trường hợp này nên dữ liệu hiện tại không sai. Chủ repo chốt (2026-12-13): **không sửa core trong lát này**; ghi giới hạn, sửa ở phần đối soát khi có nguồn thật chia dòng.

### 7.2 Tải
Fact dựng lại toàn bộ tăng tuyến tính theo lịch sử sự kiện và dòng file (không đọc view dedup nên không vướng giới hạn của `stg_payment_attempt`). Partition theo tháng như core. Đo hai bậc như S9a/S10 (world 14 ngày và một bậc khoảng 10 lần), ghi thời gian và bộ nhớ vào spec. Ngưỡng: nếu bước mart vượt thời gian của bước `recon_dbt` cùng job, chuyển fact sang incremental theo khóa trong lát riêng.

### 7.3 Khoản lệch không tự đóng
Hệ quả của non-goal: `matched_with_diff` chỉ hết khi có file mới sửa nó; tuổi tính theo `report_date` nên tăng mỗi ngày. Ghi rõ trên view.

### 7.4 Phương án đã cân nhắc: một fact chung
Gộp sự kiện, dòng file và batch thành một `fct_recon_item` có cột `subject` (gợi ý của reviewer): ít model hơn, break list chỉ là `WHERE`. Không chọn vì bảng rộng với nhiều cột NULL theo `subject`, và RECON-01/05 chỉ cần phía sự kiện. Builder có thể đổi nếu plan cho thấy gọn hơn.

## 8. Để lại cho sau
- Chuỗi tuổi theo ngày quá khứ: cần ngày giao của dòng khớp tại từng ngày D (break tại D khi `due_date < D` và dòng khớp giao sau D); làm khi có người cần.
- Join trạng thái xử lý khi tính năng xử lý khoản lệch có nguồn riêng.

## 9. Việc để builder quyết
- Tên cột cụ thể, test schema trong `schema.yml`, vị trí job/schedule Dagster theo code S10.
- Cách simulator tính `recon_kpi_expected.csv` (hàm riêng trong `writers/answers.py`).
