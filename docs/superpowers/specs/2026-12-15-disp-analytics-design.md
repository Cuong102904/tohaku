# Thiết kế: tầng phân tích refund, dispute và chargeback (S12)

**Ngày:** 2026-12-15 · **Trạng thái:** đã duyệt 2026-12-16 · **KPI:** `KPI-DISP-01` … `05` (`docs/02-business-problems.md`, dòng 407-438)

## 1. Mục tiêu và lý do

Bài toán 4 trong `docs/02` là bài duy nhất trong 4 bài chưa có tầng phân tích. Hiệu suất (S10) và đối soát (S11) đã `DONE`, phí (S9a) đã có chi phí connector. Đội vận hành cần:

- biết merchant nào refund nhiều bất thường;
- biết merchant hoặc network nào sắp vượt ngưỡng chargeback của card network;
- có danh sách dispute sắp quá hạn phản hồi mỗi ngày;
- biết số tiền mất vì dispute.

**Dispute** là khiếu nại của chủ thẻ qua ngân hàng phát hành. **Chargeback** là dispute ở giai đoạn `dispute` trở đi, khi tiền đã bị trừ khỏi merchant (`docs/01`, phần "Từ điển").

## 2. Phạm vi

### Goals
- Mart: hai fact `fct_refund` và `fct_dispute`; năm view `kpi_disp_01` … `kpi_disp_05`; view `dispute_work_list` (đầu ra của `KPI-DISP-04`).
- Job Dagster `disp_dbt_job`, chạy hằng ngày.
- File đáp án `disp_expected.csv` do simulator sinh. Test tích hợp đối chiếu từng ô KPI với đáp án và chạy hai lần liền để kiểm idempotent.

### Non-goals
- Dashboard hoặc BI.
- Cảnh báo realtime khi vượt ngưỡng.
- Mô hình dự báo dispute (bài toán DS).
- Đổi luật sinh dữ liệu của simulator. Ngoại lệ: thêm writer đáp án, và sửa lỗi nếu viết đáp án mà phát hiện.

### Anti-goals
- KPI lấy số từ code dbt để tự kiểm chính nó. Đáp án phải tính từ ledger của simulator.
- Lặp logic "lấy phiên bản mới nhất" trong từng view KPI.

## 3. Hiện trạng (đã đọc code)

- **Simulator** (`simulator/src/tohaku_sim/behavior/post_capture.py`):
  - **Refund:** INSERT với trạng thái `pending`, rồi UPDATE sang `success` (có `refund_arn`) hoặc `failure` (có `refund_error_code`). Có cột `refund_reason` thuộc 4 giá trị trong `_REFUND_REASONS`. Có thể có refund thứ hai (partial). Khóa là `(merchant_id, refund_id)`.
  - **Dispute:** chỉ có một `dispute_id`, nhiều UPDATE trên cùng dòng.
    - Dispute bắt đầu ở `dispute_stage` `pre_dispute` hoặc `dispute`.
    - `pre_dispute` hoặc bị `dispute_cancelled`, hoặc lên `dispute`; khi lên `dispute` thì `challenge_required_by` được đặt lại.
    - Kết quả: `dispute_accepted`, hoặc `dispute_challenged` rồi `dispute_won` hay `dispute_lost`, hoặc `dispute_expired`.
    - Mã lý do theo từng connector nằm ở `world/dispute_reasons.py`, kèm `category` và `is_fraud`.
- **Lake:**
  - Cả hai bảng đã đi qua `raw`, `events/refund.sql`, `events/dispute.sql` và `core/stg_refund`, `core/stg_dispute`.
  - Type map `type_maps/dispute.yml` có `challenge_required_by` kiểu `timestamp(6)`.
  - `amount` là `varchar`, `dispute_amount` là số. KPI dùng `dispute_amount`.
- **Phí chargeback:**
  - Cả ba connector có dòng `chargeback_fee` trong file settlement. Ibis dùng mã `I0004` (`writers/ibis_stl.py:44`, `macros/ibis_codes.sql:9`), Heron và Kestrel ở `settle/heron.py` và `settle/kestrel.py`.
  - `core.settlement_line` có `event_type`, `external_ref` và `fee_total_minor`. Đây là phí thật lấy từ file.
  - Trong `core.money_event`, `chargeback_fee` có `amount_minor = 0`, và `expected_fee_minor` lấy từ tariff (`money_event.sql:224, 393, 402`). Vì vậy KPI-05 **không** lấy phí từ money_event.
  - `money_event` đã có `event_date_vn`, tính theo phiên bản đầu tiên đạt trạng thái (`min_by(modified_at, source_lsn)`, dòng 202 và 228), cho `settled` (capture), `refund` (success) và `chargeback`.
  - `core.merchant_profile` có cột `mcc` (dòng 38).
  - `current_state_of` (`macros/perf_helpers.sql:44-96`) chỉ giữ dòng thắng của mỗi khóa và không có chỗ để thêm aggregate.
- **Mẫu để theo:**
  - `core/attempt_current.sql` dùng macro `current_state_of`: incremental merge, watermark `last_raw_committed_at`.
  - `marts/perf/fct_payment_attempt.sql` là table dựng lại toàn bộ, partition `month(date_vn)`, lọc `is_test` theo SCD2.
  - Ngày báo cáo theo biến `as_of` (S11 §5.0).

## 4. Phương án

### 4.1 Cách xây

| | A. Fact dựng lại toàn bộ, aggregate thẳng từ `stg_*` (khuyến nghị) | B. Core `*_current` (`current_state_of`) + fact | C. Giữ nguyên, tính KPI ad hoc bằng Trino |
|---|---|---|---|
| Cách hoạt động | `fct_refund` và `fct_dispute` group by khóa trên `stg_refund` và `stg_dispute`: `max_by(..., source_lsn)` cho trạng thái hiện tại, `min_by(modified_at, source_lsn) FILTER (...)` cho các mốc. View KPI mỏng | Core incremental giữ trạng thái hiện tại. Mốc thời gian phải tính riêng, vì macro không giữ history | Không có model |
| Chi phí vận hành | Mỗi lần chạy quét toàn bộ history của 2 bảng nhỏ | Thêm 2 model incremental và watermark | 0 |
| Rủi ro dữ liệu | Thấp, logic nằm một chỗ là fact | Mốc thời gian vẫn phải đọc `stg_*`, nên logic tách làm hai nơi | Không kiểm được |
| Độ phức tạp | Thấp | Trung bình | Thấp |

**Chọn A.** Dispute hiếm (rate 0,003), refund vài phần trăm capture, nên quét toàn bộ là chấp nhận được. Cần đo tải cùng đợt với S10 bậc 10x. Nếu quá nặng, quay về B.

### 4.2 Ngày của sự kiện

Mọi mốc thời gian lấy `modified_at` của **phiên bản đầu tiên** đạt trạng thái, xếp theo `source_lsn`, giống `money_event` (dòng 202 và 228). Không dùng `modified_at` của dòng hiện tại. Đáp án simulator dùng đúng quy tắc này: lấy thời điểm của Event đầu tiên đạt trạng thái.

## 5. Thiết kế

### 5.0 Ngày báo cáo, ngày VN và tiền tệ

- **Ngày báo cáo:** biến `as_of`, giống S10 và S11, là ngày VN cuối cùng được báo cáo. Không đọc đồng hồ hệ thống.
- **Cắt dữ liệu theo `as_of`:** fact chỉ đọc các phiên bản có `modified_at < 00:00 VN của as_of + 1`, nên trạng thái và mốc thời gian là đúng như "nhìn tại cuối ngày `as_of`". Chạy lại với một `as_of` cũ sẽ ra lại đúng kết quả cũ. Test chạy với 2 giá trị `as_of` khác nhau.
- **Ngày:** mọi trường ngày là ngày VN (`AT TIME ZONE 'Asia/Ho_Chi_Minh'`), theo `docs/02` §4.
- **Tiền tệ:** tỷ lệ tính theo từng tiền tệ gốc. Tổng tiền quy về VND bằng `core.fx_rate` của ngày sự kiện, giống `fee_cost`. **GIẢ ĐỊNH:** `docs/02` không nói rõ tỷ lệ refund cộng gộp nhiều tiền tệ thế nào. Xin chủ repo xác nhận.
- **Loại trừ:** merchant `is_test` (SCD2 theo ngày sự kiện) và connector account ở `test_mode`, như `fct_payment_attempt`.

### 5.1 Không thêm model core

Theo phương án A ở §4.1.

### 5.2 `fct_refund` (table, dựng lại toàn bộ, partition `month(created_date_vn)`)

- Một dòng cho mỗi `(refund_id, merchant_id)`, kể cả refund `failure` và `pending`.
- Lấy merchant, connector và tiền tệ từ chính refund. Card network lấy bằng join `stg_payment_attempt` theo `attempt_id`.
- Ngành hàng lấy từ `merchant_profile.mcc` (SCD2 theo ngày refund).
- `refund_date_vn` là ngày VN của phiên bản đầu tiên có `refund_status = 'success'` (§4.2). Refund chưa `success` thì cột này là NULL và không vào KPI-01.

### 5.3 `fct_dispute` (table, dựng lại toàn bộ, partition `month(opened_date_vn)`)

- Một dòng cho mỗi dispute.
- Các mốc thời gian (§4.2):
  - `opened_at`;
  - `dispute_stage_at`: lần đầu ở stage `dispute`;
  - `closed_at`: lần đầu vào một trạng thái cuối (won, lost, accepted, expired, cancelled).
- `challenge_required_by` lấy từ phiên bản hiện tại.
- Ngày dùng để join (builder chốt 2026-12-16): `is_test` của merchant theo ngày mở vụ (`opened_date_vn`); tỷ giá quy VND theo ngày lên chargeback, chưa lên thì theo ngày mở vụ.
- Cột `is_chargeback`: đúng khi `dispute_stage_at` không NULL.
- Cột `month_chargeback_vn`: tháng VN của `dispute_stage_at`.
- Cột `reason_category` và `is_fraud`: map từ `connector_reason_code` qua model `models/core/dispute_reason.sql` (bảng dòng viết sẵn, như `perf_error_group`; không dùng dbt seed vì nạp lại seed lỗi trên Lakekeeper).
  - Seed viết tay theo `docs/05` §6, không import simulator.
  - Một test unit phía simulator so các dòng của model này với `CATALOG` (`world/dispute_reasons.py`). Test đọc file `.sql` bằng đường dẫn, nên không vi phạm `banned-api`.
- `chargeback_fee_minor`: phí thật, `fee_total_minor` của dòng `chargeback_fee` trong `core.settlement_line`.
  - Join qua `external_ref`. Builder xác minh `external_ref` của dòng chargeback trỏ tới `connector_dispute_id` hay tới giao dịch gốc, bằng cách đọc ba writer.
  - Áp dụng cho cả ba connector.
  - Chưa có file thì để NULL, kèm cột `fee_status = 'pending_file'`. Không thay bằng giá trị tariff.

### 5.4 View KPI

| View | Hạt | Công thức (`docs/02`) |
|---|---|---|
| `kpi_disp_01` | ngày refund × merchant × ngành × lý do × tiền tệ | tiền refund `success` ÷ GMV ngày đó; thêm tỷ lệ theo số lượng. GMV lấy từ `core.money_event` với `event_type = 'settled'`, theo `event_date_vn`. `event_date_vn` là ngày VN của phiên bản `charged` đầu tiên (`money_event.sql:159-187, 271`). Số giao dịch đếm bằng `count(DISTINCT attempt_id)`. KPI-02 chỉ tính giao dịch thẻ, bằng điều kiện `card_network IS NOT NULL` |
| `kpi_disp_02` | tháng × merchant × card network | số chargeback mở trong tháng ÷ số capture thẻ thành công trong tháng. Cột `level` là `ok`, `warning` hoặc `breach`, theo biến dbt `disp_warning_rate` (0.0065) và `disp_breach_rate` (0.009) |
| `kpi_disp_03` | tháng đóng × merchant × connector × `reason_category` | `won ÷ (won + lost)`; `accepted ÷ đã đóng`. "Đã đóng" gồm won, lost, accepted, expired và cancelled |
| `kpi_disp_04` | ngày `as_of` | số vụ có `dispute_status = 'dispute_opened'` (cả stage `pre_dispute` lẫn `dispute`; vụ `dispute_challenged` đã phản hồi nên không tính) và `challenge_required_by` nằm trong (`as_of`, `as_of` + 3 ngày]; số vụ `expired` trong kỳ |
| `kpi_disp_05` | tháng đóng × merchant × `reason_category` | tổng `dispute_amount` của các vụ lost, accepted và expired, cộng `chargeback_fee_minor` |

`dispute_work_list` (view) liệt kê từng vụ của `kpi_disp_04` kèm số ngày còn lại. Đây là danh sách việc hằng ngày cho đội khiếu nại.

**GIẢ ĐỊNH:** "chargeback mở trong tháng" (KPI-02) tính theo tháng lên stage `dispute`, không theo tháng mở `pre_dispute`. `docs/02` viết "giai đoạn `dispute` trở đi", nên cách tính này khớp với chữ.

### 5.5 Dagster

- Asset `disp_dbt` chọn tag `disp`. Job `disp_dbt_job` chạy hằng ngày, sau `lake_dbt_job`, giống `perf_dbt_job`.
- Thêm vào `definitions.py` và vào test `test_dbt_schedule.py`.

### 5.6 Đáp án simulator

- Writer mới `writers/disp_answers.py` sinh `disp_expected.csv`.
- Một dòng cho mỗi refund và mỗi dispute, lấy trạng thái cuối, các mốc thời gian, số tiền và `reason_category` từ ledger.
- Helper phía test (`tests/support/disp_expected.py`) tính từng ô KPI bằng Python thuần từ file này, áp cùng quy tắc ở §4.2, §5.0 và §5.4. Test unit `tests/unit/test_disp_expected.py` kiểm helper trên dữ liệu nhỏ viết tay.

### 5.7 Lệnh verify và kết quả mong đợi

- Test tích hợp: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_disp.py -q -s`. Cần stack `lake`, `TOHAKU_TEST_OLTP_DSN` và `TOHAKU_S3_CREDENTIALS_FILE`.
- Mong đợi:
  - `dbt build --select tag:disp` hai lần liền cho cùng nội dung từng dòng;
  - fact và mọi ô của 5 view KPI khớp đáp án, 0 ô lệch;
  - với 2 giá trị `as_of`, kết quả mỗi lần khớp đáp án tính ở `as_of` đó.
- Unit: `test_disp_expected.py`, `test_dbt_schedule.py`, và test so seed với `CATALOG` phía simulator. Cuối cùng chạy `scripts/check-gates.sh` và mong đợi exit 0.

## 6. Trả lời các câu hỏi thiết kế dữ liệu

- **Idempotent:**
  - Fact dựng lại toàn bộ từ `stg_*`, `settlement_line` và `money_event`, với cắt theo `as_of`. View chỉ đọc fact.
  - Test chạy hai lần liền và khẳng định lần hai không đổi kết quả (theo mẫu `test_second_run_without_new_input_merges_zero_rows`).
- **Chạy lại và backfill:**
  - Đổi `as_of` rồi chạy lại.
  - Không có model incremental, nên không cần `--full-refresh`.
- **Đến muộn:**
  - Một UPDATE dispute đến muộn được fact dựng lại phản ánh ở lần chạy sau.
  - KPI tháng cũ có thể đổi. Đây là hành vi đúng: số liệu tháng trước được sửa lại khi có dữ liệu mới.
- **Schema đổi:** đi qua type map và hợp đồng CDC sẵn có. Cột mới không phá model, vì model chọn cột tường minh.
- **Múi giờ:** mọi ngày là ngày VN. Ngưỡng 3 ngày của KPI-04 tính bằng timestamp: `challenge_required_by` so với 00:00 VN ngày `as_of` + 1.
- **Kiểm chứng:**
  - Đáp án simulator tính từ ledger, không đọc lake. Đáp án độc lập với dbt.
  - Thêm `dbt test`: `unique` và `not_null` trên khóa; tỷ lệ nằm trong [0, 1]; tổng refund `success` của một capture không vượt số đã capture.

## 7. Rủi ro và giới hạn

- **Tải:** dispute ít (rate 0,003), refund vài phần trăm, nên dựng lại toàn bộ fact đủ ở quy mô hiện tại. Trước go-live cần đo cùng đợt với S10 bậc 10x.
- **Tỷ lệ refund vượt 100%:** refund của giao dịch tháng trước tính vào ngày refund, còn GMV tính theo ngày capture. Một ngày ít GMV có thể cho tỷ lệ lớn hơn 1. Đây là đúng định nghĩa, nên test không chặn trường hợp này.
- **Double charge:** refund và dispute của giao dịch trùng đã được simulator sinh. KPI tính chúng như các vụ thường.

## 8. Để lại cho sau

- Phí trừ ngược khi thắng dispute (`chargeback_reversal`) mới chỉ là dòng trong money_event. Biên lợi nhuận ròng thuộc FEE-03/04.
- Cảnh báo ngưỡng chủ động: Prometheus rule hoặc sensor.

## 9. Việc để builder quyết

- Tên cột cụ thể, chi tiết test `dbt` trong `schema.yml`.
- Khóa join giữa dòng `chargeback_fee` và dispute (§5.3).

## 10. Chủ repo đã xác nhận (2026-12-16)

1. Tỷ lệ refund theo từng tiền tệ, còn tổng tiền quy về VND (§5.0).
2. KPI-02 tính theo tháng lên stage `dispute` (§5.4).
