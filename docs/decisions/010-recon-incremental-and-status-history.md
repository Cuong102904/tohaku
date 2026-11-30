# 010 — Đối soát chạy incremental theo khoá, trigger theo file, lưu `as_of` và lịch sử trạng thái

- **Trạng thái:** Đã chấp nhận (2026-11-17); đã cập nhật spec và plan (chưa cài đặt)
- **Ngày:** 2026-11-17
- **Thay thế một phần:** spec `docs/superpowers/specs/2026-11-13-recon-ibis-capture-design.md` mục 4.3 (điều kiện chạy `eager()` của `recon_dbt`), mục 5.4 (gạch đầu dòng "model chạy lại toàn bộ, không incremental"), mục 8 (hai rủi ro nói về rebuild toàn bộ). Các mục khác của spec giữ nguyên.

Spec là bản nháp chưa duyệt nên lẽ ra sửa thẳng được. Quyết định này vẫn đặt ở file riêng vì nó đổi một nguyên tắc thiết kế (không còn "rebuild vì dữ liệu nhỏ"), để người duyệt thấy rõ lý do. Sau khi duyệt, spec và plan (Task 9–11) phải được cập nhật cho khớp; xem mục "Việc theo sau".

## Bối cảnh

Spec chọn `recon_*` là `table` dựng lại toàn bộ, chạy `AutomationCondition.eager()` mỗi khi có file landing mới **hoặc** `core.stg_payment_attempt` đổi, với `as_of` mặc định là ngày hiện tại. Lý do spec nêu là "khối lượng Ibis nhỏ (≈ 200 nghìn dòng/năm)". Có bốn vấn đề:

1. **Trái chuẩn production** (`AGENTS.md`: tính tới scale ngay từ đầu, không làm đơn giản vì "chỉ là demo"). Số 200 nghìn dòng là ước tính từ `docs/05` §16, chưa đo; khi gộp ba connector (≈ 1 triệu dòng) spec tự nhận phải làm lại.
2. **Trigger sai.** CDC commit liên tục sẽ kéo đối soát rebuild liên tục, trong khi kết quả đối soát chỉ đổi theo file đến và theo ngày.
3. **`as_of` = "bây giờ" làm kết quả khó tái lập**: cùng dữ liệu, chạy hôm nay và ngày mai cho kết quả khác mà không có dấu vết nào ghi lại.
4. **Mất lịch sử.** Ghi đè bằng `table` thì không biết hôm qua một khoản là `pending`, hôm nay mới `matched`. KPI-RECON và kiểm toán cần biết trạng thái từng thời điểm, và `02` §6.2 chủ động coi "file muộn đổi kết quả cũ" là một nghiệp vụ.

## Quyết định

### 1. Incremental merge theo **khoá**, không theo ngày

Trạng thái đối soát của một dòng chỉ phụ thuộc vào các dòng cùng khoá `(connector, external_ref, event_type)` (và các dòng settlement cùng batch khi bản sửa thay batch). Vì vậy mỗi lần chạy tính lại **đúng tập khoá bị ảnh hưởng** rồi `MERGE` vào `core.recon_internal` và `core.recon_file_line` (`incremental_strategy = merge`, `unique_key` là khoá ghép). Không dùng incremental theo cửa sổ ngày vì file muộn và bản sửa đổi kết quả của ngày cũ.

Tập khoá bị ảnh hưởng là hợp của:

- khoá của mọi dòng trong **file mới nạp** (`raw.landing_file.ingested_at` > watermark của lần chạy trước);
- khoá của mọi dòng của **bản bị thay** khi một bản sửa thay trọn batch (dòng cũ mất tư cách "hiện hành" nên cũng phải tính lại);
- khoá của sự kiện nội bộ mới hoặc đổi: `source_lsn` trong `core.stg_payment_attempt` > watermark;
- khoá đang `pending` mà `due_date` < `as_of` mới (chuyển `pending` → `missing_in_file` không cần dữ liệu mới);
- khoá bị ảnh hưởng bởi đổi `core.connector_cost` hoặc `core.business_calendar` (ảnh chụp tham chiếu mới khác ảnh cũ): tính lại các khoá có ngày sự kiện từ `effective_from` bị đổi. Trường hợp hiếm nên chấp nhận chi phí cao.

Watermark (`ingested_at` lớn nhất và `source_lsn` lớn nhất đã xử lý) lưu trong một bảng điều khiển nhỏ `core.recon_run`, cùng `run_id`, `as_of`, `computed_at`.

### 2. Trigger theo file và theo lịch, không theo CDC commit

- `recon_dbt` **bỏ** điều kiện `eager()` trên `core.stg_payment_attempt`. Nó chạy khi (a) sensor landing vừa nạp xong một lô file, hoặc (b) theo lịch cố định mỗi ngày sau giờ giao file (06:00 VN theo `05` §7.3) để nhặt capture mới và chuyển `pending` → `missing_in_file`.
- Giữa hai lần chạy, sự kiện CDC mới chưa có trong kết quả. Đó là độ trễ chấp nhận được: đối soát là bài toán theo ngày, không theo thời gian thực.
- Giữ khoảng cách tối thiểu giữa hai run (cấu hình) và pool giới hạn 1 như spec đã có.

### 3. `as_of` là tham số run, ghi vào kết quả; kết quả mỗi `as_of` có lịch sử

- `as_of` là tham số tường minh của mỗi run. Run do Dagster kích hoạt dùng ngày VN hiện tại và **ghi nó vào `core.recon_run`**; test luôn truyền tường minh. Với cùng đầu vào và cùng `as_of`, kết quả là hàm xác định.
- Incremental giả định `as_of` **không giảm** giữa các run. Muốn chạy với `as_of` nhỏ hơn (test, điều tra) thì dùng `--full-refresh` vào schema riêng, không ghi lên bảng chính. Run vi phạm giả định này phải lỗi, không được âm thầm ghi.
- Thêm bảng `core.recon_status_history` **chỉ ghi thêm**: mỗi lần trạng thái của một khoá đổi (hoặc lần đầu có), ghi một dòng `(khoá, status, diff_type, as_of, run_id, computed_at)`. Các bảng `recon_internal` và `recon_file_line` giữ trạng thái hiện tại; bảng lịch sử trả lời "hôm đó khoản này ở trạng thái gì". Bảng `recon_status_history` không bao giờ `DELETE`, giống `raw` (`009`).

### 4. Lưới an toàn: so incremental với rebuild toàn bộ

Incremental sai thì rất khó thấy. Vì vậy:

- Test toàn tuyến (spec §6) chạy đối soát **hai cách**, từng-lô incremental theo thứ tự giao file và một lần `full-refresh`, rồi khẳng định hai kết quả giống hệt nhau ở mỗi `as_of`. Đây là ca kiểm riêng cho "file đến không theo thứ tự" và "bản sửa thay batch".
- Một job định kỳ chạy full-refresh vào schema tạm và so với bảng chính, ghi sai khác vào `dq` (ERROR nếu khác). Tần suất do vận hành quyết định.

## Hệ quả

- Chi phí mỗi lần chạy tỉ lệ với số khoá bị ảnh hưởng, không với tổng số dòng; không còn tuyên bố "rebuild toàn bộ cho ba connector ổn" cần đo lại.
- Phức tạp hơn bản rebuild: phải đúng ở tập khoá bị ảnh hưởng. Đây là lý do có mục 4. Một khoá bị sót là một lỗi đối soát im lặng, nên test mục 4 là điều kiện nghiệm thu của lát, không phải tuỳ chọn.
- Có thêm hai bảng (`core.recon_run`, `core.recon_status_history`) và một tham số `as_of` bắt buộc trong ngữ nghĩa vận hành.
- KPI-RECON-* sau này tính được "tỷ lệ `pending` quá hạn tại ngày D" từ lịch sử thay vì chỉ tại thời điểm hiện tại.

## Điều chưa kiểm

- **[đã kiểm 2026-11-17]** `dbt-trino` 1.11.0 `incremental_strategy = merge` chạy được trên bảng Iceberg qua Lakekeeper với `unique_key` là danh sách ba cột. Kiểm trên stack local (Trino 484, Lakekeeper v0.14.2, RustFS) bằng một project dbt tạm:
  - lần chạy thứ nhất tạo bảng với 2 khoá; lần thứ hai (một khoá cũ, một khoá mới) cập nhật khoá cũ và thêm khoá mới, khoá không có trong lô giữ nguyên;
  - SQL `MERGE` thuần trên bảng partition theo `as_of` cũng cập nhật được cột partition.
  - Chưa kiểm: khối lượng lớn và hành vi compaction sau nhiều `MERGE`. Hai run đồng thời không xảy ra vì pool giới hạn 1. Phương án dự phòng `delete+insert` chỉ cần nếu đo thấy `MERGE` chậm.
- **[chưa kiểm]** Partition và compaction của `recon_*` và `recon_status_history`. Spec của lát phải ghi (theo `AGENTS.md`): partition theo tháng của `due_date`, giới hạn tài nguyên, và việc compaction do job `maintenance` hay job riêng đảm nhiệm.

## Việc theo sau

- [x] Cập nhật spec: mục 4.3, 5.4, 5.5, 6 (thêm ca so incremental với full-refresh), 8.
- [x] Cập nhật plan: Task 8–13 (model recon, asset `recon_dbt`, `core.recon_run`, `core.recon_status_history`, job lưới an toàn định kỳ và test A10).
