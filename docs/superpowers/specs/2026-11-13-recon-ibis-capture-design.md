# Lát đối soát Ibis (chỉ giao dịch thanh toán): thiết kế

- Ngày: 2026-11-13
- Trạng thái: chờ duyệt
- Tài liệu nền: `docs/02` §6 (đối soát, KPI-RECON-*), `docs/03` §3.2–3.4 và §4.3, §4.6 (format file Ibis, mô hình settlement chung, `connector_cost`), `docs/05` §7, §10, §13.3 (luật sinh file, lỗi cài), `docs/decisions/006` (nguyên tắc dữ liệu, lát "luồng file của một connector").
- Phụ thuộc: lát lake raw/events/core (PR #6, branch `refactor/raw-events-core`, spec `2026-11-07-bronze-raw-redesign-design.md` và `2026-11-12-lake-production-hardening-design.md`); simulator lát 1 (đã ở `main`).

Ký hiệu: **[chốt]** người yêu cầu đã quyết; **[phán đoán]** người viết spec tự quyết, builder được đổi nếu ghi lý do; **[chưa kiểm]** giả định chưa được chứng minh.

## 1. Mục đích

Đưa nguồn thứ hai (file settlement của acquirer) và nguồn thứ ba (bảng biểu phí) vào nền tảng, và chạy đối soát đầu tiên, cho **một connector là Ibis** và **chỉ giao dịch thanh toán (capture)**. Đi trọn đường: simulator sinh file có cài lỗi kèm đáp án → pipeline nạp file → đối soát gắn trạng thái → đo độ đúng với đáp án.

Vì sao một connector, một loại sự kiện **[chốt]**: các quyết định chung (hợp đồng landing, cách nạp file, mô hình settlement chung, cách ghép và đo) lộ ra trên một format trước khi nhân lên ba. Ibis được chọn vì có footer tổng kiểm tra, đủ để thử từ chối file cắt cụt.

Vì sao không có refund, chargeback **[chốt]**: OLTP mới có `payment_intent`, `payment_attempt` qua CDC; simulator chưa sinh refund, dispute. Thêm chúng là một lát riêng, làm chung cho ba connector.

**Mục tiêu**

- Simulator sinh biểu phí `connector_cost` của Ibis và file `STL` mỗi ngày làm việc, đúng format `03` §3.2, có cài lỗi đối soát và lỗi file, kèm đáp án. Cùng seed thì ra cùng file.
- Pipeline nạp file và biểu phí vào lake: từ chối file cắt cụt, bỏ qua file gửi lại y hệt, bản sửa thay trọn batch, cô lập dòng hỏng mà vẫn nạp phần còn lại. Idempotent: nạp lại cùng thư mục không đổi kết quả.
- Đối soát gắn mỗi sự kiện capture qua Ibis và mỗi dòng file một trạng thái theo `02` §6.1; đạt A10 trên phạm vi lát: bắt ≥ 99% số khoản lệch đã cài, báo nhầm ≤ 1%.
- Có test tự động cho từng phần và một test toàn tuyến trên stack local.

**Không phải mục tiêu**

- Refund, chargeback, phí chargeback, ký quỹ; Kestrel, Heron; lệch tỷ giá (Ibis không có `fx_rate`).
- Dashboard, KPI-RECON-01..05 dạng báo cáo. Lát này chỉ tạo bảng kết quả đủ để tính chúng sau.
- `merchant_pricing`, `fx_rate`, `mcc`, `merchant_profile`; KPI phí (`FEE-*`).
- Hạ tầng nhận file thật (SFTP, bucket của acquirer). Chỉ thư mục landing cục bộ, đổi được bằng cấu hình.

**Điều làm thiết kế này thất bại dù chạy được:** đối soát đạt A10 chỉ vì nó đọc gián tiếp đáp án hoặc dùng thông tin simulator biết mà nguồn thật không có; nạp file chỉ đúng khi file đến theo thứ tự; trạng thái `pending`/`missing_in_file` sai vì lịch ngày làm việc của pipeline khác của simulator; đổi sang ba connector phải viết lại phần nạp và đối soát thay vì thêm một bộ đọc format.

## 2. Hình dạng tổng thể

```
simulator (đóng vai PSP + acquirer)                 nền tảng (pipelines/)
-----------------------------------                 ---------------------
OLTP Postgres ── CDC (đã có) ─────────────────────▶ raw/events/core.stg_payment_attempt
.data/landing/reference/connector_cost/*.csv ─┐
.data/landing/ibis/STL-*.CSV ─────────────────┴──▶ Dagster sensor ─▶ raw.landing_* (Iceberg, PyIceberg)
.data/answers/recon_breaks.csv (pipeline KHÔNG đọc)                 ─▶ dbt: core.settlement_line,
                                                                         core.connector_cost,
                                                                         core.recon_internal, core.recon_file_line
test A10 (chỉ test đọc đáp án) ◀────────────────────────────────────────┘
```

Simulator và nền tảng chỉ gặp nhau qua OLTP và `landing/` (`006` §4). Thư mục đáp án chỉ test đọc.

## 3. Phần A: simulator

Code trong `simulator/`, một lệnh mới `tohaku-sim settle` **[phán đoán]** chạy sau `backfill`, không đụng tới lệnh cũ.

### 3.1 Đầu vào

- **Sự kiện capture qua Ibis**: simulator đóng vai acquirer, nên nó được biết nó đã capture gì. Lệnh `settle` đọc từ OLTP mà chính simulator ghi: `payment_attempt` có `connector = 'ibis'`, `status = 'charged'`, lấy `connector_transaction_id`, `amount`, `currency`, `card_network`, `merchant_id`, thời điểm capture (`modified_at` của lần chuyển sang `charged`) **[phán đoán]**. Gross = `payment_attempt.amount`: simulator lát 1 không có capture một phần (`lifecycle.py` đặt `amount_captured = amount` trên `payment_intent`), nên không cần join intent. Đọc OLTP thay vì phát lại engine để không ràng buộc vào trạng thái RNG của `backfill`.
- **Lịch ngày làm việc** của generator (`05` §7.1, OQ-05-02): thứ 2–6 trừ ngày lễ VN trong bảng lịch. Lịch này **cũng được xuất ra landing** (§3.2) vì pipeline cần cùng lịch để tính hạn quyết toán; đây là dữ liệu tham chiếu mà ngoài đời PSP tự giữ.

### 3.2 Đầu ra trên landing (hợp đồng với pipeline)

Gốc landing cấu hình được, mặc định `.data/landing/` **[phán đoán]**.

| Đường dẫn | Nội dung |
|---|---|
| `ibis/STL-<yyyymmdd>.01.002.CSV` | File settlement mỗi ngày làm việc, format `03` §3.2 |
| `ibis/STL-<yyyymmdd>.<NN>.002.CSV` | File chia phần (NN = 01, 02), `05` §7.3 |
| `reference/connector_cost/connector_cost_<yyyymmdd>.csv` | Ảnh chụp đầy đủ bảng `connector_cost` (mọi dòng SCD2 của Ibis) tại ngày xuất; cột theo `03` §4.3, có `data_origin` |
| `reference/business_calendar/business_calendar_<yyyymmdd>.csv` | `date`, `is_business_day`, `holiday_name`, `data_origin` |

Mỗi file được ghi vào tên tạm rồi `rename` (ghi nguyên tử) để pipeline không đọc file đang ghi **[phán đoán]**. `mtime` của file = "giờ giao" (`05` §7.3: 06:00 VN ngày quyết toán; file đến muộn thì muộn hơn), để pipeline và test thấy thứ tự giao.

### 3.3 File Ibis

- Một file mỗi ngày làm việc; ngày quyết toán = ngày capture (giờ VN) + **3 ngày làm việc**, dồn qua ngày nghỉ (`05` §7.1). Luật merchant mới (+7) không áp dụng: 4 merchant mới trong `simulator/config/default.yaml` chỉ chạy Kestrel và Heron.
- **Câu chuyện D3** (`05` §9: từ 2026-03-01 một phần dòng Ibis về ở T+5..T+7, tới 25% tháng 9) **có** áp dụng **[phán đoán]**: đây là hành vi thật của Ibis trong bộ dữ liệu. Dòng trễ không phải lỗi đối soát (không ghi vào `recon_breaks`), nhưng trong khoảng giữa hạn T+3 và ngày dòng về thì pipeline báo `missing_in_file`, đúng theo `02` §6.1. `settlement_expected.csv.gz` ghi ngày quyết toán thực của từng capture để test kiểm được ở nhiều `as_of`.
- Dòng `SB` cho mỗi capture: mã sự kiện thanh toán, `CR`, gross = số tiền capture (minor, không dấu), phí = theo `connector_cost` có hiệu lực tại ngày capture, làm tròn tới đơn vị nhỏ nhất. Cuối file một dòng rút tiền (`DR`, tổng net). Mã sự kiện tự đặt, nhãn giả lập (OQ-03-04); bộ mã ghi trong README simulator và là một phần hợp đồng.
- Footer `SF`, `SC`, `RF`, `RC`, `FF` đúng số dòng, tổng `CR`, tổng `DR`, tổng phí.
- Biểu phí Ibis: vài dòng theo `card_scheme`, tỷ lệ trong khoảng `03` §4.3, **một lần đổi phí giữa năm** để có lịch sử SCD2. Ibis tính theo `card_scheme` với `region_type`, `card_funding` = NULL (áp mọi loại) **[phán đoán]**, để lát này không phụ thuộc vào quốc gia phát hành và loại thẻ. Giá trị `card_scheme` dùng **đúng nhãn** mà OLTP ghi vào `payment_attempt.card_network` (`Visa`, `Mastercard`, `JCB`, `Napas`, `simulator/.../cards.py` `NETWORK_LABELS`); dbt test kiểm mọi `card_network` của attempt Ibis đều có dòng biểu phí.

### 3.4 Lỗi cài và đáp án

Theo `05` §10.1 và §10.2, **giới hạn ở capture và Ibis**. Tỷ lệ tổng 0,5% số sự kiện capture qua Ibis, chia lại theo tỷ trọng của §10.1 sau khi bỏ lệch tỷ giá (chuẩn hoá lại tổng về 100%) **[phán đoán]**:

| Loại (đáp án) | Cách cài |
|---|---|
| `missing_in_file` | Capture không bao giờ có dòng |
| `missing_internal` | Dòng có `transaction_id` không tồn tại trong OLTP |
| `amount_diff` | Gross lệch 1.000–50.000đ (hoặc 1–500 cent) |
| `fee_diff` | Phí lệch 5–50% so với phí theo biểu |
| `duplicate_in_file` | Một dòng lặp lại trong cùng file |
| `duplicate_across_files` | Dòng đã quyết toán xuất hiện lại trong file ngày khác |

Lỗi file (`05` §10.2, phần của Ibis): 2 file đến muộn 1–2 ngày, 2 file gửi lại y hệt, 1 bản sửa (khoảng 10 dòng) cho một batch, 1 file cắt cụt (footer không khớp, hôm sau có bản đầy đủ), khoảng 17 dòng hỏng (một phần ba của 50, số tiền không đọc được hoặc thiếu cột). Một số ngày chia file 2 phần.

Bản sửa batch và lỗi cài: đáp án ghi theo **trạng thái cuối** (sau bản sửa). Bản sửa đổi khoảng 10 dòng **không** chứa dòng có lỗi cài **[phán đoán]**, để đáp án không phụ thuộc vào thứ tự nạp. `duplicate_across_files`: bản gốc nằm ở batch không bị sửa.

Footer của file có lỗi đối soát vẫn **đúng** với nội dung file (lỗi đối soát không phải lỗi file). Dòng hỏng được tính vào footer như dòng thường **[phán đoán]**, để file chứa dòng hỏng không bị từ chối cả file.

Đáp án ghi vào `.data/answers/`:
- `recon_breaks.csv`: mỗi khoản lệch một dòng: `connector`, `break_type`, `connector_transaction_id`, `file_name` (nếu có), `settlement_date`, `expected_gross_minor`, `file_gross_minor`, `expected_fee_minor`, `file_fee_minor`. Một dòng trùng = một khoản (bản thừa).
- `file_events.csv`: mỗi lỗi file một dòng (`file_name`, `kind`, `expected_outcome`: `rejected` / `skipped` / `replaces_batch` / `loaded_late` / `row_quarantined`, kèm số dòng hỏng).
- `settlement_expected.csv.gz`: mọi capture qua Ibis với ngày đến hạn và trạng thái kỳ vọng sau khi mọi file đã giao, để test kiểm cả `matched` và `pending`.

Không cài lỗi vào giao dịch thuộc các câu chuyện được loại trừ ở `05` §10.1 (D3, D4) nếu chúng đi qua Ibis.

### 3.5 Tính lặp lại và kiểm tra

Cùng seed, cùng OLTP thì ra cùng file từng byte (trừ `mtime`). `settle --truncate` xoá `landing/ibis`, `landing/reference` và các đáp án của lệnh này rồi sinh lại. `tohaku-sim check` thêm các kiểm tra: footer khớp với file đầy đủ, tỷ lệ lỗi cài trong dung sai, mỗi capture Ibis có đúng một kết cục trong đáp án.

## 4. Phần B: nạp file vào lake

Theo `006`: PyIceberg trong Dagster **[chốt từ 006]**; Dagster sensor theo dõi landing. Code trong `pipelines/ingestion/` (bộ đọc format) và `pipelines/orchestration/dagster/` (asset, sensor), theo `decisions/007`.

### 4.1 Bảng `raw` (lớp "đã nhận gì, mỗi thứ một lần")

| Bảng | Một dòng là | Cột chính |
|---|---|---|
| `raw.landing_file` | Một file đã thấy | `file_name`, `connector`, `kind` (`settlement`/`reference`), `file_hash` (sha256), `size_bytes`, `delivered_at` (mtime), `ingested_at`, `status` (`loaded`/`rejected`/`duplicate`), `reject_reason`, `row_count` |
| `raw.ibis_stl_line` | Một dòng `SB` nguyên văn | `file_hash`, `file_name`, `line_no`, các trường `SB` dạng chuỗi nguyên văn, `ingested_at` |
| `raw.landing_quarantine` | Một dòng hỏng | `file_hash`, `line_no`, `raw_line`, `error` |
| `raw.ref_connector_cost`, `raw.ref_business_calendar` | Một dòng file tham chiếu, nguyên văn | `file_hash`, các cột của file |

Catalog: cùng Lakekeeper REST catalog và warehouse mà sink Iceberg, Trino, dbt đang dùng; PyIceberg (thêm vào project Dagster) **tạo và ghi** các bảng `raw.*` này, dbt khai báo chúng là `source`. Mọi cột dữ liệu ở `raw` giữ dạng chuỗi như trong file; ép kiểu ở dbt **[phán đoán]**, cùng tinh thần `raw` của CDC. Partition theo ngày của `ingested_at` hoặc không partition, builder chọn theo khối lượng (Ibis cả năm khoảng 200 nghìn dòng, `05` §16) **[phán đoán]**.

### 4.2 Luật nạp

1. Sensor quét gốc landing, xếp file theo `mtime` rồi tên. Mỗi file chưa có `file_hash` trong `raw.landing_file` thành một run.
2. **File trùng hash** (gửi lại y hệt): ghi `landing_file` với `status = duplicate`, không nạp dòng.
3. **Kiểm toàn vẹn** trước khi ghi dòng nào: thứ tự loại dòng, số dòng và tổng ở `SF`/`SC`/`RF`/`RC`/`FF` so với thân file. Sai thì `status = rejected`, lý do cụ thể, không ghi dòng nào. File thay thế đến sau là file khác hash nên được nạp bình thường.
4. **Dòng hỏng**: dòng `SB` không đúng **21** trường (`03` §3.2 ghi "22 trường" nhưng liệt kê 21 tên; danh sách tên là chuẩn, builder sửa con số trong `03`) hoặc số tiền không đọc được thì vào `raw.landing_quarantine`, các dòng còn lại vẫn nạp; `landing_file.status = loaded` kèm số dòng cô lập.
5. Ghi một file là **một commit Iceberg** cho cả `landing_file` và dòng của nó, hoặc ghi dòng trước rồi `landing_file` sau và coi `landing_file` là dấu đã xong; nạp lại sau crash không tạo dòng trùng **[phán đoán]**: builder chọn một trong hai và chứng minh bằng test crash giữa chừng.
6. **Bản sửa batch không xử lý ở `raw`**: `raw` giữ mọi file; việc "file mới nhất của mỗi `(connector, batch_id)` thay trọn batch" (`006` §3.4) làm ở dbt.
7. Bảng tham chiếu: mỗi file là một ảnh chụp đầy đủ; nạp như file thường (trùng hash bỏ qua).

`batch_id` của Ibis là **ngày trong tên file** (`03` §3.2: mỗi ngày là một batch) **[phán đoán]**. File chia phần (`NN` = 01, 02) là các phần của cùng batch; dòng rút tiền chỉ nằm ở phần cuối. Bản sửa của một batch là **một bộ file mới đủ mọi phần** của ngày đó, giao muộn hơn; batch hiện hành = bộ file có `delivered_at` mới nhất của ngày. File cắt cụt bị từ chối không bao giờ là batch hiện hành.

### 4.3 Chạy và giám sát

- Sensor mặc định theo `TOHAKU_DAGSTER_SCHEDULES` như các lịch khác. Mỗi lần nạp xong một file thì yêu cầu chạy dbt phần settlement và đối soát (cùng cơ chế automation của lát lake).
- Asset check: file `rejected` trong 24 giờ qua (WARN), tỷ lệ dòng cô lập > 1% của một file (WARN), không có file Ibis mới quá 2 ngày làm việc (ERROR).
- Alert Prometheus theo exporter đã có: thêm metric số file `rejected` và tuổi file Ibis mới nhất.

## 5. Phần C: chuẩn hoá và đối soát (dbt)

Model trong project dbt hiện có. Tên theo lớp `core` của lát lake **[phán đoán]**.

### 5.1 `core.settlement_line`

Mô hình settlement chung `03` §3.3, một dòng cho mỗi dòng `SB` của **batch hiện hành**:
- Batch hiện hành = bộ file `loaded` giao mới nhất của mỗi `(connector, batch_id)` (§4.2); dòng của bộ cũ cùng batch bị loại.
- Ép kiểu, đổi `CR`/`DR` thành dấu, gross/fee minor, `net = gross − fee`, `event_type` từ mã sự kiện, `settlement_date` từ tên file.
- Giữ `file_name`, `line_no`, `delivered_at` để truy vết.
- Hợp đồng: bộ đọc Kestrel, Heron sau này chỉ thêm một model staging ra cùng cột.

### 5.2 `core.connector_cost`, `core.business_calendar`

Từ ảnh chụp tham chiếu **mới nhất**. `connector_cost` kiểm SCD2: không chồng lấn `effective_from`/`effective_to` theo khoá tự nhiên (dbt test).

### 5.3 Sự kiện nội bộ

Nguồn: `core.stg_payment_attempt`. Model này **là lịch sử**, không phải trạng thái hiện tại: một dòng cho mỗi phiên bản nghiệp vụ (khử trùng theo `(pk, source_lsn)`). Một sự kiện capture = một attempt có `connector = 'ibis'` từng có phiên bản `status = 'charged'`; lấy **phiên bản `charged` đầu tiên** (theo `source_lsn`) của mỗi attempt, nên một attempt cho đúng một sự kiện dù sau đó có thêm phiên bản. Ngày sự kiện = `modified_at` của phiên bản đó đổi sang giờ VN (cột thời gian ở `events` là timestamp có múi giờ, UTC **[chưa kiểm]**, builder kiểm đầu tiên). Ngày đến hạn = ngày sự kiện + n ngày làm việc theo `core.business_calendar`, n là cam kết trong `connector_cost` (Ibis 3).

### 5.4 Ghép và trạng thái

Khoá ghép: `connector` + `external_ref` (`transaction_id` ↔ `connector_transaction_id`) + `event_type = settled`. Ghép nhiều-một (`02` §6.2) được phép.

`core.recon_internal` (một dòng mỗi sự kiện nội bộ):

| Trạng thái | Điều kiện |
|---|---|
| `matched` | Có dòng, gross và currency khớp, phí khớp phí kỳ vọng |
| `matched_with_diff` | Có dòng nhưng lệch gross (`diff_type = amount`) hoặc lệch phí (`diff_type = fee`); ghi cả hai giá trị |
| `pending` | Chưa có dòng, ngày báo cáo ≤ ngày đến hạn |
| `missing_in_file` | Chưa có dòng, ngày báo cáo > ngày đến hạn |

`core.recon_file_line` (một dòng mỗi dòng settlement): `matched`, `missing_internal` (không có sự kiện nội bộ), `duplicate` (bản thứ hai trở đi của cùng `external_ref` + `event_type`, trong cùng file hoặc khác file; bản đầu theo `delivered_at`, `line_no` là bản được ghép).

- Phí kỳ vọng = `connector_cost` có hiệu lực tại ngày sự kiện theo `card_scheme`, làm tròn như simulator (half-up tới minor unit) **[phán đoán]**: quy tắc làm tròn là hợp đồng, ghi trong README của module.
- Không có tolerance cho VND; USD so ở minor unit, cũng không có tolerance vì Ibis không quy đổi (`02` §6.2).
- **Ngày báo cáo** là tham số `as_of` (dbt var). Run do Dagster kích hoạt dùng ngày hiện tại; test luôn truyền `as_of` tường minh vì dữ liệu là thời gian giả lập; kết quả ghi rõ `as_of`. File đến muộn làm thay đổi kết quả ngày cũ (`02` §6.2): model chạy lại toàn bộ, không incremental **[phán đoán]**: khối lượng Ibis nhỏ; ghi ngưỡng chuyển sang incremental ở §8.
- Dòng `rút tiền` (payout) không ghép với sự kiện nội bộ; kiểm riêng: tổng net các dòng thanh toán của mọi phần trong batch = số tiền rút ở phần cuối (dbt test, WARN).

## 6. Đo độ đúng (A10)

Test tích hợp toàn tuyến, chỉ test đọc `.data/answers/`:

1. Dựng stack lake, chạy simulator `backfill` cho một cửa sổ ngắn (ví dụ 3 tháng, đủ để có một lần đổi phí, file muộn, bản sửa, file cắt cụt) **[phán đoán]**, rồi `settle`.
2. Bật CDC và sensor, chờ nạp xong, chạy dbt với `as_of` = ngày sau file cuối.
3. So `core.recon_internal` + `core.recon_file_line` với `recon_breaks.csv`:
   - **recall** = số khoản đáp án được pipeline báo đúng loại ÷ số khoản đáp án ≥ 0,99;
   - **báo nhầm** = số khoản pipeline báo lệch mà đáp án không có ÷ số khoản pipeline báo lệch ≤ 0,01.
   - Ánh xạ loại: `amount_diff`/`fee_diff` ↔ `matched_with_diff` + `diff_type`; `duplicate_*` ↔ `duplicate`.
4. So `raw.landing_file` với `file_events.csv`: mỗi lỗi file có đúng kết cục kỳ vọng.
5. So `pending`/`matched`/`missing_in_file` với `settlement_expected.csv.gz` ở ít nhất hai `as_of`: ngày sau file cuối, và một ngày giữa cửa sổ rơi vào giai đoạn D3 (có dòng trễ chưa về).

Dung sai 99%/1% là của dữ liệu cả năm; trên cửa sổ ngắn số khoản ít nên mục tiêu thật của test là **khớp tuyệt đối** với đáp án, và chỉ chấp nhận lệch khi giải thích được bằng một quy tắc đã ghi **[phán đoán]**.

## 7. Test khác

- **Simulator (unit):** format dòng `SB` và footer; tính ngày quyết toán qua cuối tuần, ngày lễ; làm tròn phí; mỗi loại lỗi cài đúng; cùng seed cùng byte.
- **Bộ đọc Ibis (unit, không cần stack):** file mẫu đúng; footer sai từng loại tổng; thiếu `FF`; dòng 21 trường; số tiền chữ; file rỗng; file chỉ có header; BOM UTF-8; dòng kết thúc CRLF.
- **Nạp (tích hợp):** nạp hai lần cùng thư mục không đổi số dòng; file trùng hash; crash giữa chừng rồi nạp lại; bản sửa đến sau bản gốc và (đảo thứ tự `mtime`) đến trước; hai phần của cùng ngày.
- **dbt:** test `unique`/`not_null` cho khoá; SCD2 không chồng lấn; mỗi sự kiện nội bộ đúng một trạng thái; mỗi dòng settlement đúng một trạng thái.

## 8. Rủi ro và giới hạn

- Luật merchant mới (T+7) chưa được xử lý vì không merchant mới nào đi qua Ibis; lát Kestrel/Heron cần nguồn ngày onboard (`merchant_profile`), không suy từ capture đầu tiên.
- Đối soát chạy lại toàn bộ mỗi lần: ổn với Ibis (≈ 200 nghìn dòng/năm); khi gộp ba connector (≈ 1 triệu dòng settlement, `05` §16) cần đo lại và cân nhắc incremental theo cửa sổ ngày đến hạn.
- Landing là thư mục cục bộ: môi trường thật cần nơi nhận file (SFTP hoặc bucket) có quyền chỉ ghi cho acquirer, và sensor đọc qua cấu hình; không đổi code nạp.
- File tham chiếu là ảnh chụp đầy đủ: ngoài đời biểu phí thường nằm ở DB billing (`03` §4.6); khi đó đổi nguồn của `raw.ref_connector_cost`, giữ nguyên `core.connector_cost`.
- Mã sự kiện Ibis tự đặt (OQ-03-04); đổi sang mã thật chỉ đổi bảng ánh xạ trong model staging.

## 9. Việc cho builder tự quyết

Tên chính xác của module, bảng và asset; cách sensor xếp lô; có dùng partition cho `raw` hay không; khối lượng cửa sổ của test toàn tuyến; cách ghi nguyên tử ở §4.2 mục 5; định dạng chi tiết của bộ mã sự kiện Ibis. Mọi lựa chọn ghi vào phần "Findings khi xây" của spec này.
