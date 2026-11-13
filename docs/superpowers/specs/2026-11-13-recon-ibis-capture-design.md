# Lát đối soát Ibis (chỉ giao dịch thanh toán): thiết kế

- Ngày: 2026-11-13
- Trạng thái: chờ duyệt
- Tài liệu nền: `docs/02` §6 (đối soát, KPI-RECON-*), `docs/03` §3.2–3.4 và §4.3, §4.6 (format file Ibis, mô hình settlement chung, `connector_cost`), `docs/05` §7, §10, §13.3 (luật sinh file, lỗi cài), `docs/decisions/006` (nguyên tắc dữ liệu, lát "luồng file của một connector").
- Phụ thuộc: lát lake raw/events/core đã ở `main` (`docs/decisions/009`, spec `2026-11-07-bronze-raw-redesign-design.md` và `2026-11-12-lake-production-hardening-design.md`); simulator lát 1 (đã ở `main`). Spec này viết lại sau khi đối chiếu với code của `main` ở commit `3f28f85`.

Ký hiệu: **[chốt]** người yêu cầu đã quyết; **[phán đoán]** người viết spec tự quyết, builder được đổi nếu ghi lý do; **[chưa kiểm]** giả định chưa được chứng minh.

## 1. Mục đích

Đưa nguồn thứ hai (file settlement của acquirer) và nguồn thứ ba (bảng biểu phí) vào nền tảng, và chạy đối soát đầu tiên, cho **một connector là Ibis** và **chỉ giao dịch thanh toán (capture)**. Đi trọn đường: simulator sinh file có cài lỗi kèm đáp án → pipeline nạp file → đối soát gắn trạng thái → đo độ đúng với đáp án.

Vì sao một connector, một loại sự kiện **[chốt]**: các quyết định chung (hợp đồng landing, cách nạp file, mô hình settlement chung, cách ghép và đo) lộ ra trên một format trước khi nhân lên ba. Ibis được chọn vì có footer tổng kiểm tra, đủ để thử từ chối file cắt cụt.

Vì sao không có refund, chargeback **[chốt]**: OLTP mới có `payment_intent`, `payment_attempt` qua CDC; simulator chưa sinh refund, dispute. Thêm chúng là một lát riêng, làm chung cho ba connector.

**Mục tiêu**

- Simulator sinh biểu phí `connector_cost` của Ibis và file `STL` mỗi ngày làm việc, đúng format `03` §3.2, có cài lỗi đối soát và lỗi file, kèm đáp án. Cùng seed thì ra cùng file.
- Pipeline nạp file và biểu phí vào lake: từ chối file cắt cụt, bỏ qua file gửi lại y hệt, bản sửa thay trọn batch, đánh dấu dòng hỏng mà vẫn nạp phần còn lại. Idempotent: nạp lại cùng thư mục không đổi kết quả.
- Đối soát gắn mỗi sự kiện capture qua Ibis và mỗi dòng file một trạng thái theo `02` §6.1, tính **theo ngày báo cáo `as_of`** (chỉ thấy file đã giao tới hết ngày đó); đạt A10 trên phạm vi lát: bắt ≥ 99% số khoản lệch đã cài, báo nhầm ≤ 1%.
- Có test tự động cho từng phần và một test toàn tuyến trên stack local.

**Không phải mục tiêu**

- Refund, chargeback, phí chargeback, ký quỹ; Kestrel, Heron; lệch tỷ giá (Ibis không có `fx_rate`).
- Câu chuyện D3 của `05` §9 (Ibis về trễ T+5..T+7) **[phán đoán]**: để cho lát phát hiện D3. "File muộn đổi kết quả cũ" (`02` §6.2) và `pending` vẫn được kiểm bằng file đến muộn và hai ngày `as_of`.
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
- **Không có câu chuyện D3** trong lát này (xem "Không phải mục tiêu"): mọi dòng của capture nằm trong file của ngày đến hạn. File chỉ đến muộn khi là một lỗi file (§3.4), và khi đó `delivered_at` của nó sau ngày đến hạn.
- Dòng `SB` cho mỗi capture: mã sự kiện thanh toán, `CR`, gross = số tiền capture (minor, không dấu), phí = theo `connector_cost` có hiệu lực tại ngày capture (giờ VN), làm tròn half-up tới đơn vị nhỏ nhất. Cuối file một dòng rút tiền (`DR`, tổng net). Mã sự kiện tự đặt, nhãn giả lập (OQ-03-04); bộ mã ghi trong README simulator và là một phần hợp đồng.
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

Lỗi file (`05` §10.2, phần của Ibis): 2 file đến muộn 1–2 ngày, 2 file gửi lại y hệt, 1 bản sửa (khoảng 10 dòng) cho một batch, 1 file cắt cụt (footer không khớp, hôm sau có bản đầy đủ), khoảng 17 dòng hỏng (một phần ba của 50, số tiền không đọc được hoặc thiếu cột). Một số ngày chia file 2 phần. Số lượng trên là tối thiểu cho cửa sổ test; mỗi loại có ít nhất một ca.

**Dòng hỏng là dòng thêm vào file** **[phán đoán]**, không thay dòng của capture nào, nên không đổi kết cục của capture và không phải một khoản lệch của A10. Nó chỉ được đếm trong footer và trong `file_events.csv` (`row_quarantined`).

Bản sửa batch và lỗi cài: đáp án ghi theo **trạng thái cuối** (sau bản sửa). Bản sửa đổi khoảng 10 dòng **không** chứa dòng có lỗi cài **[phán đoán]**, để đáp án không phụ thuộc vào thứ tự nạp. `duplicate_across_files`: bản gốc nằm ở batch không bị sửa.

Footer của file có lỗi đối soát vẫn **đúng** với nội dung file (lỗi đối soát không phải lỗi file). Dòng hỏng được tính vào footer như dòng thường **[phán đoán]**, để file chứa dòng hỏng không bị từ chối cả file.

Đáp án ghi vào `.data/answers/`:
- `recon_breaks.csv`: mỗi khoản lệch một dòng: `connector`, `break_type`, `connector_transaction_id`, `file_name` (nếu có), `settlement_date`, `expected_gross_minor`, `file_gross_minor`, `expected_fee_minor`, `file_fee_minor`. Một dòng trùng = một khoản (bản thừa).
- `file_events.csv`: mỗi lỗi file một dòng (`file_name`, `kind`, `expected_outcome`: `rejected` / `skipped` / `replaces_batch` / `loaded_late` / `row_quarantined`, kèm số dòng hỏng).
- `settlement_expected.csv.gz`: mọi capture qua Ibis: `connector_transaction_id`, `vn_event_date`, `due_date`, tên file chứa dòng và `delivered_at` (UTC) của bản hiện hành, hoặc rỗng nếu `missing_in_file`. Từ đó test tự suy ra kết cục kỳ vọng ở bất kỳ `as_of`: chưa giao tới hết ngày `as_of` thì `pending` nếu `as_of` ≤ `due_date`, ngược lại `missing_in_file`.

Câu chuyện D3 và D4 của `05` §9 không có trong lát này.

### 3.5 Tính lặp lại và kiểm tra

Cùng seed, cùng OLTP thì ra cùng file từng byte (trừ `mtime`). `settle --truncate` xoá `landing/ibis`, `landing/reference` và các đáp án của lệnh này rồi sinh lại. Các bất biến (footer khớp file đầy đủ, tỷ lệ lỗi trong dung sai, mỗi capture đúng một kết cục) là unit test của `settle`, không thêm vào `check`. `mtime` luôn là thời điểm UTC có múi giờ.

## 4. Phần B: nạp file vào lake

Theo `006`: PyIceberg trong Dagster **[chốt từ 006]**; Dagster sensor theo dõi landing. Toàn bộ code nạp nằm trong package Dagster (`pipelines/orchestration/dagster/src/tohaku_lake/landing/`) **[phán đoán]**: cùng project Python với asset dùng nó, không thêm một project uv; bộ đọc format là hàm thuần nên tách ra sau này là việc đổi chỗ.

### 4.1 Bảng `raw` (lớp "đã nhận gì, mỗi thứ một lần")

| Bảng | Một dòng là | Cột chính |
|---|---|---|
| `raw.landing_file` | Một lần thấy một file | `file_name`, `connector`, `kind` (`settlement`/`reference`), `file_hash` (sha256), `size_bytes`, `delivered_at` (mtime, UTC có múi giờ), `ingested_at`, `status` (`loaded`/`rejected`/`duplicate`), `reject_reason`, `row_count`, `bad_row_count` |
| `raw.ibis_stl_line` | Một dòng `SB` nguyên văn, **kể cả dòng hỏng** | `file_hash`, `file_name`, `line_no`, `raw_line`, `field_count`, `fields` (mảng chuỗi), `ingested_at` |
| `raw.ref_connector_cost`, `raw.ref_business_calendar` | Một dòng file tham chiếu, nguyên văn | `file_hash`, các cột của file |

Catalog: cùng Lakekeeper REST catalog, warehouse `tohaku` và cùng tiền tố namespace (`LakeResource.schema_prefix`, test dùng `test_<run_id>_`) mà sink Iceberg, Trino, dbt đang dùng; PyIceberg (thêm vào project Dagster) **tạo và ghi** các bảng `raw.*` này, dbt khai báo chúng là `source`. Các bảng này **không** nằm trong `SOURCE_TABLES` (đó là danh sách bảng CDC): job `maintenance`, check schema và observe của CDC không đụng tới chúng. Khối lượng nhỏ (vài trăm file mỗi năm) nên chưa cần compaction; nếu cần, thêm job riêng. Mọi cột dữ liệu ở `raw` giữ dạng chuỗi như trong file; ép kiểu ở dbt **[phán đoán]**, cùng tinh thần `raw` của CDC. Partition theo ngày của `ingested_at` hoặc không partition, builder chọn theo khối lượng (Ibis cả năm khoảng 200 nghìn dòng, `05` §16) **[phán đoán]**.

### 4.2 Luật nạp

1. Sensor quét gốc landing, xếp file theo `mtime` rồi tên. Một file là "đã thấy" khi bộ ba `(file_hash, file_name, delivered_at)` đã có trong `raw.landing_file`. Mỗi tick nạp mọi file chưa thấy trong **một** run; run mang tag `tohaku/landing` giới hạn 1 trong `dagster.yaml` (cùng cơ chế với `tohaku/dbt-lake`) và `run_key` theo tập bộ ba, nên hai run không nạp chồng nhau.
2. **File trùng hash** (gửi lại y hệt, khác tên hoặc `delivered_at`): ghi một dòng `landing_file` với `status = duplicate` cho mỗi bộ ba, không nạp dòng.
3. **Kiểm toàn vẹn** trước khi ghi dòng nào: tên file, mã hoá UTF-8, thứ tự loại dòng, số dòng và tổng ở `SF`/`SC`/`RF`/`RC`/`FF` so với thân file. Sai thì `status = rejected`, lý do cụ thể, không ghi dòng nào. File thay thế đến sau là file khác hash nên được nạp bình thường. **Mọi lỗi khi đọc một file** (kể cả lỗi không lường trước ở bước đọc) chỉ làm file đó `rejected` với lý do `unreadable`; các file sau vẫn được nạp. Lỗi khi ghi vào catalog thì không bị nuốt: run lỗi và tick sau thử lại.
4. **Dòng hỏng**: dòng `SB` không đúng **21** trường (`03` §3.2 ghi "22 trường" nhưng liệt kê 21 tên; danh sách tên là chuẩn, builder sửa con số trong `03`) hoặc số tiền không phải số nguyên không âm. Dòng vẫn được ghi vào `raw.ibis_stl_line` nguyên văn (theo `009`: `raw` là "đã nhận gì"); dbt đánh dấu là không hợp lệ và loại khỏi `core.settlement_line`. `landing_file.bad_row_count` ghi số dòng này; các dòng còn lại vẫn nạp, `status = loaded`.
5. **`raw` chỉ ghi thêm, không bao giờ `DELETE`** (`009`, `maintenance.py`). Ghi dòng của file trước, ghi `landing_file` sau cùng làm dấu đã xong. Crash giữa chừng thì lần sau file vẫn "chưa thấy" và được ghi lại: dòng bị trùng vật lý, và `core` khử trùng theo `(file_hash, line_no)` như `009` §2 làm với CDC.
6. **Bản sửa batch không xử lý ở `raw`**: `raw` giữ mọi file; việc chọn bản hiện hành làm ở dbt (§5.1).
7. Bảng tham chiếu: mỗi file là một ảnh chụp đầy đủ; nạp như file thường (trùng hash chỉ ghi `duplicate`).

`batch_id` của Ibis là **ngày trong tên file** (`03` §3.2: mỗi ngày là một batch) **[phán đoán]**. File chia phần (`NN` = 01, 02) là các phần của cùng batch; dòng rút tiền chỉ nằm ở phần cuối. Bản sửa của một batch là **một bộ file mới đủ mọi phần** của ngày đó, giao muộn hơn. Phần hiện hành của batch = với mỗi `(connector, batch_id, part)`, file `loaded` có `delivered_at` mới nhất (và đã giao tới hết ngày `as_of`). Giới hạn đã biết: bản sửa ít phần hơn bản gốc sẽ để lại phần cũ; chấp nhận vì bản sửa là bộ đủ phần. File cắt cụt bị từ chối không bao giờ là phần hiện hành.

### 4.3 Chạy và giám sát

- Sensor mặc định theo `TOHAKU_DAGSTER_SCHEDULES` như các lịch khác. Các bảng `raw` của landing là các asset của một multi-asset nạp (khoá `raw/<bảng>`, trùng khoá `source` của dbt), nên model dbt phụ thuộc chúng và chạy theo `AutomationCondition.eager()`.
- **Model landing và đối soát là một asset dbt riêng `recon_dbt`** (tag dbt `recon`), tách khỏi `lake_dbt` (`exclude="tag:recon"`): bảng landing có thể chưa tồn tại và một model lỗi không được làm hỏng việc nạp `events`; đối soát không rebuild mỗi lần CDC commit và không chiếm pool `dbt_lake` của việc nạp `events`. `recon_dbt` có tag run và pool riêng, giới hạn 1.
- Asset check (đưa vào `ALL_CHECKS` và `CHECK_NAMES` của exporter): có file `rejected` trong 24 giờ qua (WARN); không có file Ibis mới quá 2 ngày làm việc tính từ **ảnh chụp lịch mới nhất**, hàm tính nhận `now` làm tham số (ERROR). Ở local dữ liệu giả lập dừng ở quá khứ nên check và alert này luôn đỏ; README ghi rõ, và test dùng `now` giả lập.
- Alert Prometheus theo exporter đã có: thêm metric số file `rejected` và tuổi file Ibis mới nhất.

## 5. Phần C: chuẩn hoá và đối soát (dbt)

Model trong project dbt hiện có (`pipelines/transform/dbt`), lớp `core` theo `009`, mọi model dưới đây mang tag `recon` (chạy trong `recon_dbt`, §4.3). `core` mặc định là view; các model đối soát cấu hình `table` rõ ràng. Test độ duy nhất quét toàn bảng theo quy ước của main: chỉ chạy ở CI (`var ci_guards`).

### 5.1 `core.settlement_line`

Mô hình settlement chung `03` §3.3, một dòng cho mỗi dòng `SB` của **batch hiện hành**:
- Chỉ xét file đã giao tới hết ngày `as_of` (giờ VN; biến dbt `as_of`, mặc định ngày hiện tại) **trước** khi chọn phần hiện hành `(connector, batch_id, part)` (§4.2); dòng của bản cũ cùng phần bị loại. File giao sau `as_of` hoàn toàn vô hình.
- Khử trùng vật lý theo `(file_hash, line_no)` (§4.2 mục 5); bỏ dòng không hợp lệ (§4.2 mục 4).
- Ép kiểu, đổi `CR`/`DR` thành dấu, gross/fee minor, `net = gross − fee`, `event_type` từ mã sự kiện, `settlement_date` từ tên file.
- Giữ `file_name`, `line_no`, `delivered_at` để truy vết.
- Hợp đồng: bộ đọc Kestrel, Heron sau này chỉ thêm một model staging ra cùng cột.

### 5.2 `core.connector_cost`, `core.business_calendar`

Từ ảnh chụp tham chiếu **mới nhất**. `connector_cost` kiểm SCD2: không chồng lấn `effective_from`/`effective_to` theo khoá tự nhiên (dbt test).

### 5.3 Sự kiện nội bộ

Nguồn: `core.stg_payment_attempt`. Model này **là lịch sử**, không phải trạng thái hiện tại: một dòng cho mỗi phiên bản nghiệp vụ (khử trùng theo `(pk, source_lsn)`). Một sự kiện capture = một attempt có `connector = 'ibis'` từng có phiên bản `status = 'charged'`; lấy **phiên bản `charged` đầu tiên** (theo `source_lsn`) của mỗi attempt, nên một attempt cho đúng một sự kiện dù sau đó có thêm phiên bản. Ngày sự kiện = `modified_at` của phiên bản đó đổi sang giờ VN (`modified_at` ở `events` là `timestamp(6)` không múi giờ, giá trị UTC: `type_maps/payment_attempt.yml` ép từ `io.debezium.time.MicroTimestamp`; builder xác nhận một lần bằng một dòng thật và thêm test cho capture 00:00–06:59 giờ VN). Giờ capture của simulator (`modified_at` hiện tại của attempt) bằng giờ capture ở đây chỉ khi không có cập nhật nào sau `charged`: simulator có unit test cho điều đó. Ngày đến hạn = ngày sự kiện + n ngày làm việc theo `core.business_calendar`, n là cam kết trong `connector_cost` (Ibis 3).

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
- **Ngày báo cáo** là tham số `as_of` (dbt var, một biến dùng chung cho `settlement_line` và các model `recon_*`). Run do Dagster kích hoạt dùng ngày hiện tại; test luôn truyền `as_of` tường minh vì dữ liệu là thời gian giả lập; kết quả ghi rõ `as_of`. `pending` / `missing_in_file` được tính từ dòng đã giao tới hết ngày `as_of`. File đến muộn làm thay đổi kết quả ngày cũ (`02` §6.2): model chạy lại toàn bộ, không incremental **[phán đoán]**: khối lượng Ibis nhỏ; ghi ngưỡng chuyển sang incremental ở §8.
- Dòng `rút tiền` (payout) không ghép với sự kiện nội bộ; kiểm riêng: tổng net các dòng thanh toán của mọi phần trong batch = số tiền rút ở phần cuối (dbt test, WARN).

## 6. Đo độ đúng (A10)

Test tích hợp toàn tuyến, chỉ test đọc `.data/answers/`:

1. Dựng stack lake, chạy simulator `backfill` cho một cửa sổ ngắn (2026-03-16 → 2026-04-30: có đổi phí 1/4, file muộn, bản sửa, file cắt cụt) **[phán đoán]**, rồi `settle`.
2. Đưa các dòng `payment_attempt`, `payment_intent` của OLTP vào Kafka bằng `DebeziumFixtureProducer` (mỗi dòng một event dạng snapshot `r`) rồi chạy sink thật và dbt; **Debezium thật không nằm trong test này** vì nghiệm thu CDC với nguồn thật vẫn BLOCKED (README), và CI không có Postgres nguồn. Bật sensor, chờ nạp xong, chạy dbt với `as_of` tương ứng.
3. So `core.recon_internal` + `core.recon_file_line` với `recon_breaks.csv`:
   - **recall** = số khoản đáp án được pipeline báo đúng loại ÷ số khoản đáp án ≥ 0,99;
   - **báo nhầm** = số khoản pipeline báo lệch mà đáp án không có ÷ số khoản pipeline báo lệch ≤ 0,01.
   - Ánh xạ loại: `amount_diff`/`fee_diff` ↔ `matched_with_diff` + `diff_type`; `duplicate_*` ↔ `duplicate`.
4. So `raw.landing_file` với `file_events.csv`: mỗi lỗi file có đúng kết cục kỳ vọng.
5. So `pending`/`matched`/`missing_in_file` với `settlement_expected.csv.gz` ở hai `as_of`: 2026-05-15 (sau file cuối) và 2026-04-10 (giữa cửa sổ: nhiều file đã nằm trong landing nhưng giao sau ngày đó, nên phải vô hình; có file `late` chưa về).

Dung sai 99%/1% là của dữ liệu cả năm; trên cửa sổ ngắn số khoản ít nên mục tiêu thật của test là **khớp tuyệt đối** với đáp án, và chỉ chấp nhận lệch khi giải thích được bằng một quy tắc đã ghi **[phán đoán]**.

## 7. Test khác

Danh sách test chi tiết của từng phần nằm trong plan (`docs/superpowers/plans/2026-11-13-recon-ibis-capture.md`), mỗi task một nhóm. Các nhóm: simulator (format, ngày quyết toán, làm tròn phí, từng loại lỗi, cùng seed cùng byte); bộ đọc Ibis (không cần stack); nạp (trùng, crash, thứ tự đến, file lạ, hai run chồng); dbt (độ duy nhất, SCD2, `as_of`, một trạng thái cho mỗi dòng).

## 8. Rủi ro và giới hạn

- Luật merchant mới (T+7) chưa được xử lý vì không merchant mới nào đi qua Ibis; lát Kestrel/Heron cần nguồn ngày onboard (`merchant_profile`), không suy từ capture đầu tiên.
- Câu chuyện D3 chưa có trong simulator; khi thêm, dòng về trễ phải đi qua cùng `delivered_at` và `as_of` như file muộn.
- `recon_dbt` rebuild toàn bộ mỗi lần có file landing mới hoặc `core.stg_payment_attempt` đổi. Khi CDC commit liên tục, tần suất này cao: tăng khoảng cách tối thiểu giữa hai run hoặc chuyển incremental khi đo thấy chậm.
- Đối soát chạy lại toàn bộ mỗi lần: ổn với Ibis (≈ 200 nghìn dòng/năm); khi gộp ba connector (≈ 1 triệu dòng settlement, `05` §16) cần đo lại và cân nhắc incremental theo cửa sổ ngày đến hạn.
- Landing là thư mục cục bộ: môi trường thật cần nơi nhận file (SFTP hoặc bucket) có quyền chỉ ghi cho acquirer, và sensor đọc qua cấu hình; không đổi code nạp.
- File tham chiếu là ảnh chụp đầy đủ: ngoài đời biểu phí thường nằm ở DB billing (`03` §4.6); khi đó đổi nguồn của `raw.ref_connector_cost`, giữ nguyên `core.connector_cost`.
- Mã sự kiện Ibis tự đặt (OQ-03-04); đổi sang mã thật chỉ đổi bảng ánh xạ trong model staging.

## 9. Việc cho builder tự quyết

Tên chính xác của module, bảng và asset; cách sensor xếp lô; có dùng partition cho `raw` hay không; khối lượng cửa sổ của test toàn tuyến; cách ghi nguyên tử ở §4.2 mục 5; định dạng chi tiết của bộ mã sự kiện Ibis. Mọi lựa chọn ghi vào phần "Findings khi xây" của spec này.
