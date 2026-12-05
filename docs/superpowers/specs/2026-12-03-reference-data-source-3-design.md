# Thiết kế lát S8 — Nguồn 3: Dữ liệu tham chiếu và tỷ giá (`fx_rate`, `mcc`, `merchant_profile`, `merchant_pricing`)

- **Ngày:** 2026-12-03
- **Trạng thái:** Bản nháp chờ duyệt (đã cập nhật sau rà soát 10 điểm nghiêm trọng/quan trọng và các điểm nhỏ)
- **Tham chiếu:** [02-business-problems.md](../../02-business-problems.md), [03-data-sources.md](../../03-data-sources.md) (§4), [05-fake-data-rules.md](../../05-fake-data-rules.md) (§8), [decisions/006](../../decisions/006-tech-stack-lakehouse.md), [docs/STATUS.md](../../STATUS.md)

## 1. Mục tiêu và ý đồ (Intent & Why)

Hoàn thiện **Nguồn 3** (4 bảng tham chiếu còn thiếu sau S6, bên cạnh `connector_cost` và `business_calendar` đã có) theo cả hai đầu — **tạo/tải dữ liệu sát thực tế** và **nạp xử lý chuẩn production** vào lakehouse (`landing` → `raw` → `core`).

- **Vì sao làm ngay bây giờ:**
  - Nền tảng cần bộ dữ liệu mô phỏng bám sát thực tế và bao phủ đủ các tình huống nghiệp vụ phổ biến (tỷ giá Vietcombank thật, mã MCC ISO 18245 thật, khung biểu phí Stripe/Adyen/Visa APAC) trên một pipeline chuẩn production chạy thông suốt, sẵn sàng chuyển đổi sang nguồn dữ liệu thật bằng cấu hình khi tiếp nhận nguồn chính thức.
  - Bài toán 1 (Hiệu suất thanh toán) dù không cần Nguồn 2 nhưng vẫn cần `fx_rate` (quy đổi USD → VND cho GMV và `KPI-PERF-03`), `merchant_profile` (tên hiển thị, lọc `is_test`, phân nhóm `segment`), và `mcc` (chiều ngành hàng). Bài toán 3 (Phí & biên lợi nhuận) cần thêm `merchant_pricing`.
  - Đưa trọn Nguồn 3 vào `core` trước giúp khóa chặt các chiều dimension dùng chung trước khi thiết kế tầng `marts` (Gold).

## 2. Phạm vi: Goals, Non-goals, Anti-goals

### Goals
1. Đưa đủ 4 bảng (`fx_rate`, `mcc`, `merchant_profile`, `merchant_pricing`) từ nguồn tạo/tải vào `landing/reference/` → `raw.ref_*` → `core.*`.
2. Dữ liệu `fx_rate` lịch sử 12 tháng lấy tỷ giá **mua chuyển khoản (`transfer`)** thật từ Vietcombank, đồng thời có job Dagster chạy hằng ngày tự động lấy tỷ giá mới nhất vào lakehouse (dự phòng `open.er-api.com` khi VCB lỗi, không dùng Frankfurter vì đã kiểm chứng thực tế Frankfurter/ECB không hỗ trợ `VND`).
3. Dữ liệu `mcc` lấy từ bộ mã mở `greggles/mcc-codes` (ISO 18245) kèm phân nhóm `mcc_group`.
4. Dữ liệu `merchant_profile` và `merchant_pricing` khớp 100% với danh sách merchant của `simulator/` và giữ lịch sử thay đổi theo chuẩn SCD2 đúng như `05-fake-data-rules.md` §8.
5. Kiểm tra chất lượng dữ liệu (DQ checks đầy đủ cho SCD2, point-in-time join, ngưỡng tối thiểu chống file cụt), cảnh báo monitoring nhận biết ngày nghỉ lễ từ `business_calendar`, và test tự động (unit + integration).

### Non-goals
- Chưa thiết kế hay dựng tầng `marts` (Gold / mô hình Kimball) cho Bài toán 1 hoặc Bài toán 3 trong lát này.
- Chưa hỗ trợ mô hình giá IC++ và bảng `interchange_rate` (`03` §4.2 để giai đoạn sau).
- Chưa làm các connector còn lại của Nguồn 2 (Kestrel, Heron) hay refund/chargeback.

### Anti-goals
- Không để `simulator/` và `pipelines/` import lẫn nhau; giao tiếp duy nhất qua thư mục `landing/reference/` (file CSV + cơ chế ghi nguyên tử `.tmp`).
- Không lặp lại cùng một logic HTTP gọi API tỷ giá ở cả hai nơi: `simulator/` chỉ lo backfill lịch sử theo ngày, `pipelines/` (Dagster) chỉ lo lấy tỷ giá ngày hiện tại hằng ngày.
- Không để API tỷ giá chậm/lỗi làm sập pipeline downstream hoặc sinh ra ngày bị khuyết/trùng trong `core.fx_rate`.
- Không ghi đè làm mất lịch sử SCD2 khi `merchant_profile` hoặc `merchant_pricing` có thay đổi giữa năm, và không để file bị cụt thay thế bảng `core.*`.
- Không gọi mạng thật trong unit test hay CI bắt buộc: test dùng HTTP mock và fixture cục bộ.

## 3. Ràng buộc kỹ thuật và vận hành

- Tuân thủ kiến trúc S6 hiện có ở [reference.py](../../../pipelines/orchestration/dagster/src/tohaku_lake/landing/reference.py), [store.py](../../../pipelines/orchestration/dagster/src/tohaku_lake/landing/store.py), và [connector_cost.sql](../../../pipelines/transform/dbt/models/core/connector_cost.sql).
- **Quy tắc múi giờ cho SCD2 (bắt buộc):** `effective_from` và `effective_to` là kiểu `DATE` theo giờ Việt Nam (`Asia/Ho_Chi_Minh`), trong khi `created_at` ở OLTP/lake là timestamp UTC. Mọi phép so khớp theo thời điểm (cả trong DQ lẫn mọi join downstream) **bắt buộc** quy về ngày giờ Việt Nam bằng `CAST(created_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date)` trước khi so sánh `>= effective_from AND (effective_to IS NULL OR < effective_to)`.
- **Ranh giới chạy dbt/Dagster & trigger tự động:**
  - Bốn model `core.fx_rate`, `core.mcc`, `core.merchant_profile`, `core.merchant_pricing` thuộc **`lake_dbt`** (namespace `core`, **không** gắn `tag:recon` và **không** lọc `as_of`), để Bài toán 1 và các luồng khác dùng ngay mà không phụ thuộc `recon_dbt`.
  - Nối dependency từ `landing_ingest` (`AssetKey(["raw", "ref_*"])`) sang `lake_dbt` (`AutomationCondition.eager()`), để khi `fx_rate_daily_job` hoặc `landing_ingest` nạp file mới vào `raw.ref_*`, `lake_dbt` tự động rebuild `core.*`.
  - Giữ cột `delivered_at` trên `core.fx_rate` để `recon_dbt` có thể lọc `delivered_at <= as_of` khi chạy backfill/verify quá khứ. Cả 4 model `core.*` mới dùng đúng pattern `latest_ingest` (`MAX(r.ingested_at)` theo `file_hash`) giống `connector_cost.sql`.
- **Phân tách `connector` trong `raw.landing_file`:** `_classify_path` trong `ingest.py` tách thành `ref_<kind>` (ví dụ `ref_fx_rate`, `ref_mcc`, `ref_merchant_profile`, `ref_merchant_pricing`, `ref_connector_cost`, `ref_business_calendar`) thay vì gộp chung `"reference"`, giúp metric và alert phân biệt chính xác từng bảng tham chiếu.
- **Tối ưu & bảo trì:**
  - `landing_ingest` truyền `existing_rows` / index vào `ingest_file()` thay vì full-scan lại `raw.landing_file` cho mỗi file ($O(N^2)$).
  - Bổ sung `raw.ref_*`, `raw.landing_file`, `raw.ibis_stl_line` vào `maintenance.py` (`expire_snapshots` / `optimize` / `remove_orphan_files`) để tránh tích lũy small files từ `fx_rate_daily_job`.
- **Quy tắc chọn snapshot cho `mcc`, `merchant_profile`, `merchant_pricing`:** Mỗi file CSV là full snapshot; `core.*` luôn lấy toàn bộ các dòng từ snapshot `status = 'loaded'` mới nhất theo `(delivered_at DESC, ingested_at DESC, file_hash DESC)`. Nếu giao lại một file SCD2 đã sửa lịch sử thì snapshot mới nhất thay thế trọn bảng `core.*` (không gộp thủ công các file cũ).
- **Chống file bị cụt (truncation guard):** Không hardcode ngưỡng số dòng trong `landing_ingest`; cấu hình qua `Settings` / env (ví dụ theo `min_merchants` và `min_mcc_rows`: `merchant_profile >= min_merchants`, `merchant_pricing >= min_merchants * 10`, `mcc >= min_mcc_rows`). File dưới ngưỡng bị từ chối bằng `RejectedFile("bad_structure", ...)`.
- **Chuẩn giá trị `data_origin`:** 5 giá trị thống nhất trên các bảng tham chiếu: `"real"` (tỷ giá mua chuyển khoản VCB, mã MCC gốc), `"real_midmarket"` (tỷ giá giữa thị trường từ `open.er-api.com`), `"carried_forward"` (dòng tỷ giá lùi từ ngày trước), `"reference_pattern"` (`connector_cost`, `merchant_pricing`), `"simulated"` (`business_calendar`, `merchant_profile`).
- Mã nguồn, docstring, comment, tên biến/hàm viết bằng tiếng Anh; tài liệu trong `docs/` viết tiếng Việt.

## 4. Kiến trúc luồng dữ liệu

```
[1] Dữ liệu lịch sử / giả lập (simulator)
     ├─ Backfill lịch sử fx_rate (VCB ?date=YYYY-MM-DD, cache .data/vendor/fx_rate/) ─┐
     ├─ Tải greggles/mcc-codes (cache .data/vendor/mcc/)                             ├─► landing/reference/<kind>/<kind>_<yyyymmdd>.csv
     └─ Sinh merchant_profile & merchant_pricing (SCD2, khớp OLTP)                  ─┘

[2] Job tỷ giá hằng ngày (Dagster: fx_rate_daily_job)
     └─ Gọi VCB ngày hiện tại → fallback open.er-api.com → fallback carry_forward   ─► landing/reference/fx_rate/fx_rate_<yyyymmdd>.csv

[3] Pipeline nạp & chuẩn hoá (dùng lại khung S6)
     landing/reference/<kind>/ ─► landing_sensor / landing_ingest (PyIceberg) ─► raw.ref_<kind> ─► dbt (lake_dbt) ─► core.<kind>
```

### Quy ước thư mục và tên file ở `landing/reference/`
- `landing/reference/fx_rate/fx_rate_<yyyymmdd>.csv`
- `landing/reference/mcc/mcc_<yyyymmdd>.csv`
- `landing/reference/merchant_profile/merchant_profile_<yyyymmdd>.csv`
- `landing/reference/merchant_pricing/merchant_pricing_<yyyymmdd>.csv`

## 5. Thiết kế chi tiết từng bảng

### 5.1 `fx_rate` (`USD → VND`)

- **Phạm vi chiều quy đổi:** Chỉ lưu một chiều **`USD → VND`** (`base_currency = 'USD'`, `quote_currency = 'VND'`).
- **Cột CSV & `core.fx_rate`:**
  | Cột | Kiểu ở `core` | Ý nghĩa |
  |---|---|---|
  | `rate_date` | `date` | Ngày áp dụng theo giờ Việt Nam (`Asia/Ho_Chi_Minh`) |
  | `base_currency` | `varchar` | `USD` |
  | `quote_currency` | `varchar` | `VND` |
  | `rate` | `decimal(18, 4)` | Số VND cho 1 USD — **tỷ giá mua chuyển khoản** (`transfer` trong JSON của VCB; hoặc mid-market nếu từ `open.er-api.com`) |
  | `source` | `varchar` | `vcb_transfer`, `open_er_api_fallback`, hoặc `carry_forward` |
  | `data_origin` | `varchar` | `real` (VCB), `real_midmarket` (`open.er-api.com`), hoặc `carried_forward` (khi `source = 'carry_forward'`) |

- **Phân tách chủ sở hữu giữa `simulator/` và `pipelines/`:**
  1. **`simulator/` — chỉ làm backfill lịch sử (không chạy hằng ngày):**
     - Đã kiểm chứng thực tế ngày 2026-12-03: endpoint `https://www.vietcombank.com.vn/api/exchangerates?date=YYYY-MM-DD` trả về dữ liệu lịch sử thật (kể cả `2025-10-01` và dịp Tết `2026-02-17` với giá chốt gần nhất của VCB).
     - CLI `simulator` tải trọn khoảng `[window_start - 10 ngày, window_end_exclusive)` (`2025-09-21` → `2026-09-30`), giãn cách lịch sự, có retry/backoff và lưu cache thô **theo từng ngày** (`YYYY-MM-DD.json`) ở `.data/vendor/fx_rate/` ngay sau mỗi response thành công để có thể resume nếu bị ngắt. Nếu một ngày lịch sử bị thiếu hoặc lỗi mạng khi tải: lùi lấy giá ngày gần nhất trước đó và gắn `source = 'carry_forward'`, `data_origin = 'carried_forward'`.
     - Xuất file `landing/reference/fx_rate/fx_rate_20250921_20260930.csv` (hoặc `fx_rate_<yyyymmdd>.csv` theo ngày cuối) qua lệnh riêng (`tohaku-sim reference`) độc lập với `tohaku-sim settle`.
     - *Lưu ý điều khoản (`03` OQ-03-01):* Endpoint VCB chưa có tài liệu chính thức; giai đoạn mô phỏng phi thương mại chỉ dùng để dựng fixture cục bộ và ghi nguồn Vietcombank. Khi đưa vào vận hành thương mại với dữ liệu thật cần rà soát điều khoản hoặc đổi sang nguồn tỷ giá có hợp đồng chính thức.
  2. **`pipelines/` (Dagster `fx_rate_daily_job`) — chỉ lấy tỷ giá ngày hiện tại hằng ngày:**
     - Chạy theo lịch hằng ngày (`17:30` `Asia/Ho_Chi_Minh`, mặc định `STOPPED` trên local giống các lịch Dagster khác).
     - Gọi VCB API cho ngày hôm nay (`today` giờ VN), lấy trường `transfer` của `USD` và kiểm tra trường `Date` trong JSON để phát hiện trường hợp API trả dữ liệu cũ (stale).
     - Nếu VCB lỗi HTTP/timeout/thiếu USD → fallback sang `https://open.er-api.com/v6/latest/USD` (bản miễn phí không cần API key, chỉ trả tỷ giá mới nhất và cập nhật ~1 lần/ngày). **Bắt buộc** kiểm tra ngày của `time_last_update_unix` (quy về `Asia/Ho_Chi_Minh`): chỉ chấp nhận và ghi khi ngày của response khớp đúng `today` (ngày đích đang chạy); nếu lệch ngày (ví dụ job chạy bù cho ngày cũ) thì **không** ghi từ `open.er-api.com` mà rơi xuống `carry_forward`. Ghi nhận nguồn (`ExchangeRate-API`) và giới hạn tần suất gọi trong metadata/doc. Nếu dùng được thì gắn `source = 'open_er_api_fallback'`, `data_origin = 'real_midmarket'`.
     - Nếu cả hai đều lỗi → quét các file trong `landing/reference/fx_rate/`, validate từng file qua `parse_reference("fx_rate", ...)` (bỏ qua file lỗi/cụt), lọc các dòng hợp lệ có `rate_date < target_date` và `rate > 0`, rồi chọn dòng có `rate_date` lớn nhất để ghi dòng `carry_forward` (`source = 'carry_forward'`, `data_origin = 'carried_forward'`). Nếu chưa có bất kỳ file tỷ giá hợp lệ nào trước đó (cold start), job fail rõ ràng và báo lỗi thay vì tự bịa tỷ giá.
     - Xuất `landing/reference/fx_rate/fx_rate_<yyyymmdd>.csv` (ghi nguyên tử qua `.tmp`).
- **Hợp nhất & quy ước tiêu thụ ở `core.fx_rate`:**
  - Chấp nhận cả file backfill nhiều ngày lẫn file tăng dần từng ngày.
  - Khử trùng theo `(rate_date, base_currency, quote_currency)`, giữ bản mới nhất theo `(delivered_at DESC, ingested_at DESC, file_hash DESC)` (kèm `latest_ingest`), giữ lại cột `delivered_at`.
  - Quy tắc cho downstream (`Bài toán 1` chạy hằng giờ / `recon_dbt_daily` chạy `06:15` VN trước giờ chốt `17:30`): khi tỷ giá ngày `T` chưa về, join lấy `rate_date <= tx_date` gần nhất. Khi `source = 'open_er_api_fallback'` (`real_midmarket`), `KPI-RECON-04` gắn cờ `low_confidence` để tránh báo lệch tỷ giá giả do chênh spread ~50–100 bps so với VCB.

### 5.2 `mcc`

- **Nguồn dữ liệu:** Tải `mcc_codes.csv` từ `greggles/mcc-codes` (Unlicense, lưu ở `.data/vendor/mcc/`).
  - Cột mô tả lấy theo thứ tự ưu tiên: `edited_description` → nếu rỗng thì `usda_description` → nếu rỗng thì `irs_description`.
  - Ánh xạ qua file mapping nội bộ trong `simulator/` sang `mcc_group` (`retail`, `travel`, `digital_services`, `education`, `food_beverage`, `utilities`, `other`); mọi mã chưa có trong mapping mặc định nhận `"other"`.
- **Cột CSV & `core.mcc`:** `mcc` (`varchar`, giữ nguyên 4 chữ số kể cả số 0 đầu như `"0742"` — parser đọc chuỗi, tuyệt đối không ép kiểu số nguyên), `description` (`varchar`), `mcc_group` (`varchar`), `data_origin` (`varchar`, giá trị `"real"`).
- **Khớp với OLTP:** `simulator/config/default.yaml` là nguồn chung cho cả `business_profile.merchant_category_code`, hệ số refund theo MCC, và `merchant_profile.mcc` nên đảm bảo khớp 100%.

### 5.3 `merchant_profile` (SCD2)

- **Nguồn dữ liệu:** Sinh trong `simulator/` cho toàn bộ **32 merchant** (30 merchant production + **2 merchant test** `merchant_test_000001`, `merchant_test_000002` với `is_test = true`).
- **Thống nhất mốc thời gian với OLTP:**
  - Trong OLTP (`init_events.py`), `merchant_account.created_at = window_start - 1s` (`2025-09-30 23:59:59+07:00`).
  - `onboarded_on`: lấy từ `MerchantCfg.onboarded_on` trong `default.yaml` nếu có (`2025-12-01`, `2026-02-01`, `2026-04-01`, `2026-06-01`); nếu không đặt thì mặc định bằng `window_start` (`2025-10-01`).
  - Dòng SCD2 đầu tiên của mọi merchant đặt **`effective_from = DATE '2025-09-30'`** (phủ từ thời điểm `merchant_account.created_at` qua toàn bộ cửa sổ `[2025-10-01, 2026-10-01)`).
- **Sự kiện `2026-06-01` (`05` §8):**
  - Chỉ định đích danh **`merchant_1720000014`** (`small, rank: 1`, `books`, `onboarded_on = 2025-10-01`) được nâng từ `small` lên `medium` vào ngày `2026-06-01` (`effective_to = 2026-06-01` cho dòng cũ, `effective_from = 2026-06-01` cho dòng mới).
  - *Ảnh hưởng tới pricing và hành vi OLTP (quyết định có chủ đích):* `merchant_pricing` của `merchant_1720000014` cố ý giữ nguyên theo hợp đồng đã ký từ đầu kỳ (nâng hạng `segment` là phân loại CRM/quy mô, không hồi tố đổi hợp đồng giữa kỳ); lưu lượng OLTP của `simulator/` cũng giữ nguyên để bảo toàn bộ đáp án `tohaku-sim check` đã chốt ở S1.
- **Cột CSV & `core.merchant_profile`:** `merchant_id`, `display_name`, `mcc`, `segment`, `onboarded_on`, `is_test`, `effective_from`, `effective_to`, `data_origin` (`"simulated"`).

### 5.4 `merchant_pricing` (SCD2)

- **Nguồn dữ liệu:** Sinh trong `simulator/` cho toàn bộ **32 merchant** (gồm cả 2 merchant test `merchant_test_000001`, `merchant_test_000002`), theo `pricing_model = 'BLENDED'`.
- **Khóa tự nhiên SCD2 & xử lý `NULL`:**
  - Khóa tự nhiên: `(merchant_id, card_scheme, region_type, card_funding, currency)`.
  - **`card_funding = NULL`** mang nghĩa **wildcard ("áp dụng cho mọi loại thẻ")**. Mọi join downstream phải dùng `IS NOT DISTINCT FROM` (hoặc điều kiện wildcard `p.card_funding IS NULL OR p.card_funding = ...`), và các test SCD2 phải nhóm bằng `COALESCE(card_funding, '__ANY__')`.
- **Ma trận khóa hợp lệ & xác định `region_type`:**
  - `Napas`: **chỉ** sinh cho `region_type = 'DOMESTIC'` và `currency = 'VND'` (không sinh `Napas + INTERNATIONAL` hay `Napas + USD`).
  - `Visa`, `Mastercard`, `JCB`: sinh đủ cả `DOMESTIC` và `INTERNATIONAL`, trên cả hai đồng tiền `VND` và `USD` (`DOMESTIC + USD` ứng với trường hợp thẻ phát hành tại Việt Nam thanh toán đơn hàng niêm yết USD).
  - Ánh xạ `payment_attempt.card_network` → `card_scheme`: `NETWORK_LABELS` trong `cards.py` đã xuất trực tiếp Title Case (`Visa`, `Mastercard`, `JCB`, `Napas`), khớp 1:1 với `card_scheme`.
  - Xác định `region_type` của giao dịch:
    - Ở tầng sinh dữ liệu (`simulator/`): dựa trên quốc gia phát hành thẻ (`card.bin.issuer.country` so với `'VN'`). Simulator phải có assertion đảm bảo không bao giờ sinh giao dịch `Napas` với `currency = 'USD'` hoặc `INTERNATIONAL`.
    - **Lưu ý ranh giới CDC ở lake (quyết định giữ nguyên CDC cho S8):** `column-policy.yaml` loại bỏ cột JSONB `payment_method_data` nên `core.stg_payment_attempt` không có quốc gia phát hành thẻ (còn `payment_method_type` `credit`/`debit` đã có sẵn). Ở S8 giữ nguyên CDC (không viết Java SMT); `region_type` cho Kestrel/Ibis sẽ được chốt ở spec Bài toán 3. Vì vậy ở tầng lake, kiểm tra point-in-time trên `core.stg_payment_attempt` chỉ so khớp theo `(merchant_id, card_scheme, currency)` (riêng `Napas` khớp đúng 1 dòng `DOMESTIC`), còn kiểm tra khớp chính xác 1 dòng theo cả `region_type` chạy tại `simulator/`.
    - Trong S8, mọi dòng `merchant_pricing` sinh với `card_funding = NULL` (wildcard).
- **Đơn vị & quy đổi các cột phí:**
  - `blended_pct`, `fx_surcharge_pct`: `decimal(9, 4)` tính theo **điểm phần trăm** (khớp `connector_cost.expected_fee_pct`, ví dụ `2.2000` = `2,2%`, `1.0000` = `1,0%`).
  - `fixed_fee_minor`, `chargeback_fee_minor`: `bigint` tính theo **minor unit ISO 4217** (`VND` exponent 0 = đồng; `USD` exponent 2 = cent).
  - `chargeback_fee_minor` trên dòng `VND` quy đổi từ mức `10–15 USD` theo **tỷ giá hợp đồng cố định `25.000 VND/USD`** (tức `250000`–`375000` đồng; trên dòng `USD` là `1000`–`1500` cent).
- **Các mức phí & sự kiện SCD2 (`05` §8):**
  - Mốc khởi đầu: `effective_from = DATE '2025-09-30'`.
  - Nội địa `2.2%–3.0%`, quốc tế `3.0%–3.5%` (merchant lớn mức thấp, nhỏ mức cao), `refund_mdr_returned = false`.
  - **Sự kiện `2026-01-01` (D5):** `merchant_1720000002` (`large, rank: 2`) được giảm MDR xuống **`2.0000%` nội địa / `2.6000%` quốc tế** (cả hai mức đều thấp hơn cận dưới vùng chuẩn, là ngoại lệ có chủ đích theo `docs/05` §8).
  - **Sự kiện `2026-04-01`:** 3 merchant `medium` đầu tiên (`merchant_1720000004`, `merchant_1720000005`, `merchant_1720000006`) được giảm đồng loạt **`0.15` điểm phần trăm** (`-0.1500`) trên cả `DOMESTIC` và `INTERNATIONAL`. Để sau khi giảm vẫn nằm trong biên chuẩn, quy tắc sinh dữ liệu bắt buộc phí ban đầu của 3 merchant này phải **`>= 2.3500%` (nội địa)** và **`>= 3.1500%` (quốc tế)**.
- **Cột CSV & `core.merchant_pricing`:** `merchant_id`, `card_scheme`, `region_type`, `card_funding`, `pricing_model`, `blended_pct`, `fixed_fee_minor`, `currency`, `fx_surcharge_pct`, `chargeback_fee_minor`, `refund_mdr_returned`, `effective_from`, `effective_to`, `data_origin` (`"reference_pattern"`).

## 6. Chất lượng dữ liệu (DQ), Monitoring và Kiểm thử

### Kiểm tra chất lượng dữ liệu (dbt tests & Dagster asset checks)
- **`core.fx_rate`:**
  - Duy nhất theo `(rate_date, base_currency, quote_currency)`.
  - `rate > 0` và trong khoảng `[15000, 35000]`.
  - Không có ngày bị hổng liên tiếp trong `[min(rate_date), max(rate_date)]`.
- **`core.mcc`:** `mcc` duy nhất, không null, đúng 4 ký tự số (`^[0-9]{4}$`), không rỗng `description` và `mcc_group`.
- **`core.merchant_profile` & `core.merchant_pricing` (SCD2 đầy đủ):**
  - `scd2_no_overlap`: không chồng lấn `[effective_from, effective_to)` theo khóa tự nhiên (dùng `COALESCE(card_funding, '__ANY__')`).
  - `scd2_no_gap`: không có khoảng trống giữa các phiên bản liên tiếp (`next.effective_from = prev.effective_to`).
  - `scd2_single_open_row`: mỗi khóa tự nhiên có đúng 1 dòng mở (`effective_to IS NULL`).
  - Khoảng phí `blended_pct` tách theo `region_type`: `DOMESTIC` trong `[2.2000, 3.0000]`, `INTERNATIONAL` trong `[3.0000, 3.5000]`. Các ngoại lệ có chủ đích không hardcode trong SQL mà quản lý qua dbt seed **`pricing_exceptions.csv`** (`merchant_id, region_type, effective_from, reason`), hiện chứa 2 dòng ngoại lệ của `merchant_1720000002` từ `2026-01-01` (`DOMESTIC` `2.0%` và `INTERNATIONAL` `2.6%`).
- **Toàn vẹn tham chiếu theo thời điểm (point-in-time, đổi `created_at` sang `Asia/Ho_Chi_Minh`):**
  - Mọi `merchant_id` trong `core.stg_merchant_account` (gồm cả `is_test`) có đúng 1 dòng `core.merchant_profile` có hiệu lực tại `CAST(created_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date)`, và mọi `mcc` tồn tại trong `core.mcc`.
  - Ở tầng lake (`core.stg_payment_attempt`): xét các giao dịch `charged` thuộc phương thức thẻ (`card_network IS NOT NULL`) và **không** phải tài khoản sandbox (`merchant_connector_id NOT LIKE 'mca_sandbox_%'`): mọi attempt đều tìm thấy dòng `core.merchant_pricing` có hiệu lực tại ngày Việt Nam của `created_at` theo `(merchant_id, card_scheme, currency)` (riêng `Napas` khớp đúng 1 dòng `DOMESTIC`).
  - Ở `simulator/`: test kiểm tra mọi giao dịch `charged` (gồm cả `is_test` merchant, loại trừ `card_network IS NULL` và sandbox) khớp **đúng 1** dòng `merchant_pricing` theo đầy đủ khóa gồm cả `region_type`.

### Monitoring
- `fx_rate_daily_job` xuất trạng thái và metric ra `tohaku_lake/metrics.py` / Prometheus:
  - Kết quả lần chạy gần nhất (`vcb_transfer` / `open_er_api_fallback` / `carry_forward` / `failed`) và cảnh báo khi VCB trả dữ liệu stale.
  - Alert khi `carry_forward` xảy ra liên tiếp **`>= 2` ngày làm việc**, `open_er_api_fallback` kéo dài liên tiếp **`>= 3` ngày làm việc**, hoặc VCB stale `>= 2` ngày làm việc. Dagster/monitoring **chỉ đọc `core.business_calendar`** (không import `calendar.py` từ `simulator/`; fallback Thứ 2–Thứ 6 nếu vượt `max(date)` của bảng). Ở phía `simulator/`, mở rộng dữ liệu `business_calendar` sang hết `2027-12-31`.

### Kiểm thử tự động
- **Unit tests (`simulator/`):** sinh SCD2 không chồng lấn/không hổng, kiểm tra ma trận `Napas` chỉ `DOMESTIC + VND` và assertion không sinh `Napas` với `USD`/`INTERNATIONAL`, kiểm tra `effective_from = 2025-09-30 <= CAST(window_start AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date)` và `merchant_account.created_at` (`window_start - 1s`) rơi vào dòng đầu tiên, kiểm tra ràng buộc ban đầu `>= 2.35% / 3.15%` cho sự kiện `2026-04-01` và sự kiện `2026-01-01` / `2026-06-01`, test mã MCC `"0742"` giữ số 0 đầu và fallback `"other"`, backfill lịch sử VCB + `carry_forward` bằng mock HTTP.
- **Unit tests (`dagster/`):** `parse_reference` cho 4 loại mới, truncation guard từ chối file dưới ngưỡng dòng, `fx_rate_daily_job` với chuỗi fallback VCB → `open.er-api.com` (test từ chối khi `time_last_update` lệch ngày) → `carry_forward` → fail cold-start bằng mock HTTP.
- **Integration test (stack `lake`):** nạp cả 4 loại file qua `landing_ingest` → chạy `lake_dbt` dựng `core.fx_rate`, `core.mcc`, `core.merchant_profile`, `core.merchant_pricing` → kiểm tra idempotency, ghi đè `carry_forward` bằng tỷ giá thật cùng ngày, và toàn bộ DQ checks (kể cả point-in-time join đổi múi giờ `Asia/Ho_Chi_Minh`) đều xanh.

## 7. Phần để lại cho người lập kế hoạch / triển khai

- Phân rã chi tiết module con trong `simulator/src/tohaku_sim/` và `pipelines/orchestration/dagster/src/tohaku_lake/`.
- Các điểm chạm đồng bộ trong `tohaku_lake` và `dbt` khi thêm 4 loại reference mới: `reference.py` (`ReferenceKind`, `EXPECTED_HEADERS`), `store.py` (`RAW_TABLES`, `RAW_SCHEMAS`), `ingest.py` (`_classify_path`, `_parse_payload`), `landing_sources.yml`, `dbt_project.yml`, `metrics.py` (`JOBS`, `LANDING_CHECK_SPECS`), `maintenance.py`.
- Chi tiết lệnh CLI `tohaku-sim reference` và cấu hình timeout/retry HTTP client, metric/alert trong `infra/monitoring/prometheus/alerts.yml`.
