# 03 — Nguồn dữ liệu

> **Mục đích:** mô tả **dữ liệu lấy từ đâu**: ba nguồn, mỗi nguồn trả lời câu hỏi gì, có hình dạng ra sao, và nguồn gốc là *thật*, *theo mẫu tham khảo* hay *giả lập*.
> **Trạng thái:** **đã duyệt** (2026-10-09).
> **Đọc trước:** [02-business-problems.md](02-business-problems.md) (KPI), [04-oltp-schema-reference.md](04-oltp-schema-reference.md) (bảng OLTP).
> **Phạm vi:** PSP nhiều acquirer, chỉ thanh toán thẻ online ([decisions/005](decisions/005-scope-multi-acquirer-card-online.md)).
> **Bằng chứng nghiên cứu:** ghi chú thô (tiếng Anh) trong [research/](research/). Mọi con số và cột trong tài liệu này đều trỏ về các ghi chú đó.

---

## 1. Ba nguồn và vì sao cần đủ ba

OLTP (Hyperswitch) chỉ ghi lại **phần vài giây**: giao dịch thành công hay thất bại, thử mấy lần, qua connector nào. Nó **không biết** tiền có thật sự về không, acquirer trừ bao nhiêu phí, PSP thu của merchant bao nhiêu, hay tỷ giá ngày đó là bao nhiêu. Hai nguồn còn lại bù vào phần đó.

```
Nguồn 1 – OLTP Hyperswitch   → chuyện gì xảy ra với giao dịch          → bài toán 1, 4
Nguồn 2 – File settlement    → acquirer đã chuyển tiền gì, trừ phí gì  → bài toán 2, 3
Nguồn 3 – Bảng tham chiếu    → hợp đồng thu phí bao nhiêu, tỷ giá,     → bài toán 3; quy đổi tiền
                               danh mục merchant, MCC                     và chiều phân tích cho mọi bài
```

**Ví dụ một giao dịch** (số liệu minh họa): khách trả 1.000.000đ bằng thẻ Visa qua connector A.

| Thông tin | Nguồn | Giá trị |
|---|---|---|
| Capture thành công ngày 10/10 | 1 – OLTP | 1.000.000đ |
| Acquirer quyết toán ngày 12/10, trừ phí, chuyển về 984.000đ | 2 – file settlement | phí thực trả 16.000đ |
| Hợp đồng merchant: 2% | 3 – `merchant_pricing` | PSP thu 20.000đ |
| Hợp đồng acquirer: 1,5% | 3 – `connector_cost` | phí đúng ra là 15.000đ |

Từ đó tính được: khớp đối soát và T+2 (KPI-RECON-01, RECON-05), PSP lãi 4.000đ (KPI-FEE-03), acquirer thu thừa 1.000đ (KPI-FEE-04).

### 1.1 Nhãn nguồn gốc

Theo quy ước trong `CLAUDE.md`, mỗi bộ dữ liệu mang một nhãn:

| Nhãn | Nghĩa |
|---|---|
| **thật** | Dữ liệu lấy từ nguồn công khai, không chỉnh sửa |
| **theo mẫu tham khảo** | Do ta sinh ra, nhưng **hình dạng và độ lớn** bám theo tài liệu công khai đã kiểm chứng |
| **giả lập** | Do ta sinh ra, không có tài liệu công khai để bám; giá trị là giả định |

## 2. Nguồn 1 — OLTP Hyperswitch

Chi tiết bảng và cột ở [04](04-oltp-schema-reference.md). Ở đây chỉ ghi những điểm liên quan tới việc **lấy dữ liệu ra**.

| Mục | Quyết định |
|---|---|
| Nguồn gốc | Schema **thật** (Hyperswitch v1, commit `1592793`); dữ liệu **giả lập** (luật ở `05`) |
| Bảng lấy | 13 bảng trong `04` §2.1 |
| Bản ghi | **Lấy mọi bản ghi và mọi lần thay đổi** (insert, update, delete). Không lọc dòng ở bước ingest; lọc theo luật nghiệp vụ (giao dịch test…) ở tầng staging |
| Cột | Lấy toàn bộ cột, **trừ** cột bí mật và dữ liệu cá nhân (loại ngay ở cấu hình CDC): `merchant_connector_account.connector_account_details`, các cột BYTEA mã hóa của `customers` và `address`, các khóa/secret trong `merchant_account` và `business_profile` |
| Cách lấy | CDC từ Postgres. Muốn thấy giá trị **trước** khi update thì các bảng cần `REPLICA IDENTITY FULL`; đây là thiết lập DB, không đổi schema nên không trái `decisions/001` |
| Lưu ý | Không có khóa ngoại; dòng con có thể tới trước dòng cha. Join vào `payment_intent`/`payment_attempt` luôn kèm `merchant_id` (`04` §1.1) |

**`merchant_account.merchant_name` bị mã hóa (BYTEA)**, nên tên merchant để hiển thị phải lấy từ danh mục merchant ở nguồn 3 (§4.4).

## 3. Nguồn 2 — File settlement của acquirer

### 3.1 Ba connector giả lập

Mỗi connector có **tên hư cấu** và gửi file theo phong cách của một format thật đã kiểm chứng. Ba format khác nhau thật sự về cách ghi dấu, đơn vị tiền, cấu trúc file và độ chi tiết của phí. Pipeline phải chuẩn hóa được cả ba, đúng như nỗi đau ngoài đời.

| Connector (hư cấu) | Mô phỏng theo | Đặc trưng chính |
|---|---|---|
| **Kestrel Acquiring** | Adyen – Settlement Details Report | Mỗi dòng là một sự kiện; **tách phí** Interchange / Scheme Fees / Markup; ghi nợ và ghi có ở hai cột riêng; có tỷ giá và số batch |
| **Heron Payments** | Stripe – Payout reconciliation report (itemized) | Kiểu sổ cái: `gross` / `fee` / `net`; phân loại bằng `reporting_category`; **số tiền tính bằng đơn vị lớn**; gom theo lần payout |
| **Ibis Card Services** | PayPal – Settlement Report (STL) | **File nhiều loại dòng** (header, body, footer); số tiền minor unit **không dấu**, chiều tiền ở cột `CR`/`DR`; footer có số đếm và tổng để kiểm tra |

Nhãn: **theo mẫu tham khảo** (hình dạng file); giá trị trong file **giả lập**, sinh từ dữ liệu nguồn 1 theo luật ở `05`.

**Vì sao đặt tên riêng:** quy ước dự án cấm dùng tên thương hiệu thật cho dữ liệu giả lập; cột `merchant_connector_account.connector_name` và `payment_attempt.connector` của OLTP cần một giá trị và đó là chiều "connector" trên mọi dashboard; tên riêng cũng nói rõ Kestrel *có file giống* Adyen chứ **không phải** Adyen. Tên ba loài chim được chọn cho dễ nhớ.

### 3.2 Chi tiết từng format

#### Kestrel Acquiring (kiểu Adyen)

| Mục | Nội dung |
|---|---|
| File | CSV, dấu phẩy, ngày dạng `YYYY-MM-DD`. Một file mỗi ngày: `settlement_detail_report_<YYYY-MM-DD>.csv` |
| Mỗi dòng là | Một sự kiện sổ cái: giao dịch quyết toán, hoàn tiền, chargeback, phí, hoặc dòng payout cuối batch |
| Cột dùng | Bộ cột mặc định của Adyen (thứ tự theo ghi chú nghiên cứu; ghi chú có chỗ không nhất quán về tổng số cột, nên ta cố định đúng danh sách dưới đây): `Company Account`, `Merchant Account`, **`Psp Reference`**, `Merchant Reference`, `Payment Method`, `Creation Date`, **`Type`**, `Modification Reference`, `Gross Currency`, `Gross Debit (GC)`, `Gross Credit (GC)`, `Exchange Rate`, `Net Currency`, `Net Debit (NC)`, `Net Credit (NC)`, `Commission (NC)`, `Markup (NC)`, `Scheme Fees (NC)`, `Interchange (NC)`, `Payment Method Variant`, `Modification Merchant Reference`, **`Batch Number`**, `Reserved4`…`Reserved10` |
| `Type` sinh ra | `Settled`, `Refunded`, `Chargeback`, `ChargebackReversed`, `Fee`, `MerchantPayout` (tập con của danh sách Adyen) |
| Phí | Hoặc `Commission` có giá trị, hoặc để trống và tách thành `Markup` + `Scheme Fees` + `Interchange` (loại trừ nhau trên một dòng). Kestrel luôn tách |
| Khóa ghép với OLTP | `Psp Reference` ↔ `payment_attempt.connector_transaction_id`; refund dùng `Modification Reference` ↔ `refund.connector_refund_id` |
| Không có | Dòng tổng cuối file |

#### Heron Payments (kiểu Stripe)

| Mục | Nội dung |
|---|---|
| File | CSV. Stripe không công bố tên file, nên ta tự đặt: `payout_reconciliation_itemized_<YYYY-MM-DD>.csv` |
| Mỗi dòng là | Một giao dịch số dư (charge, refund, dispute, fee…) thuộc một lần payout |
| Cột dùng | Tập con các cột mặc định và cột nối: `automatic_payout_id`, `automatic_payout_effective_at`, `balance_transaction_id`, **`charge_id`**, `payment_intent_id`, **`reporting_category`**, `description`, `gross`, `fee`, `net`, `currency`, `created`, `available_on`, `card_brand`, `card_country`, `card_funding` |
| `reporting_category` sinh ra | `charge`, `refund`, `dispute`, `dispute_reversal`, `fee` |
| Phí | **Một cột `fee` duy nhất**, không tách thành phần |
| Số tiền | **Đơn vị lớn** (ví dụ `12.50` USD). Với VND (0 chữ số lẻ) giá trị giống minor unit. Quy ước dấu: Stripe không ghi rõ trên trang đã đọc; ta **tự định nghĩa** refund/dispute có `gross` âm (§7, OQ-03-03) |
| Khóa ghép với OLTP | `charge_id` ↔ `payment_attempt.connector_transaction_id` |

#### Ibis Card Services (kiểu PayPal STL)

| Mục | Nội dung |
|---|---|
| File | CSV, UTF-8, trường văn bản trong dấu nháy kép. Tên: `STL-<yyyymmdd>.01.002.CSV` |
| Thứ tự dòng | `RH` (đầu báo cáo) → `FH` (đầu file) → `SH` (đầu mục) → `CH` (tên cột) → `SB` (thân, lặp lại) → `SF` (chân mục) → `SC` (số dòng mục) → `RF` (chân báo cáo) → `RC` (số dòng báo cáo) → `FF` (chân file) |
| Dòng `SB` (21 trường) | `transaction_id`, `invoice_id`, `paypal_reference_id`, `paypal_reference_id_type`, `transaction_event_code`, `transaction_initiation_date`, `transaction_completion_date`, `transaction_debit_or_credit`, `gross_transaction_amount`, `gross_transaction_currency`, `fee_debit_or_credit`, `fee_amount`, `fee_currency`, `custom_field`, `consumer_id`, `payment_tracking_id`, `store_id`, `bank_reference_id`, `credit_transactional_fee`, `credit_promotional_fee`, `credit_term` |
| Mã sự kiện (`transaction_event_code`) | Danh sách T-code thật của PayPal **chưa kiểm chứng**, nên Ibis dùng **bộ mã tự đặt** cho: thanh toán, hoàn tiền, chargeback, phí, rút tiền. Ghi nhãn **giả lập** (OQ-03-04) |
| Số tiền | Minor unit, **không dấu**; chiều tiền ở `CR`/`DR` |
| Kiểm tra toàn vẹn | `SF`/`RF` có tổng ghi có, tổng ghi nợ, tổng phí; `SC`/`RC`/`FF` có số dòng. Không có mã hash |
| Không có | Mã batch hay payout; mỗi file (mỗi ngày) chính là một batch |
| Khóa ghép với OLTP | `transaction_id` ↔ `payment_attempt.connector_transaction_id`; refund/chargeback trỏ về giao dịch gốc qua `paypal_reference_id` |

### 3.3 Mô hình chung sau chuẩn hóa

Ở tầng staging, cả ba format được đưa về **một dạng dòng settlement chung** để đối soát và tính phí. Đây là hợp đồng giữa phần đọc file và phần đối soát:

| Trường | Ý nghĩa | Kestrel | Heron | Ibis |
|---|---|---|---|---|
| `connector` | Connector gửi file | hằng số | hằng số | hằng số |
| `settlement_date` | Ngày quyết toán | `Creation Date` | `automatic_payout_effective_at` | ngày trong tên file |
| `batch_id` | Đợt chuyển tiền | `Batch Number` | `automatic_payout_id` | tên file |
| `event_type` | settled / refund / chargeback / chargeback_reversal / fee / payout | `Type` | `reporting_category` | mã sự kiện |
| `external_ref` | Khóa ghép với OLTP | `Psp Reference` | `charge_id` | `transaction_id` |
| `gross_minor`, `currency` | Số tiền gộp (có dấu), minor unit | Debit/Credit (GC) | `gross` × 10^số lẻ | `CR`/`DR` + amount |
| `fee_total_minor` | Tổng phí | tổng 3 cột phí | `fee` | `fee_amount` |
| `fee_interchange_minor`, `fee_scheme_minor`, `fee_markup_minor` | Thành phần phí | ✅ | ❌ (null) | ❌ (null) |
| `net_minor`, `net_currency` | Số tiền thực nhận | Net Debit/Credit | `net` | gross − fee |
| `fx_rate` | Tỷ giá acquirer áp dụng | `Exchange Rate` | — (null) | — (null) |

**Hệ quả cho KPI:** chỉ dòng của Kestrel có thành phần phí, nên KPI-FEE-04 so được **từng thành phần** với Kestrel và **tổng phí** với Heron, Ibis. Lệch tỷ giá (RECON-04) chỉ phát hiện được trên file có `fx_rate`.

### 3.4 Cách giao file

| Mục | Quyết định |
|---|---|
| Nơi nhận | Một thư mục "landing" (giả lập SFTP / object storage), mỗi connector một thư mục con |
| Tần suất | Mỗi connector **một file mỗi ngày** |
| Tình huống thật được giữ lại | File gửi lại (bản mới thay bản cũ); dòng đến muộn (quyết toán sau ngày dự kiến, như PayPal mô tả); file tách thành nhiều phần. Tỷ lệ và cách cài ở `05` |
| Thời gian quyết toán | T+1 đến T+3 ngày làm việc tùy connector, merchant mới có thể T+7 (theo lịch payout công khai của Stripe/Adyen). Giá trị cụ thể ở `connector_cost` |

## 4. Nguồn 3 — Bảng tham chiếu

Bốn bảng nhỏ. Hai bảng biểu phí và danh mục merchant thay đổi theo thời gian nên lưu kiểu **SCD2**: mỗi dòng có `effective_from` (gồm ngày đó), `effective_to` (không gồm; NULL là đang hiệu lực), không chồng lấn theo khóa tự nhiên. Mọi bảng có cột **`data_origin`** ghi nhãn nguồn gốc (§1.1).

### 4.1 Tỷ giá — `fx_rate`

**Vì sao cần:** giả định A1 của `02` có giao dịch USD. Muốn cộng doanh thu, GMV thì phải quy về VND theo tỷ giá **của ngày giao dịch** (`02` §4.2). Chênh lệch giữa tỷ giá acquirer dùng và tỷ giá tham chiếu là một loại lệch đối soát (RECON-04).

| Cột | Ý nghĩa |
|---|---|
| `rate_date` | Ngày (theo giờ Việt Nam) |
| `base_currency`, `quote_currency` | `USD`, `VND` |
| `rate` | Số VND cho 1 USD |
| `source` | ví dụ `vcb_transfer` |
| `data_origin` | `thật` |

| Mục | Quyết định |
|---|---|
| Nguồn chính | **Vietcombank**, endpoint `https://www.vietcombank.com.vn/api/exchangerates?date=YYYY-MM-DD` (đã gọi thử, trả về giá khác nhau theo ngày). Lấy giá **chuyển khoản (`transfer`)**. 12 tháng, khoảng 365 lần gọi, giãn cách lịch sự, lưu cục bộ, ghi nguồn "Vietcombank" |
| Rủi ro | Endpoint **không có tài liệu chính thức**; điều khoản sử dụng, cách xử lý ngày nghỉ và giờ chốt giá **chưa kiểm chứng** (OQ-03-01, 02). Ngày không có giá thì dùng giá của ngày làm việc gần nhất trước đó |
| Dự phòng | Frankfurter v2 (miễn phí, có VND), nhưng độ sâu 12 tháng chưa chắc và không phải tỷ giá chính thức của Việt Nam |
| Tỷ giá trung tâm NHNN | Là chuẩn chính thức nhưng chưa tìm được cách tải hàng loạt; không dùng trong POC |
| Tỷ giá acquirer | **Giả lập** = tỷ giá Vietcombank ± một biên nhỏ tính bằng bps, ghi trong file settlement (cột `Exchange Rate` của Kestrel). Tỷ giá thật của Visa/Mastercard chỉ có qua sản phẩm trả phí |
| Mã tiền tệ | Chuẩn **ISO 4217** (đã kiểm chứng): VND mã 704, 0 chữ số lẻ; USD mã 840, 2 chữ số lẻ |

### 4.2 Biểu phí merchant — `merchant_pricing`

**Vì sao cần:** phí PSP thu của merchant (MDR, KPI-FEE-01) chỉ có trong hợp đồng; OLTP và file settlement đều không có.

| Cột | Ý nghĩa |
|---|---|
| `merchant_id` | Merchant |
| `card_scheme` | `VISA`, `MASTERCARD`, `JCB`, `NAPAS`; NULL là áp dụng cho mọi scheme |
| `region_type` | `DOMESTIC` (thẻ phát hành trong nước) / `INTERNATIONAL` |
| `card_funding` | `DEBIT` / `CREDIT` / `PREPAID`; NULL là mọi loại |
| `pricing_model` | POC chỉ dùng **`BLENDED`** (một tỷ lệ gộp) |
| `blended_pct`, `fixed_fee_minor`, `currency` | Mức phí: % + phí cố định mỗi giao dịch |
| `fx_surcharge_pct` | Phụ phí khi đổi ngoại tệ |
| `chargeback_fee_minor` | Phí thu merchant mỗi vụ chargeback |
| `refund_mdr_returned` | Có hoàn MDR khi refund không; mặc định `false` (giả định A6) |
| `effective_from`, `effective_to`, `data_origin` | SCD2 và nhãn |

| Khoảng giá trị | Nguồn | Nhãn |
|---|---|---|
| Blended **2,2–3,0%** thẻ trong nước, **3,0–3,5%** thẻ quốc tế, cộng phí cố định nhỏ | Khung theo Stripe công khai (2,9% + 30 cent, +1,5% thẻ quốc tế, +1% đổi ngoại tệ). Mức cho thị trường Việt Nam **không có nguồn công khai** | Khung **theo mẫu tham khảo**; mức VN **giả lập** |
| Phí chargeback tương đương **10–15 USD** | Stripe 15 USD, Adyen 10 USD | theo mẫu tham khảo |

**Vì sao chỉ dùng `BLENDED`:** mô hình IC++ (merchant trả đúng interchange + scheme fee + một khoản markup) cần bảng interchange chi tiết, mà hướng đã chọn không làm bảng này. IC++ để giai đoạn sau, cùng với bảng `interchange_rate` (cấu trúc đã đề xuất sẵn trong ghi chú nghiên cứu).

### 4.3 Biểu phí connector — `connector_cost`

**Vì sao cần:** cho biết acquirer **đáng lẽ** được thu bao nhiêu theo hợp đồng, để so với phí **thực** trong file settlement (KPI-FEE-04), và để ước tính chi phí khi file chưa về (KPI-FEE-02). Bảng này cũng giữ cam kết thời gian quyết toán (KPI-RECON-05) và phí chargeback.

| Cột | Ý nghĩa |
|---|---|
| `connector` | Kestrel / Heron / Ibis |
| `card_scheme`, `region_type`, `card_funding` | Như §4.2 |
| `expected_fee_pct`, `expected_fixed_fee_minor`, `currency` | **Tổng chi phí kỳ vọng** mỗi giao dịch (gộp interchange + scheme fee + markup) |
| `fx_fee_pct` | Phí đổi ngoại tệ của acquirer |
| `chargeback_fee_minor` | Phí acquirer thu mỗi vụ chargeback |
| `settlement_delay_days` | Cam kết T+n (ngày làm việc) |
| `effective_from`, `effective_to`, `data_origin` | SCD2 và nhãn |

| Khoảng giá trị | Nguồn | Nhãn |
|---|---|---|
| Interchange Visa CNP khu vực châu Á – Thái Bình Dương: Classic **1,35%**, Gold 1,55%, Premium 1,88%, thẻ doanh nghiệp 2,00% | Trang interchange nội vùng APAC của Visa (Việt Nam nằm trong danh sách) | theo mẫu tham khảo |
| Markup acquirer **0,10–0,60%** | Adyen công khai 0,60% | theo mẫu tham khảo |
| Scheme fee khoảng **0,08–0,15%**, cộng phí xuyên biên giới **0,6–1,15%** với thẻ quốc tế | Nguồn thứ cấp (Mastercard Canada, CMSPI); không có bảng công khai | giả lập |
| Thẻ nội địa NAPAS, JCB | Không có nguồn công khai | giả lập |
| T+1 đến T+3, merchant mới T+7 | Lịch payout của Stripe (đã kiểm chứng), Adyen | theo mẫu tham khảo |

`expected_fee_pct` = interchange + scheme fee + markup, lấy theo các khoảng trên. Riêng Kestrel (file có tách phí), script sinh dữ liệu chia tổng phí thành 3 thành phần theo cùng các khoảng đó, nên tổng ba cột khớp với tổng phí.

### 4.4 Danh mục merchant — `merchant_profile`

**Vì sao cần:** tên merchant trong OLTP bị mã hóa, và OLTP không có ngành hàng hay cờ merchant test (`04` §6.7) để dùng làm chiều phân tích.

| Cột | Ý nghĩa |
|---|---|
| `merchant_id` | Khớp `merchant_account.merchant_id` |
| `display_name` | Tên **hư cấu** để hiển thị |
| `mcc` | Mã ngành theo §4.5 |
| `segment` | Nhóm quy mô: lớn / vừa / nhỏ |
| `onboarded_on` | Ngày bắt đầu hợp tác; dùng cho luật T+7 với merchant mới |
| `is_test` | Merchant test; dùng cho luật loại trừ ở `02` §4.3. **Đề xuất** trả lời câu hỏi "cờ merchant test" của `04` §6.7, chờ chốt ở `05` |
| `effective_from`, `effective_to`, `data_origin` | SCD2 (`giả lập`) |

### 4.5 Mã ngành — `mcc`

| Mục | Quyết định |
|---|---|
| Chuẩn | ISO 18245 (bản 2023) |
| Dữ liệu | Bộ dữ liệu mở `greggles/mcc-codes` trên GitHub (giấy phép Unlicense; mô tả lấy từ USDA và IRS). Ghi nguồn khi dùng |
| Danh sách chính thức của Visa | Có, nhưng không có giấy phép mở; không phân phối lại |
| Cột | `mcc`, `description`, `mcc_group` (nhóm do ta tự gán: bán lẻ, du lịch, giáo dục, dịch vụ số…) |
| Nhãn | `mcc`, `description`: **thật**. `mcc_group`: **giả lập** |

### 4.6 Cách tạo các bảng tham chiếu

Trong dự án, mọi bảng tham chiếu do **script của sub-project "Nguồn dữ liệu"** tạo ra và đặt vào thư mục landing dưới dạng **file CSV**; pipeline OLAP đọc chúng như đọc file settlement. Ngoài đời, biểu phí thường nằm trong DB của hệ thống billing; nếu cần sát hơn có thể chuyển sang một DB riêng mà không đổi thiết kế OLAP.

| Bảng | Ngoài đời lấy từ | Trong dự án |
|---|---|---|
| `fx_rate` | Ngân hàng đối tác / NHNN, mỗi ngày | Tải **một lần** 12 tháng từ Vietcombank, lưu CSV; chạy lại được để lấy thêm ngày |
| `mcc` | Danh sách của card scheme | Tải **một lần** CSV từ `greggles/mcc-codes`, ghi nguồn; tự gán `mcc_group` |
| `merchant_profile` | Hệ thống quản lý merchant / CRM | **Sinh cùng lúc** với merchant trong OLTP |
| `merchant_pricing` | Hệ thống hợp đồng / billing | **File cấu hình** do ta viết, trong khoảng ở §4.2; có vài lần đổi giá giữa năm để có lịch sử SCD2 |
| `connector_cost` | Hợp đồng PSP – acquirer | **File cấu hình** do ta viết, trong khoảng ở §4.3; có một lần đổi phí để demo |

**Thứ tự sinh:** biểu phí phải có **trước** file settlement, vì script sinh file đọc `connector_cost` để biết phí "đúng ra", rồi cố ý tính sai ở một số giao dịch (nguồn của KPI-FEE-04). Số lượng, phân phối, các lần đổi giá và lỗi cài vào: xem `05`.

## 5. Tổng hợp nguồn gốc

| Bộ dữ liệu | Hình dạng | Giá trị |
|---|---|---|
| Bảng OLTP (13 bảng) | thật (Hyperswitch v1) | giả lập |
| File Kestrel / Heron / Ibis | theo mẫu tham khảo (Adyen / Stripe / PayPal) | giả lập |
| Mã sự kiện của Ibis | giả lập | giả lập |
| `fx_rate` | tự đặt | **thật** (Vietcombank) |
| Tỷ giá acquirer trong file | — | giả lập (Vietcombank ± biên) |
| `merchant_pricing` | tự đặt | khung theo mẫu tham khảo, mức VN giả lập |
| `connector_cost` | tự đặt | theo mẫu tham khảo (Visa APAC, Adyen, Stripe) và giả lập (scheme fee, NAPAS, JCB) |
| `merchant_profile` | tự đặt | giả lập |
| `mcc` | thật | **thật**, trừ `mcc_group` |

## 6. Ngoài phạm vi

- Đối soát ba bên với sao kê ngân hàng. Dữ liệu sao kê và fraud report (kiểu TC40) đã được **sinh** từ 2026-10-12 (`05` §7.4) để sẵn cho giai đoạn sau, nhưng chưa có KPI và chưa nằm trong luồng POC.
- Thanh toán tại quầy (POS), QR / chuyển khoản, hóa đơn VAT ([decisions/005](decisions/005-scope-multi-acquirer-card-online.md)).
- Bảng `interchange_rate` và mô hình giá IC++ (để giai đoạn sau; cấu trúc đã có trong ghi chú nghiên cứu).
- Dữ liệu PaySim ([decisions/004](decisions/004-paysim-kept-separate.md)).

## 7. Câu hỏi còn mở

| ID | Câu hỏi | Đề xuất tạm |
|---|---|---|
| OQ-03-01 | Điều khoản sử dụng của endpoint tỷ giá Vietcombank | Cần người đọc điều khoản trên website trước khi dùng; dùng phi thương mại, ghi nguồn. Nếu không được phép thì chuyển sang Frankfurter |
| OQ-03-02 | Vietcombank trả gì vào ngày nghỉ, chốt giá lúc mấy giờ | Kiểm tra khi tải; ngày không có giá dùng giá ngày làm việc gần nhất trước đó |
| OQ-03-03 | Quy ước dấu của file kiểu Stripe | Tài liệu đã đọc không ghi; ta tự định nghĩa refund/dispute có `gross` âm |
| OQ-03-04 | Danh sách T-code thật của PayPal | Chưa đọc trang T-code; Ibis dùng bộ mã tự đặt, ghi nhãn giả lập |
| OQ-03-05 | Mức MDR và chi phí thực tế ở thị trường Việt Nam | Không có nguồn công khai; dùng khoảng ở §4.2–4.3, ghi nhãn giả lập |

## 8. Tham khảo

Ghi chú nghiên cứu ngày 2026-10-09 (tiếng Anh, có link nguồn và nhãn đã kiểm chứng / chưa kiểm chứng cho từng mục):

- [research/2026-10-09-settlement-formats.md](research/2026-10-09-settlement-formats.md) — Adyen SDR, Stripe payout reconciliation, PayPal STL
- [research/2026-10-09-fx-sources.md](research/2026-10-09-fx-sources.md) — Vietcombank, NHNN, Frankfurter, tỷ giá card scheme, ISO 4217
- [research/2026-10-09-fee-structure.md](research/2026-10-09-fee-structure.md) — interchange Visa/Mastercard, EU IFR, scheme fee, giá Stripe/Adyen, MCC, quy định Việt Nam, thời gian quyết toán

Tài liệu chính thức chính:
- Adyen Settlement details report: https://docs.adyen.com/reporting/settlement-reconciliation/transaction-level/settlement-details-report
- Stripe Payout reconciliation report: https://docs.stripe.com/reports/payout-reconciliation
- PayPal Settlement Report: https://developer.paypal.com/docs/reports/sftp-reports/settlement-report/
- Visa APAC intra-regional interchange: https://www.visa.com.au/about-visa/ap-intra-regional-interchange.html
- Giá Stripe: https://stripe.com/pricing · Giá Adyen: https://www.adyen.com/pricing
- ISO 4217 (SIX, List One): https://www.six-group.com/dam/download/financial-information/data-center/iso-currrency/lists/list-one.xml
- MCC mở: https://github.com/greggles/mcc-codes
