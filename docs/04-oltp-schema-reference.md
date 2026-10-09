# 04 — Tham chiếu schema OLTP (Hyperswitch v1)

> **Mục đích:** trả lời câu hỏi *"dữ liệu giao dịch nằm ở bảng nào, các bảng liên hệ với nhau ra sao?"*
> **Trạng thái:** bản nháp, chờ duyệt. Gồm danh mục bảng, sơ đồ quan hệ, luồng giao dịch, từ điển từng cột (mục 5), ánh xạ KPI sang nguồn dữ liệu (mục 6) và nguồn tham khảo (mục 7).
> **Đọc trước:** [01-payment-basics.md](01-payment-basics.md) (thuật ngữ), [02-business-problems.md](02-business-problems.md) (KPI), [decisions/001-use-hyperswitch-schema.md](decisions/001-use-hyperswitch-schema.md).
> **Đặc tả:** [superpowers/specs/2026-10-09-oltp-schema-reference-design.md](superpowers/specs/2026-10-09-oltp-schema-reference-design.md).

**Mục lục**

- [1. Mục đích và phiên bản nguồn](#1-mục-đích-và-phiên-bản-nguồn)
  - [1.1 Điều cần biết trước: schema không có khóa ngoại](#11-điều-cần-biết-trước-schema-không-có-khóa-ngoại)
- [2. Danh mục bảng](#2-danh-mục-bảng)
  - [2.1 Bảng trong phạm vi](#21-bảng-trong-phạm-vi)
  - [2.2 Bảng đã cân nhắc nhưng không đưa vào](#22-bảng-đã-cân-nhắc-nhưng-không-đưa-vào)
- [3. Sơ đồ quan hệ logic](#3-sơ-đồ-quan-hệ-logic)
  - [3.1 Bảng liên kết chi tiết](#31-bảng-liên-kết-chi-tiết)
- [4. Đi theo một giao dịch qua các bảng](#4-đi-theo-một-giao-dịch-qua-các-bảng)
  - [4.1 Căn cứ từng bước](#41-căn-cứ-từng-bước)
  - [4.2 Điều giao dịch ví dụ cho thấy về KPI](#42-điều-giao-dịch-ví-dụ-cho-thấy-về-kpi)
- [5. Từ điển dữ liệu từng bảng](#5-từ-điển-dữ-liệu-từng-bảng)
  - [5.0 Cách đọc từ điển](#50-cách-đọc-từ-điển)
  - [5.1 `payment_intent`](#51-payment_intent)
  - [5.2 `payment_attempt`](#52-payment_attempt)
  - [5.3 `captures`](#53-captures)
  - [5.4 `refund`](#54-refund)
  - [5.5 `dispute`](#55-dispute)
  - [5.6 `gateway_status_map`](#56-gateway_status_map)
  - [5.7 `merchant_connector_account`](#57-merchant_connector_account)
  - [5.8 `merchant_account`](#58-merchant_account)
  - [5.9 `business_profile`](#59-business_profile)
  - [5.10 `customers`](#510-customers)
  - [5.11 `fraud_check`](#511-fraud_check)
  - [5.12 `blocklist`](#512-blocklist)
  - [5.13 `address`](#513-address)
- [6. Ánh xạ KPI và luồng sang nguồn dữ liệu](#6-ánh-xạ-kpi-và-luồng-sang-nguồn-dữ-liệu)
  - [6.1 Các thao tác dùng chung cho mọi KPI](#61-các-thao-tác-dùng-chung-cho-mọi-kpi)
  - [6.2 Bài toán 1: Hiệu suất thanh toán](#62-bài-toán-1-hiệu-suất-thanh-toán)
  - [6.3 Bài toán 2: Đối soát](#63-bài-toán-2-đối-soát)
  - [6.4 Bài toán 3: Phí và lợi nhuận](#64-bài-toán-3-phí-và-lợi-nhuận)
  - [6.5 Bài toán 4: Refund và khiếu nại](#65-bài-toán-4-refund-và-khiếu-nại)
  - [6.6 Bài toán DS (giai đoạn sau)](#66-bài-toán-ds-giai-đoạn-sau)
  - [6.7 Tổng hợp: điều OLTP không có](#67-tổng-hợp-điều-oltp-không-có)
- [7. Nguồn tham khảo](#7-nguồn-tham-khảo)

---

## 1. Mục đích và phiên bản nguồn

Tài liệu này mô tả phần **OLTP** (DB giao dịch) của dự án. OLTP **không phải** do dự án tự thiết kế: đó là schema **Hyperswitch v1** trên PostgreSQL, dùng nguyên trạng (quyết định 001). Dự án chỉ chọn ra một nhóm bảng lõi, dựng schema từ migrations rồi sinh dữ liệu giả vào đó.

| Mục | Giá trị |
|---|---|
| Repo nguồn | https://github.com/juspay/hyperswitch (Apache 2.0) |
| Commit đã chốt | `1592793` (2026-10-08) |
| Phiên bản schema | **v1** (`migrations/`, `crates/diesel_models/src/schema.rs`). Bỏ qua `v2_migrations/` và `schema_v2.rs` |
| Enum trạng thái | `crates/common_enums/src/enums.rs` |
| Hệ quản trị | PostgreSQL |

Quy ước đọc tài liệu này:

- Tên bảng, tên cột, giá trị enum giữ **nguyên văn** như trong DB (snake_case).
- Mỗi khẳng định gắn một trong hai nhãn khi cần phân biệt:
  - **[nguồn]**: đã đối chiếu trực tiếp với `schema.rs`, migrations, `enums.rs` hoặc code Hyperswitch ở commit trên.
  - **[diễn giải]**: suy ra từ tên cột và cách Hyperswitch dùng, chưa có căn cứ trực tiếp trong schema. Đọc như giả thuyết hợp lý, không phải sự thật đã kiểm.
- Không có dữ liệu thẻ hay dữ liệu cá nhân thật. Mọi dữ liệu đều giả lập.

### 1.1 Điều cần biết trước: schema không có khóa ngoại

**[nguồn]** Không có migration nào ở commit `1592793` chứa `REFERENCES` hay `FOREIGN KEY`. Mọi liên kết giữa các bảng trong tài liệu này là **quan hệ logic**: một cột chứa ID của bảng khác, nhưng PostgreSQL **không** kiểm tra ID đó có tồn tại hay không. Hệ quả (đã ghi ở quyết định 001): script sinh dữ liệu phải tự giữ tính nhất quán, và phía OLAP phải kiểm tra lại (ví dụ attempt mồ côi, `active_attempt_id` trỏ sai).

Khóa chính (primary key) của từng bảng theo `schema.rs` **[nguồn]**:

| Bảng | Khóa chính |
|---|---|
| `merchant_account` | `merchant_id` |
| `business_profile` | `profile_id` |
| `merchant_connector_account` | `merchant_connector_id` |
| `customers` | `(customer_id, merchant_id)` |
| `payment_intent` | `(payment_id, merchant_id)` |
| `payment_attempt` | `(attempt_id, merchant_id)` |
| `captures` | `capture_id` |
| `refund` | `(merchant_id, refund_id)` |
| `dispute` | `dispute_id` |
| `fraud_check` | `frm_id` |
| `blocklist` | `(merchant_id, fingerprint_id)` |
| `gateway_status_map` | `(connector, flow, sub_flow, code, message)` |
| `address` | `address_id` |

Lưu ý: `payment_intent` và `payment_attempt` có khóa **ghép** gồm `merchant_id`, nên **mọi** phép nối vào `payment_intent` hoặc `payment_attempt` phải nối cả `merchant_id`, không chỉ `payment_id` hay `attempt_id`. **[diễn giải]** `attempt_id` có dạng `<payment_id>_<n>` và `payment_id` chỉ duy nhất trong phạm vi một merchant, nên hai merchant có thể có cùng `attempt_id`.

---

## 2. Danh mục bảng

Một bảng được đưa vào phạm vi **chỉ khi** có KPI, luồng hoặc chiều phân tích trong `docs/02` cần đến nó. Có 13 bảng, chia 3 nhóm theo thời điểm cần:

- **Lõi:** cần cho KPI của giai đoạn POC (bài toán 1–4).
- **Chiều/cấu hình:** không sinh KPI trực tiếp nhưng cung cấp chiều phân tích hoặc điều kiện loại trừ.
- **Giai đoạn sau (DS):** cần cho bài toán DS (`docs/02` mục 10), chưa phục vụ KPI nào của POC (các ô ghi PERF-04 bên dưới chỉ là ứng viên, xem OQ-04-14).

### 2.1 Bảng trong phạm vi

| # | Bảng | Nhóm | Lưu gì (ngắn) | Dùng cho |
|---|---|---|---|---|
| 1 | `payment_intent` | Lõi | Một **đơn thanh toán** của khách: số tiền, tiền tệ, merchant, khách, `active_attempt_id`, `attempt_count`, `amount_captured` | KPI-PERF-02, 03, 05; ngày quy về theo đơn (docs/02 §4.5) |
| 2 | `payment_attempt` | Lõi | Một **lần thử** thanh toán của intent: `status`, `connector`, `merchant_connector_id`, phương thức, `card_network`, 3DS, mã lỗi | KPI-PERF-01…06; GMV; chiều connector, network, 3DS, routing |
| 3 | `captures` | Lõi | Từng lần **capture** khi một authorization được capture nhiều lần | Sự kiện tiền "capture" của đối soát (docs/02 §6.1); KPI-RECON-01…05 |
| 4 | `refund` | Lõi | Một lần **hoàn tiền**: số tiền, `refund_status`, mã refund phía connector | KPI-DISP-01; sự kiện tiền "refund" của đối soát |
| 5 | `dispute` | Lõi | Một vụ **khiếu nại / chargeback**: giai đoạn, trạng thái, hạn phản hồi, lý do | KPI-DISP-02…05; sự kiện tiền "chargeback" của đối soát |
| 6 | `gateway_status_map` | Lõi | Bảng ánh xạ mã lỗi của connector sang nhóm lỗi, quyết định retry | KPI-PERF-04 (nhóm lỗi, soft/hard) |
| 7 | `merchant_connector_account` | Chiều/cấu hình | Một **tài khoản connector** của merchant: `connector_name`, `test_mode`, `disabled`, `status` | Chiều Connector; loại trừ test (docs/02 §4.3); KPI-PERF-03 (cặp connector) |
| 8 | `merchant_account` | Chiều/cấu hình | **Merchant** | Chiều Merchant; loại trừ merchant test (docs/02 §4.3) |
| 9 | `business_profile` | Chiều/cấu hình | **Profile** của merchant: cấu hình routing, auto-retry, thông tin ngành | Chiều Profile; cấu hình retry cho KPI-PERF-03; điểm nối `profile_id` |
| 10 | `customers` | Giai đoạn sau (DS) | **Khách** của merchant | DS-2 ("lịch sử của khách"); nhận diện dò thẻ (docs/02 §9) |
| 11 | `fraud_check` | Giai đoạn sau (DS) | Kết quả một lần **kiểm tra gian lận** (FRM): `frm_status`, `frm_score` | DS-2 (ghi điểm vào `fraud_check`); ứng viên cho nhóm lỗi "FRM chặn" của PERF-04 (chưa chốt, OQ-04-14) |
| 12 | `blocklist` | Giai đoạn sau (DS) | Danh sách **chặn** theo fingerprint hoặc BIN | DS-2 (chặn qua `blocklist`); chỉ là ứng viên cho DS; nhóm lỗi "PSP chặn" của PERF-04 lấy từ `payment_attempt.status = router_declined` (§6.2), không từ bảng này |
| 13 | `address` | Giai đoạn sau (DS) | **Địa chỉ** billing/shipping | DS-2 ("quốc gia thẻ so với quốc gia khách") |

Ghi chú về phạm vi:

- Quyết định 001 nói "khoảng 12 bảng lõi". Danh mục này có 13 vì thêm `address` (xem lý do ở dòng 13). Nếu muốn giữ đúng 12, `address` là bảng nên bỏ trước, và chiều "quốc gia khách" của DS-2 sẽ phải lấy từ nguồn khác. Đây là câu hỏi cần người duyệt quyết định.
- Quyết định 001 trỏ tới `docs/04-oltp-tables.md`; tên file thực tế là `docs/04-oltp-schema-reference.md`. Theo quy ước "không sửa quyết định cũ", chênh lệch này được ghi ở đây, chưa sửa file quyết định.
- **Bất biến về số tiền capture (nhắc lại quyết định 001, không sửa quyết định).** Quyết định 001 viết "`amount_captured` phải khớp với bảng `captures`", nhưng **[nguồn]** `captures` chỉ có dòng khi `capture_method = manual_multiple` (xem §4.1, bước 5). Cách đọc đầy đủ **[diễn giải]**: khi attempt có `capture_method = manual_multiple` thì `payment_intent.amount_captured` khớp tổng `captures.amount` của đơn; ngược lại (capture một lần) không có dòng `captures`, số tiền capture nằm ở attempt `charged` và `payment_intent.amount_captured`. Hai nguồn này loại trừ nhau, không cộng dồn.
- **Settlement và biểu phí không phải bảng OLTP.** File settlement của acquirer (nguồn 2), biểu phí merchant/connector và tỷ giá (nguồn 3) đến từ nguồn ngoài (xem `docs/02` mục 6–7). Hyperswitch không có chúng, nên tài liệu này không mô tả như bảng của Hyperswitch. Vì vậy KPI-RECON-01…05 và KPI-FEE-01…04 chỉ lấy **một nửa** dữ liệu từ các bảng trên (sự kiện tiền nội bộ), nửa còn lại từ nguồn ngoài.

### 2.2 Bảng đã cân nhắc nhưng không đưa vào

**[nguồn]** các bảng sau đều có trong `schema.rs`; lý do loại là **[diễn giải]** dựa trên `docs/02`.

| Bảng | Lý do không đưa vào |
|---|---|
| `payment_methods` | Chỉ lưu phương thức thanh toán **đã lưu** của khách (token, dữ liệu mã hóa `BYTEA`, nhiều cột nhạy cảm). Chiều "phương thức thanh toán", "card network", "BIN/issuer" của docs/02 §4.6 lấy từ các cột trong `payment_attempt` (`payment_method`, `payment_method_type`, `card_network`, `payment_method_data`). Không KPI nào cần bảng này |
| `authentication` | KPI-PERF-06 chỉ cần `payment_attempt.authentication_type` và trạng thái `authentication_failed` / `authentication_pending` của attempt (docs/02 §4.4). Chi tiết bước 3DS nằm ngoài KPI hiện có |
| `mandate`, `relay`, `incremental_authorization`, `payment_link` | Luồng ngoài phạm vi docs/02 (thanh toán định kỳ, relay, tăng hạn mức authorize, link thanh toán) |
| `payouts`, `payout_attempt` | Payout nằm ngoài phạm vi (docs/02 mục 11) |
| `organization`, `api_keys`, `events`, `routing_algorithm`, `dynamic_routing_stats`, `locker_mock_up` | Quản trị, cấu hình hệ thống hoặc hạ tầng của Hyperswitch. Chưa KPI nào cần. `routing_algorithm` và `dynamic_routing_stats` có thể được xem lại khi làm DS-1 (smart routing) |

---

## 3. Sơ đồ quan hệ logic

> **Đây là quan hệ logic, không phải khóa ngoại khai báo** (xem §1.1). Mỗi đường nối ghi **cột ID** tạo ra liên kết, theo dạng `bảng_con.cột`. Đường **liền** là liên kết bằng ID. Đường **chấm** là liên kết bằng **giá trị** (không có cột ID trỏ thẳng sang bảng kia). Sơ đồ chỉ vẽ liên kết chính, các liên kết phụ (ví dụ `payment_id` trên `refund`) nằm ở bảng §3.1.

```mermaid
erDiagram
    merchant_account ||--o{ business_profile : "business_profile.merchant_id"
    merchant_account ||--o{ merchant_connector_account : "merchant_connector_account.merchant_id"
    business_profile ||--o{ merchant_connector_account : "merchant_connector_account.profile_id"
    merchant_account ||--o{ customers : "customers.merchant_id"
    merchant_account ||--o{ payment_intent : "payment_intent.merchant_id"
    business_profile ||--o{ payment_intent : "payment_intent.profile_id"
    customers ||--o{ payment_intent : "payment_intent.customer_id"
    address ||--o{ payment_intent : "payment_intent.billing_address_id / shipping_address_id"
    payment_intent ||--o{ payment_attempt : "payment_attempt.payment_id"
    payment_intent |o--o| payment_attempt : "payment_intent.active_attempt_id"
    merchant_connector_account ||--o{ payment_attempt : "payment_attempt.merchant_connector_id"
    payment_attempt ||--o{ captures : "captures.authorized_attempt_id"
    payment_attempt ||--o{ refund : "refund.attempt_id"
    payment_attempt ||--o{ dispute : "dispute.attempt_id"
    payment_attempt ||--o{ fraud_check : "fraud_check.attempt_id"
    gateway_status_map }o..o{ payment_attempt : "connector + error_code/error_message khớp code/message"
    blocklist }o..o{ payment_attempt : "fingerprint_id khớp (theo merchant_id)"
```

Hai đường giữa `payment_intent` và `payment_attempt` có ý nghĩa khác nhau: `payment_attempt.payment_id` cho biết **mọi** attempt của một intent; `payment_intent.active_attempt_id` chỉ **một** attempt đang là attempt hiện hành.

### 3.1 Bảng liên kết chi tiết

Cột "Nguồn" ghi nơi đã xác minh. **[nguồn: schema.rs]** nghĩa là cả hai cột đều có trong định nghĩa bảng; riêng ý nghĩa "trỏ tới bảng kia" là suy ra từ tên cột, trừ khi có ghi code.

| Từ | Cột | Tới | Cột đích | Ghi chú | Nguồn |
|---|---|---|---|---|---|
| `business_profile` | `merchant_id` | `merchant_account` | `merchant_id` | | schema.rs |
| `merchant_connector_account` | `merchant_id` | `merchant_account` | `merchant_id` | | schema.rs |
| `merchant_connector_account` | `profile_id` | `business_profile` | `profile_id` | Nullable | schema.rs |
| `customers` | `merchant_id` | `merchant_account` | `merchant_id` | `customers.address_id` (nullable) trỏ `address.address_id` | schema.rs |
| `payment_intent` | `merchant_id` | `merchant_account` | `merchant_id` | | schema.rs |
| `payment_intent` | `profile_id` | `business_profile` | `profile_id` | Nullable | schema.rs |
| `payment_intent` | `customer_id` | `customers` | `customer_id` (+ `merchant_id`) | Nullable | schema.rs |
| `payment_intent` | `billing_address_id`, `shipping_address_id` | `address` | `address_id` | Nullable | schema.rs |
| `address` | `payment_id` | `payment_intent` | `payment_id` (+ `merchant_id`) | Liên kết ngược, nullable; ý nghĩa suy ra từ tên cột | schema.rs |
| `address` | `customer_id` | `customers` | `customer_id` (+ `merchant_id`) | Liên kết ngược, nullable; ý nghĩa suy ra từ tên cột | schema.rs |
| `payment_attempt` | `payment_id` (+ `merchant_id`) | `payment_intent` | `payment_id` | Mọi attempt của một intent | schema.rs |
| `payment_intent` | `active_attempt_id` | `payment_attempt` | `attempt_id` (+ `merchant_id`) | Attempt hiện hành; `NOT NULL`, migration đặt mặc định `'xxx'` | schema.rs, migration `2023-01-20-113235` |
| `payment_attempt` | `merchant_connector_id` | `merchant_connector_account` | `merchant_connector_id` | Nullable. Attempt cũng có cột `connector` (tên connector, dạng chuỗi) | schema.rs |
| `captures` | `authorized_attempt_id` | `payment_attempt` | `attempt_id` (+ `merchant_id`) | Đồng thời có `payment_id`, `merchant_id` | schema.rs; code `payment_capture.rs` |
| `refund` | `attempt_id` | `payment_attempt` | `attempt_id` (+ `merchant_id`) | Đồng thời có `payment_id`, `merchant_id`, `merchant_connector_id` | schema.rs; code `core/refunds.rs` |
| `dispute` | `attempt_id` | `payment_attempt` | `attempt_id` (+ `merchant_id`) | Đồng thời có `payment_id`, `merchant_id`, `merchant_connector_id` | schema.rs; code `core/webhooks/incoming.rs` |
| `fraud_check` | `attempt_id` | `payment_attempt` | `attempt_id` (+ `merchant_id`) | `payment_id` nullable. Phía attempt có cột `active_frm_id` (thêm bởi migration `2026-09-08-110000`) | schema.rs |
| `gateway_status_map` | `connector`, `code`, `message` (+ `flow`, `sub_flow`) | `payment_attempt` | `connector`, `error_code`, `error_message` | **Liên kết bằng giá trị.** Code Hyperswitch tra bảng này theo `(connector, flow, sub_flow, error_code, error_message)` lấy từ phản hồi lỗi của connector (`core/payments/helpers.rs`, hàm `perform_gsm_lookup`). Việc các giá trị đó được lưu y nguyên vào `payment_attempt.error_code` / `error_message` là **[diễn giải]**; docs/02 (KPI-PERF-04) còn nhắc `unified_code` |
| `blocklist` | `fingerprint_id` (+ `merchant_id`) | `payment_attempt` / `payment_intent` | `fingerprint_id` | **Liên kết bằng giá trị.** Cả hai bảng giao dịch đều có cột `fingerprint_id` (nullable). Cách Hyperswitch tính fingerprint (băm bằng khóa bí mật của merchant) là chi tiết nội bộ; script sinh dữ liệu cần tự quyết định cách khớp |

---

## 4. Đi theo một giao dịch qua các bảng

Phần này đi qua **một giao dịch ví dụ** để thấy mỗi bước ghi vào bảng nào và đổi cột nào.

**Kịch bản (minh họa, ID do tài liệu này đặt ra):**
merchant `M1`, profile `P1`, hai tài khoản connector `MCA_A` (connector A) và `MCA_B` (connector B), khách `C1`. Đơn `pay_001` giá 500.000 VND, capture thủ công (`capture_method = manual`). Lần thử 1 qua A bị từ chối. Lần thử 2 qua B được chấp thuận. Sau đó merchant capture, hoàn một phần, rồi khách khiếu nại.

Cách ghi: trạng thái là **nhãn thật trong DB** (snake_case, đã đối chiếu `enums.rs` và migrations **[nguồn]**). Phần "luật" (bước nào sinh trạng thái nào) có chỗ đã kiểm trong code, chỗ là **[diễn giải]**, được đánh dấu từng dòng.

| Bước | Sự kiện | Bảng có **dòng mới** | Cột chính thay đổi / được đặt |
|---|---|---|---|
| 0 | Chuẩn bị (đã có từ trước) | `merchant_account` (`M1`), `business_profile` (`P1`), `merchant_connector_account` (`MCA_A`, `MCA_B`), `customers` (`C1`) | `merchant_connector_account.merchant_id = M1`, `profile_id = P1`, `test_mode = false` (nếu `true` thì bị loại, docs/02 §4.3). `customers.merchant_id = M1` |
| 1 | Tạo đơn | `payment_intent`; `payment_attempt` (attempt 1) | `payment_intent`: `payment_id = pay_001`, `merchant_id = M1`, `profile_id = P1`, `customer_id = C1`, `amount = 500000`, `currency = VND`, `status = requires_payment_method`, `active_attempt_id = pay_001_1`, `attempt_count = 1`. `payment_attempt`: `attempt_id = pay_001_1`, `payment_id = pay_001`, `status = started` |
| 2 | Attempt 1 gửi connector A, bị từ chối | — (chỉ cập nhật `payment_attempt`; có thể có `fraud_check` nếu merchant bật FRM) | `payment_attempt` (`pay_001_1`): `connector = A`, `merchant_connector_id = MCA_A`, `status = failure`, đặt `error_code`, `error_message`. Intent `active_attempt_id` **vẫn** `pay_001_1` |
| 3 | Retry sang connector B (auto-retry) | `payment_attempt` (attempt 2) | Dòng mới: `attempt_id = pay_001_2`, `payment_id = pay_001`, `connector = B`, `merchant_connector_id = MCA_B`. Cập nhật `payment_intent`: `active_attempt_id = pay_001_2`, `attempt_count = 2` |
| 4 | Attempt 2 được issuer chấp thuận (authorize) | — | `payment_attempt` (`pay_001_2`): `status = authorized`, `connector_transaction_id` được điền, `amount_capturable = 500000`. `payment_intent.status = requires_capture` |
| 5 | Merchant capture toàn bộ | — (xem lưu ý về `captures`) | `payment_attempt` (`pay_001_2`): `status = charged`. `payment_intent`: `status = succeeded`, `amount_captured = 500000` |
| 6 | Hoàn một phần 100.000 | `refund` | Dòng mới: `refund_id`, `payment_id = pay_001`, `attempt_id = pay_001_2`, `connector_transaction_id` (của attempt 2), `refund_amount = 100000`, `total_amount = 500000`, `refund_status = pending`, sau đó `success`. Attempt và intent **không** đổi trạng thái |
| 7 | Khách khiếu nại (chargeback) | `dispute` | Dòng mới: `dispute_id`, `payment_id = pay_001`, `attempt_id = pay_001_2`, `merchant_connector_id = MCA_B`, `dispute_stage = dispute`, `dispute_status = dispute_opened`, `dispute_amount`, `challenge_required_by`. Về sau: `dispute_status` đổi thành `dispute_won` hoặc `dispute_lost` |

### 4.1 Căn cứ từng bước

- **Bước 1.** **[nguồn]** Attempt đầu tiên có `attempt_id = <payment_id>_1`, intent đặt `attempt_count = 1` (`core/payments/operations/payment_create.rs`; hàm `get_attempt_id` tạo định dạng `<payment_id>_<n>` ở `common_utils/src/id_type/payment.rs`). **[nguồn]** Trạng thái đầu của intent là `requires_payment_method` khi chưa có dữ liệu phương thức thanh toán hoặc khi `confirm = true`; ngược lại là `requires_confirmation` (`payment_intent_status_fsm` trong `core/payments/helpers.rs`). **[diễn giải]** `payment_attempt.status = started` là trạng thái đầu hợp lý của attempt (nhãn có thật, nhưng chưa kiểm dòng code đặt nó).
- **Bước 2.** Nhãn `failure` có thật **[nguồn]**. Việc một lần từ chối của connector được ghi là `failure` (thay vì `authorization_failed`) là **[diễn giải]**; docs/02 §4.4 xếp cả hai vào nhóm Declined, nên KPI không phụ thuộc lựa chọn này.
- **Bước 3.** **[nguồn]** Hàm retry (`core/payments/retry.rs`) chèn attempt mới với `attempt_id = <payment_id>_<attempt_count mới>` rồi cập nhật intent bằng `PaymentAttemptAndAttemptCountUpdate { active_attempt_id, attempt_count }`. Cột `payment_attempt.retry_type` có trong schema (`VARCHAR(64)`, nullable) và enum Rust `RetryType` có hai giá trị `manual_retry`, `auto_retry` (`crates/common_enums/src/enums.rs`) **[nguồn]**. Việc dùng nó để phân biệt retry tự động với retry do khách là **[diễn giải]**: chưa kiểm dòng code nào đặt giá trị này, nên cột có thể `NULL` (docs/02 KPI-PERF-03 cũng ghi "nếu không phân biệt được thì gộp").
- **Bước 4.** Nhãn `authorized` (attempt) và `requires_capture` (intent) có thật **[nguồn]**. Việc `amount_capturable` bằng số tiền authorize là **[diễn giải]**.
- **Bước 5.** Nhãn `charged` (attempt), `succeeded` (intent) có thật **[nguồn]**. **Lưu ý về bảng `captures`:** **[nguồn]** code `payment_capture.rs` chỉ chèn dòng vào `captures` khi `capture_method = manual_multiple` (một authorization được capture nhiều lần, mỗi lần một dòng, `captures.status` bắt đầu ở `started` rồi `charged`). Với capture một lần như kịch bản này **không có dòng `captures`**; số tiền capture nằm ở `payment_intent.amount_captured` và attempt `charged`. Đúng với ghi chú ở docs/02 §6.1 ("hoặc attempt `charged` nếu không có dòng capture"). Nếu kịch bản là `manual_multiple`, mỗi lần capture thêm một dòng `captures` với `authorized_attempt_id = pay_001_2`, `capture_sequence` tăng dần, và intent có thể ở trạng thái `partially_captured`.
- **Bước 6.** **[nguồn]** Khi tạo refund (`core/refunds.rs`), code chèn dòng `refund` với `refund_status = pending`, `attempt_id` và `connector_transaction_id` lấy từ **attempt thanh toán thành công**, `refund_amount` và `total_amount` như trên; việc cộng dồn các refund được kiểm với `payment_intent.amount_captured`. Nhãn `success` có thật. **[diễn giải]** Việc refund không đổi `payment_intent.status` hay `payment_attempt.status`: đoạn code tạo refund đã đọc không gọi cập nhật trạng thái hai bảng này, nhưng chưa kiểm các luồng đồng bộ trạng thái khác. Giá trị `refund_type` là một trong `instant_refund`, `regular_refund`, `retry_refund` **[nguồn]**.
- **Bước 7.** **[nguồn]** Dispute được tạo từ webhook của connector (`get_or_update_dispute_object` trong `core/webhooks/incoming.rs`); dòng mới lấy `payment_id`, `attempt_id`, `merchant_connector_id` từ attempt đã thanh toán, `dispute_id` sinh mới. Nhãn `dispute`, `dispute_opened`, `dispute_won`, `dispute_lost` có thật. Các cột `amount`, `currency`, `connector_status` là `VARCHAR` do connector trả về, còn số tiền để tính KPI là `dispute_amount` (`BIGINT`, minor unit). **[diễn giải]** Dispute không làm đổi trạng thái attempt/intent: hàm trên chỉ chèn hoặc cập nhật dòng `dispute`, chưa kiểm nơi khác.

### 4.2 Điều giao dịch ví dụ cho thấy về KPI

- **KPI-PERF-01 (theo attempt):** có 2 attempt đã gửi connector: `pay_001_1` Declined, `pay_001_2` Approved.
- **KPI-PERF-02 (theo đơn):** 1 đơn thành công vì có ít nhất một attempt Approved.
- **KPI-PERF-03 (retry cứu được):** đơn này là một đơn được cứu; cặp connector là `A → B`. Số tiền được cứu: 500.000.
- **Đối soát:** sự kiện tiền nội bộ gồm capture 500.000 (từ attempt `charged`, không có dòng `captures`), refund 100.000 (từ `refund`), chargeback (từ `dispute`).
- **Ngày quy về:** KPI theo attempt dùng `payment_attempt.created_at`; theo đơn dùng `payment_intent.created_at`; refund và dispute dùng ngày của chính sự kiện (xem docs/02 §4.5). Tất cả cắt ngày theo giờ VN (UTC+7).

---

## 5. Từ điển dữ liệu từng bảng

Mục này liệt kê **toàn bộ cột** của 13 bảng trong §2.1 tại commit `1592793`: tổng cộng 487 cột. Mỗi bảng có hai bảng cột: **"Cột dùng cho KPI/luồng POC"** (cột mà KPI, chiều phân tích, sự kiện đối soát hoặc DS trong docs/02 cần, hoặc là ứng viên cần cho chúng) và **"Các cột còn lại"** (cột của Hyperswitch mà POC chưa dùng; mô tả ngắn, không bỏ sót).

### 5.0 Cách đọc từ điển

**Nguồn của từng phần thông tin.**

- **Tên cột, kiểu PostgreSQL, null?, default** **[nguồn]**: lấy từ `information_schema.columns` sau khi áp toàn bộ 540 thư mục `migrations/*/up.sql` (thứ tự tên thư mục) lên một PostgreSQL 16 dùng một lần, rồi đối chiếu với `crates/diesel_models/src/schema.rs`. Tên cột và số cột của cả 13 bảng khớp `schema.rs` (số cột từng bảng: `address` 20, `blocklist` 8, `business_profile` 68, `captures` 19, `customers` 21, `dispute` 27, `fraud_check` 20, `gateway_status_map` 20, `merchant_account` 37, `merchant_connector_account` 29, `payment_attempt` 97, `payment_intent` 82, `refund` 39; tổng 487). Cột "Default" ghi nguyên văn biểu thức PostgreSQL; `-` nghĩa là không có default.
- **Ý nghĩa** có cột "Nhãn" ở cuối dòng: **[nguồn]** nghĩa là ý nghĩa đã đối chiếu với model/code/enum của Hyperswitch (đường dẫn được ghi ngay trong ô khi cần); **[diễn giải]** nghĩa là suy ra từ tên cột và vai trò chung, **chưa** kiểm trong code. Nhãn **không** áp cho kiểu/null/default (các thông tin này luôn là [nguồn]).
- Ô "Dùng cho" ghi "ứng viên" hoặc "chưa xác minh" khi cột có thể phục vụ KPI/chiều nhưng chưa có căn cứ chắc; các ứng viên đó được gom lại ở §6 cùng câu hỏi mở.

**Quy ước chung.**

- **Tiền.** Mọi cột số tiền (`amount`, `refund_amount`, `dispute_amount`, `amount_captured`...) là `BIGINT` lưu **minor unit**: đơn vị nhỏ nhất của tiền tệ. `Currency::is_zero_decimal_currency` có `VND` (`crates/common_enums/src/enums.rs`) **[nguồn]**, nên 100.000đ lưu `100000`; USD có 2 chữ số lẻ nên $12,50 lưu `1250`. Riêng `dispute` có **hai** cột tiền: `amount` (`VARCHAR(255)`, chuỗi do connector trả) và `dispute_amount` (`BIGINT`, minor unit); KPI dùng `dispute_amount`. Tương tự `dispute.currency` (`VARCHAR`) và `dispute.dispute_currency` (enum).
- **Thời gian.** Mọi cột thời gian trong 13 bảng là `TIMESTAMP` **không** có múi giờ (`timestamp without time zone`) **[nguồn: migrations]**. Giá trị là UTC theo quy ước Hyperswitch: hàm `common_utils::date_time::now()` lấy `OffsetDateTime::now_utc()` rồi bỏ offset (`crates/common_utils/src/lib.rs`) **[nguồn]**. Hệ quả cho dữ liệu giả và báo cáo: script sinh dữ liệu phải ghi UTC; báo cáo cộng 7 giờ rồi mới cắt ngày giờ VN (giả định A2 của docs/02: báo cáo cắt ngày theo giờ Việt Nam, UTC+7). Một số bảng (`dispute`, `fraud_check`, `gateway_status_map`) có default `now()` ở PostgreSQL; giá trị đó theo múi giờ của phiên kết nối, nên khi sinh dữ liệu **không** dựa vào default mà ghi giá trị tường minh **[diễn giải về hành vi PostgreSQL]**.
- **Enum.** Cột kiểu `ENUM` là enum của PostgreSQL; nhãn lấy từ migrations. Một vài cột có enum ở phía Rust nhưng lưu dưới dạng `VARCHAR` (ví dụ `payment_attempt.retry_type`, `gateway_status_map.decision`, `gateway_status_map.error_category`); các ô tương ứng nói rõ. Bảng này **không** gán thêm ý nghĩa cho giá trị enum ngoài những gì docs/02 §4.4 và §4 của tài liệu này đã xác minh; muốn hiểu giá trị enum, đọc `crates/common_enums/src/enums.rs`.
- **JSON/JSONB.** Cấu trúc chỉ được mô tả khi đã đọc model tương ứng (ghi rõ tên model trong ô). Ô nào ghi "Cấu trúc JSON chưa xác minh" thì không được giả định shape; ngay cả khi có model, không giả định mọi dòng có đủ khóa.
- **Cột nhạy cảm.** Cột `BYTEA` trong các bảng này là dữ liệu **mã hóa ở tầng ứng dụng** (kiểu `Encryption` của Hyperswitch; đã kiểm trong model `diesel_models` của `address`, `customers`, `merchant_account`, `merchant_connector_account`, `payment_intent`, `business_profile`) hoặc là bí mật (khóa, credential). Ô của chúng có chữ "Cảnh báo". **Không** dùng các cột này trong analytics, trong ví dụ công khai, hay trong dữ liệu giả có dạng giống dữ liệu thật. Cột JSON như `payment_method_data` không mã hóa nhưng chứa `last4`, tên chủ thẻ, hạn thẻ nếu connector/SDK có gửi, nên cũng cần cảnh báo.
- **Chỉ giữ trạng thái hiện tại.** **[nguồn]** Các bảng không có bảng/cột lịch sử; mỗi dòng chỉ phản ánh trạng thái mới nhất (ví dụ `dispute_stage`, `refund_status`, `payment_attempt.status` bị ghi đè tại chỗ). Muốn có lịch sử đổi trạng thái phải có CDC (quyết định 001).
- **Cột `id`.** Bốn bảng (`merchant_account`, `business_profile`, `merchant_connector_account`, `customers`) có thêm cột `id` (`VARCHAR(64)`, nullable) do migration thêm vào. Tên gợi ý định danh kiểu v2; mục đích chưa xác minh; POC không dùng.
- **Độ dài cột ID không đồng nhất** giữa các bảng (ví dụ `payment_attempt.merchant_connector_id` là `VARCHAR(32)`, `merchant_connector_account.merchant_connector_id` là `VARCHAR(128)`; `dispute.merchant_id` là `VARCHAR(255)`, các bảng khác `VARCHAR(64)`). Script sinh dữ liệu phải theo độ dài nhỏ nhất của mọi nơi mà một ID xuất hiện.

### 5.1 `payment_intent`

- **Một dòng là:** Một **đơn thanh toán** của khách (một lần merchant muốn thu tiền). Một đơn có một hoặc nhiều attempt.
- **Khóa chính:** `(payment_id, merchant_id)` **[nguồn: schema.rs]**.
- **Số cột:** 82 (bằng số cột của `payment_intent` trong `schema.rs`, đã đối chiếu tên từng cột).

#### Cột dùng cho KPI/luồng POC (21 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `payment_id` | VARCHAR(64) | **không** | - | Mã đơn thanh toán (một phần của khóa chính). Định dạng do merchant đặt hoặc Hyperswitch sinh | Khóa ghép với `payment_attempt.payment_id`; PERF-02/03/05 | [diễn giải] |
| `merchant_id` | VARCHAR(64) | **không** | - | Merchant sở hữu đơn (một phần của khóa chính; luôn ghép cả cột này) | Chiều Merchant | [diễn giải] |
| `status` | ENUM `IntentStatus` | **không** | - | Trạng thái của **đơn** (enum `IntentStatus`). KPI không dùng cột này để xác định thành công (docs/02 §4.5), chỉ dùng để đối chiếu. Xem danh sách giá trị của `IntentStatus` dưới bảng. | Đối chiếu, không dùng tính KPI | [nguồn] |
| `amount` | BIGINT | **không** | - | Số tiền của đơn, **minor unit** (VND: 100.000đ lưu `100000`; USD: $12,50 lưu `1250`) | PERF-03 (số tiền được cứu); khoảng số tiền | [nguồn] |
| `currency` | ENUM `Currency` | có | - | Tiền tệ của đơn (enum `Currency`, có `VND`, `USD`). Giá trị: xem `common_enums/src/enums.rs`. | Chiều Tiền tệ; quy đổi VND (nguồn 3) | [nguồn] |
| `amount_captured` | BIGINT | có | - | Tổng số tiền đã capture của đơn, minor unit. Nullable: đơn chưa capture thì có thể `NULL` | GMV theo đơn; kiểm tra tổng refund (§4.1, bước 6) | [nguồn] |
| `customer_id` | VARCHAR(64) | có | - | Mã khách trong `customers` (cùng `merchant_id`) | DS-2 lịch sử khách | [diễn giải] |
| `shipping_address_id` | VARCHAR(64) | có | - | Mã địa chỉ giao hàng, trỏ `address.address_id` | DS-2 (địa chỉ) | [diễn giải] |
| `billing_address_id` | VARCHAR(64) | có | - | Mã địa chỉ thanh toán, trỏ `address.address_id` | DS-2 (quốc gia khách) | [diễn giải] |
| `created_at` | TIMESTAMP | **không** | - | Thời điểm tạo đơn (UTC, xem §5.0) | Ngày quy về của KPI theo đơn (PERF-02/03/05) | [nguồn] |
| `modified_at` | TIMESTAMP | **không** | - | Thời điểm sửa gần nhất | Xác định bản ghi mới nhất khi CDC | [diễn giải] |
| `active_attempt_id` | VARCHAR(64) | **không** | `'xxx'::character varying` | `attempt_id` của attempt **hiện hành** (khác với "mọi attempt" qua `payment_attempt.payment_id`). `NOT NULL`, mặc định `'xxx'` **[diễn giải]** (placeholder trước khi có attempt) | Kiểm tra toàn vẹn (trỏ sai); PERF-03 | [nguồn] |
| `business_label` | VARCHAR(64) | có | - | Nhãn kinh doanh (legacy) | Ứng viên chiều "ngành hàng" (chưa xác minh) | [diễn giải] |
| `attempt_count` | SMALLINT | **không** | `1` | Số attempt đã tạo cho đơn. `NOT NULL`, mặc định `1`. Mỗi lần retry cập nhật cột này cùng `active_attempt_id` | Đối chiếu PERF-05 (PERF-05 vẫn đếm attempt đã gửi connector) | [nguồn] |
| `profile_id` | VARCHAR(64) | có | - | Profile của merchant, trỏ `business_profile.profile_id`. Nullable | Chiều Profile | [nguồn] |
| `payment_confirm_source` | ENUM `PaymentSource` | có | - | Nguồn xác nhận đơn (enum `PaymentSource`). Xem danh sách giá trị của `PaymentSource` dưới bảng. | Thiết bị/kênh (PERF-06) - ứng viên, chưa xác minh | [diễn giải] |
| `session_expiry` | TIMESTAMP | có | - | Thời điểm hết hạn phiên thanh toán | Ngưỡng "bỏ ngang" 3DS (PERF-06) - ứng viên, chưa xác minh | [diễn giải] |
| `fingerprint_id` | VARCHAR(64) | có | - | Mã fingerprint của phương thức thanh toán (băm). Cầu nối giá trị với `blocklist.fingerprint_id` | Nhận diện dò thẻ; DS-2 | [nguồn] |
| `psd2_sca_exemption_type` | ENUM `ScaExemptionType` | có | - | Loại miễn trừ SCA theo PSD2 (enum `ScaExemptionType`). Xem danh sách giá trị của `ScaExemptionType` dưới bảng. | PERF-06 (3DS) - ứng viên | [diễn giải] |
| `force_3ds_challenge` | BOOLEAN | có | `false` | Ép thử thách 3DS | PERF-06 (3DS) - ứng viên | [diễn giải] |
| `payment_channel` | VARCHAR(64) | có | `NULL::character varying` | Kênh thanh toán (chuỗi) | Thiết bị/kênh (PERF-06) - ứng viên, chưa xác minh giá trị | [diễn giải] |

#### Các cột còn lại (61 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `description` | VARCHAR(255) | có | - | Mô tả đơn do merchant gửi | - | [diễn giải] |
| `return_url` | VARCHAR(255) | có | - | URL đưa khách quay về sau thanh toán | - | [diễn giải] |
| `metadata` | JSONB | có | - | JSON metadata tùy ý do merchant gửi. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `connector_id` | VARCHAR(64) | có | - | Tên/mã connector gắn ở mức đơn (cột legacy, chưa xác minh nơi dùng). Connector dùng cho KPI nằm ở `payment_attempt`, không lấy từ đây | - | [diễn giải] |
| `statement_descriptor_name` | VARCHAR(255) | có | - | Tên hiển thị trên sao kê thẻ của khách | - | [diễn giải] |
| `statement_descriptor_suffix` | VARCHAR(255) | có | - | Hậu tố của statement descriptor | - | [diễn giải] |
| `last_synced` | TIMESTAMP | có | - | Lần cuối đồng bộ trạng thái với connector | - | [diễn giải] |
| `setup_future_usage` | ENUM `FutureUsage` | có | - | Có lưu phương thức thanh toán để dùng lần sau không (enum `FutureUsage`). Xem danh sách giá trị của `FutureUsage` dưới bảng. | - | [diễn giải] |
| `off_session` | BOOLEAN | có | - | Giao dịch do merchant khởi tạo khi khách vắng mặt | - | [diễn giải] |
| `client_secret` | VARCHAR(128) | có | - | Chuỗi bí mật phía client dùng để xác nhận đơn. Cảnh báo: không dùng trong analytics hay ví dụ công khai | - | [diễn giải] |
| `business_country` | ENUM `CountryAlpha2` | có | - | Quốc gia kinh doanh gắn với đơn (enum `CountryAlpha2`). Giá trị: xem `common_enums/src/enums.rs`. | - | [diễn giải] |
| `order_details` | JSONB[] | có | - | Mảng JSONB chi tiết hàng hóa trong đơn. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `allowed_payment_method_types` | JSON | có | - | JSON danh sách loại phương thức được phép. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `connector_metadata` | JSON | có | - | JSON metadata riêng của connector. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `feature_metadata` | JSON | có | - | JSON metadata tính năng. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `merchant_decision` | VARCHAR(64) | có | - | Quyết định của merchant với đơn đang chờ rà soát (ví dụ sau FRM). Chưa xác minh giá trị | - | [diễn giải] |
| `payment_link_id` | VARCHAR(255) | có | - | Mã payment link nếu đơn tạo từ link | - | [diễn giải] |
| `updated_by` | VARCHAR(32) | **không** | `'postgres_only'::character varying` | Chuỗi chỉ cách lưu/ai cập nhật gần nhất (mặc định `'postgres_only'`) | - | [diễn giải] |
| `surcharge_applicable` | BOOLEAN | có | - | Đơn có áp phụ phí | - | [diễn giải] |
| `request_incremental_authorization` | ENUM `RequestIncrementalAuthorization` | có | `'false'::"RequestIncrementalAuthorization"` | Yêu cầu tăng hạn mức authorize (enum `RequestIncrementalAuthorization`). Xem danh sách giá trị của `RequestIncrementalAuthorization` dưới bảng. | - | [diễn giải] |
| `incremental_authorization_allowed` | BOOLEAN | có | - | Có cho phép incremental authorization | - | [diễn giải] |
| `authorization_count` | INTEGER | có | - | Số lần authorize tăng hạn mức | - | [diễn giải] |
| `request_external_three_ds_authentication` | BOOLEAN | có | - | Yêu cầu xác thực 3DS bằng đơn vị ngoài | - | [diễn giải] |
| `charges` | JSONB | có | - | JSONB thông tin charge (split payment). Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `frm_metadata` | JSONB | có | - | JSONB metadata cho FRM. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `customer_details` | BYTEA | có | - | Chi tiết khách, mã hóa `BYTEA`. Cảnh báo: dữ liệu cá nhân mã hóa, không dùng trong analytics hay ví dụ công khai | - | [diễn giải] |
| `billing_details` | BYTEA | có | - | Chi tiết billing, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `merchant_order_reference_id` | VARCHAR(255) | có | `NULL::character varying` | Mã đơn của merchant (khác `payment_id`) | - | [diễn giải] |
| `shipping_details` | BYTEA | có | - | Chi tiết giao hàng, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `is_payment_processor_token_flow` | BOOLEAN | có | - | Cờ luồng token của processor | - | [diễn giải] |
| `shipping_cost` | BIGINT | có | - | Phí vận chuyển, minor unit | - | [diễn giải] |
| `organization_id` | VARCHAR(32) | **không** | `'default_org'::character varying` | Tổ chức chứa merchant (mặc định `'default_org'`) | - | [diễn giải] |
| `tax_details` | JSONB | có | - | JSONB chi tiết thuế. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `skip_external_tax_calculation` | BOOLEAN | có | - | Bỏ qua tính thuế ngoài | - | [diễn giải] |
| `request_extended_authorization` | BOOLEAN | có | - | Yêu cầu extended authorization | - | [diễn giải] |
| `split_payments` | JSONB | có | - | JSONB cấu hình chia thanh toán. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `platform_merchant_id` | VARCHAR(64) | có | - | Merchant nền tảng (mô hình platform) | - | [diễn giải] |
| `force_3ds_challenge_trigger` | BOOLEAN | có | `false` | Cờ trigger ép thử thách 3DS | - | [diễn giải] |
| `processor_merchant_id` | VARCHAR(64) | có | - | Merchant xử lý (mô hình platform) | - | [diễn giải] |
| `created_by` | VARCHAR(255) | có | - | Chuỗi chỉ nguồn tạo bản ghi | - | [diễn giải] |
| `is_iframe_redirection_enabled` | BOOLEAN | có | - | Cờ cho phép chuyển hướng trong iframe | - | [diễn giải] |
| `extended_return_url` | VARCHAR(2048) | có | - | URL quay về mở rộng | - | [diễn giải] |
| `is_payment_id_from_merchant` | BOOLEAN | có | - | `payment_id` do merchant đặt hay Hyperswitch sinh | - | [diễn giải] |
| `tax_status` | VARCHAR | có | - | Trạng thái thuế | - | [diễn giải] |
| `discount_amount` | BIGINT | có | - | Tiền giảm giá, minor unit | - | [diễn giải] |
| `shipping_amount_tax` | BIGINT | có | - | Thuế trên phí vận chuyển, minor unit | - | [diễn giải] |
| `duty_amount` | BIGINT | có | - | Thuế quan, minor unit | - | [diễn giải] |
| `order_date` | TIMESTAMP | có | - | Ngày đặt hàng | - | [diễn giải] |
| `enable_partial_authorization` | BOOLEAN | có | - | Cho phép authorize một phần | - | [diễn giải] |
| `enable_overcapture` | BOOLEAN | có | - | Cho phép capture vượt số authorize | - | [diễn giải] |
| `mit_category` | VARCHAR(64) | có | - | Nhóm giao dịch do merchant khởi tạo (MIT) | - | [diễn giải] |
| `billing_descriptor` | JSONB | có | - | JSONB mô tả billing hiển thị. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `tokenization` | VARCHAR(64) | có | - | Cờ/chế độ tokenization (chuỗi) | - | [diễn giải] |
| `partner_merchant_identifier_details` | JSONB | có | - | JSONB nhận diện đối tác. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `state_metadata` | JSONB | có | - | JSONB metadata trạng thái. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `installment_options` | JSONB | có | - | JSONB tùy chọn trả góp. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `profile_acquirer_id` | VARCHAR(64) | có | - | Mã acquirer cấu hình ở profile | - | [diễn giải] |
| `external_surcharge_strategy` | VARCHAR(64) | có | - | Chiến lược phụ phí bên ngoài | - | [diễn giải] |
| `external_surcharge_applicable` | BOOLEAN | có | - | Có áp phụ phí bên ngoài | - | [diễn giải] |
| `is_account_funded_transaction` | BOOLEAN | có | - | Cờ giao dịch nạp từ tài khoản | - | [diễn giải] |
| `recipient_details` | BYTEA | có | - | Chi tiết người nhận, mã hóa `BYTEA`. Cảnh báo: không dùng trong analytics hay ví dụ công khai | - | [diễn giải] |

**Enum dùng trong bảng** (nhãn lấy từ migrations đã áp dụng **[nguồn]**; định nghĩa phía code ở `crates/common_enums/src/enums.rs`; không diễn giải thêm ý nghĩa):

- `IntentStatus`: `succeeded`, `failed`, `cancelled`, `processing`, `requires_customer_action`, `requires_merchant_action`, `requires_payment_method`, `requires_confirmation`, `requires_capture`, `partially_captured`, `partially_captured_and_capturable`, `conflicted`, `expired`, `partially_authorized_and_requires_capture`, `cancelled_post_capture`, `partially_captured_and_processing`, `review`
- `FutureUsage`: `on_session`, `off_session`
- `PaymentSource`: `merchant_server`, `postman`, `dashboard`, `sdk`, `webhook`, `external_authenticator`
- `RequestIncrementalAuthorization`: `true`, `false`, `default`
- `ScaExemptionType`: `low_value`, `transaction_risk_analysis`

### 5.2 `payment_attempt`

- **Một dòng là:** Một **lần thử** thanh toán của một đơn, gửi qua một connector (nếu đã gửi). Nhiều attempt có thể thuộc cùng một `payment_intent`.
- **Khóa chính:** `(attempt_id, merchant_id)` **[nguồn: schema.rs]**.
- **Số cột:** 97 (bằng số cột của `payment_attempt` trong `schema.rs`, đã đối chiếu tên từng cột).

#### Cột dùng cho KPI/luồng POC (41 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `payment_id` | VARCHAR(64) | **không** | - | Mã đơn cha (cùng `merchant_id` trỏ `payment_intent`) | Gom attempt theo đơn (PERF-02/03/05) | [nguồn] |
| `merchant_id` | VARCHAR(64) | **không** | - | Merchant (một phần của khóa chính) | Chiều Merchant | [diễn giải] |
| `attempt_id` | VARCHAR(64) | **không** | - | Mã attempt, một phần của khóa chính. Định dạng `<payment_id>_<n>` | Grain của PERF-01/04/06 | [nguồn] |
| `status` | ENUM `AttemptStatus` | **không** | - | Trạng thái attempt (enum `AttemptStatus`). Phân nhóm Approved/Declined/Blocked/Đang xử lý/Bất thường theo docs/02 §4.4. Xem danh sách giá trị của `AttemptStatus` dưới bảng. **[nguồn]** Hai nhãn `expired` (migration `2025-07-24-214849_add_expired_to_intent_and_attempt_status_and_event`) và `capture_review` (migration `2026-05-08-112325_add_capture_review_to_attempt_status`) chưa được docs/02 §4.4 xếp nhóm (docs/02 §4.4 phân loại 27 trên 29 nhãn); tài liệu này không gán nhóm, xem OQ-04-08. | PERF-01…06; GMV (`charged`) | [nguồn] |
| `amount` | BIGINT | **không** | - | Số tiền attempt, minor unit | PERF-01 theo giá trị; khoảng số tiền; GMV khi `charged` (xem §6; chưa tính `partial_charged*`, xem OQ-04-15) | [nguồn] |
| `currency` | ENUM `Currency` | có | - | Tiền tệ (enum `Currency`). Giá trị: xem `common_enums/src/enums.rs`. | Chiều Tiền tệ | [nguồn] |
| `connector` | VARCHAR(64) | có | - | Tên connector xử lý (chuỗi, tên thật theo Hyperswitch; dữ liệu giả dùng tên hư cấu) | Chiều Connector; cặp connector của PERF-03; khóa ghép đối soát | [nguồn] |
| `error_message` | TEXT | có | - | Thông báo lỗi do connector trả | PERF-04 (khớp `gateway_status_map.message`) | [nguồn] |
| `payment_method` | VARCHAR | có | - | Nhóm phương thức thanh toán (chuỗi, ví dụ thẻ/ví) | Chiều Phương thức thanh toán | [diễn giải] |
| `connector_transaction_id` | VARCHAR(128) | có | - | Mã giao dịch phía connector. Nullable cho tới khi connector trả về | Khóa ghép đối soát (connector + mã + loại sự kiện) | [nguồn] |
| `capture_method` | ENUM `CaptureMethod` | có | - | Cách capture (enum `CaptureMethod`, gồm `manual_multiple`). Xem danh sách giá trị của `CaptureMethod` dưới bảng. | Quyết định có dòng `captures` hay không | [nguồn] |
| `authentication_type` | ENUM `AuthenticationType` | có | - | Có 3DS hay không (enum `AuthenticationType`: `three_ds`, `no_three_ds`). Xem danh sách giá trị của `AuthenticationType` dưới bảng. | PERF-06; chiều Xác thực | [nguồn] |
| `created_at` | TIMESTAMP | **không** | - | Thời điểm tạo attempt (UTC, xem §5.0) | Ngày quy về của KPI theo attempt; xác định "attempt đầu tiên" PERF-03 | [nguồn] |
| `modified_at` | TIMESTAMP | **không** | - | Thời điểm sửa gần nhất | CDC; thời gian rớt 3DS - ứng viên | [diễn giải] |
| `amount_to_capture` | BIGINT | có | - | Số tiền yêu cầu capture, minor unit | GMV - ứng viên (xem §6) | [diễn giải] |
| `browser_info` | JSONB | có | - | JSONB thông tin trình duyệt khách. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | Thiết bị/kênh - ứng viên | [diễn giải] |
| `error_code` | VARCHAR(255) | có | `NULL::character varying` | Mã lỗi do connector trả | PERF-04 (khớp `gateway_status_map.code`) | [nguồn] |
| `payment_method_type` | VARCHAR(64) | có | - | Loại phương thức chi tiết (chuỗi, ví dụ credit/debit) | Chiều Phương thức thanh toán | [diễn giải] |
| `payment_method_data` | JSONB | có | - | JSONB dữ liệu bổ sung về phương thức thanh toán (không phải số thẻ đầy đủ). Mô hình `AdditionalPaymentData` (`api_models/src/payments.rs`); nhánh thẻ là `AdditionalCardInfo` với các khóa gồm `card_issuer`, `card_network`, `card_type`, `card_issuing_country`, `card_isin`, `card_extended_bin`, `last4`, `bank_code`... Không giả định mọi dòng có đủ khóa. Cảnh báo: có `card_exp_month/year`, `card_holder_name`, `last4`: không đưa vào ví dụ công khai | Chiều BIN, issuer, quốc gia phát hành, debit/credit (PERF-01) | [nguồn] |
| `straight_through_algorithm` | JSONB | có | - | JSONB thuật toán routing ép. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | Chiều Routing - ứng viên | [diễn giải] |
| `error_reason` | TEXT | có | - | Lý do lỗi (văn bản) | PERF-04 | [diễn giải] |
| `multiple_capture_count` | SMALLINT | có | - | Số lần capture khi capture nhiều lần | Đối chiếu với số dòng `captures` | [diễn giải] |
| `connector_response_reference_id` | VARCHAR(128) | có | - | Mã tham chiếu connector trả về | Khóa ghép đối soát - ứng viên | [diễn giải] |
| `merchant_connector_id` | VARCHAR(32) | có | - | Tài khoản connector, trỏ `merchant_connector_account.merchant_connector_id`. Nullable. Lưu ý `VARCHAR(32)` trong khi cột đích là `VARCHAR(128)` | Chiều Connector; loại trừ `test_mode` (docs/02 §4.3) | [nguồn] |
| `unified_code` | VARCHAR(255) | có | - | Mã lỗi thống nhất | PERF-04 | [diễn giải] |
| `unified_message` | VARCHAR(1024) | có | - | Thông báo lỗi thống nhất | PERF-04 | [diễn giải] |
| `external_three_ds_authentication_attempted` | BOOLEAN | có | `false` | Có thử 3DS qua đơn vị ngoài | PERF-06 - ứng viên | [diễn giải] |
| `authentication_connector` | VARCHAR(64) | có | - | Connector xác thực 3DS | PERF-06 (xem theo issuer/connector xác thực) | [diễn giải] |
| `fingerprint_id` | VARCHAR(64) | có | - | Fingerprint phương thức thanh toán, cầu nối với `blocklist` | Nhận diện dò thẻ; DS-2 | [nguồn] |
| `payment_method_billing_address_id` | VARCHAR(64) | có | - | Địa chỉ billing của phương thức, trỏ `address.address_id` | DS-2 | [diễn giải] |
| `client_source` | VARCHAR(64) | có | `NULL::character varying` | Nguồn client | Thiết bị/kênh - ứng viên | [diễn giải] |
| `profile_id` | VARCHAR(64) | **không** | `'default_profile'::character varying` | Profile (`NOT NULL`, mặc định `'default_profile'`) | Chiều Profile | [diễn giải] |
| `card_network` | VARCHAR(32) | có | - | Card network (chuỗi, ví dụ `Visa`). Đã có mô hình `AdditionalCardInfo.card_network` dùng cùng khái niệm; hai nơi có thể lệch nhau, chưa xác minh | Chiều Card network | [nguồn] |
| `issuer_error_code` | VARCHAR(64) | có | `NULL::character varying` | Mã lỗi từ issuer | PERF-04 - ứng viên | [diễn giải] |
| `issuer_error_message` | TEXT | có | - | Thông báo lỗi từ issuer | PERF-04 - ứng viên | [diễn giải] |
| `routing_approach` | ENUM `RoutingApproach` | có | - | Cách routing đã chọn connector (enum `RoutingApproach`). Xem danh sách giá trị của `RoutingApproach` dưới bảng. | Chiều Cách routing (PERF-01); DS-1 | [nguồn] |
| `connector_request_reference_id` | VARCHAR(255) | có | - | Mã tham chiếu PSP gửi cho connector | Khóa ghép đối soát - ứng viên | [diễn giải] |
| `error_details` | JSONB | có | - | JSONB lỗi có cấu trúc. Mô hình `ErrorDetails` (`diesel_models/src/payment_attempt.rs`) gồm `unified_details` (category, message, standardised_code, description, user_guidance_message, recommended_action), `issuer_details`, `connector_details`. Không giả định mọi dòng đều có | PERF-04 - ứng viên | [nguồn] |
| `retry_type` | VARCHAR(64) | có | - | Loại retry. Enum Rust `RetryType` có hai giá trị `manual_retry`, `auto_retry` (`common_enums`), lưu `VARCHAR(64)` | PERF-03 (phân biệt retry tự động và do khách) | [nguồn] |
| `external_threeds_authentication_type` | VARCHAR(64) | có | - | Loại 3DS bên ngoài (chuỗi) | PERF-06 - ứng viên | [diễn giải] |
| `active_frm_id` | VARCHAR(64) | có | - | `frm_id` của lần kiểm tra FRM đang hiệu lực, trỏ `fraud_check.frm_id` | Nhóm lỗi "FRM chặn" (PERF-04); DS-2 | [diễn giải] |

#### Các cột còn lại (56 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `save_to_locker` | BOOLEAN | có | - | Có lưu thẻ vào locker | - | [diễn giải] |
| `offer_amount` | BIGINT | có | - | Tiền ưu đãi, minor unit | - | [diễn giải] |
| `surcharge_amount` | BIGINT | có | - | Phụ phí, minor unit | - | [diễn giải] |
| `tax_amount` | BIGINT | có | - | Thuế, minor unit | - | [diễn giải] |
| `payment_method_id` | VARCHAR(64) | có | - | Mã phương thức đã lưu (`payment_methods`, bảng ngoài phạm vi) | - | [diễn giải] |
| `capture_on` | TIMESTAMP | có | - | Thời điểm hẹn capture | - | [diễn giải] |
| `confirm` | BOOLEAN | **không** | - | Attempt đã được xác nhận chưa. `NOT NULL`, không default | - | [diễn giải] |
| `last_synced` | TIMESTAMP | có | - | Lần cuối đồng bộ với connector | - | [diễn giải] |
| `cancellation_reason` | VARCHAR(255) | có | - | Lý do hủy | - | [diễn giải] |
| `mandate_id` | VARCHAR(64) | có | - | Mã mandate (thanh toán định kỳ) | - | [diễn giải] |
| `payment_token` | VARCHAR(128) | có | - | Token phương thức thanh toán. Cảnh báo: không dùng trong ví dụ công khai | - | [diễn giải] |
| `connector_metadata` | JSONB | có | - | JSONB metadata của connector. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `payment_experience` | VARCHAR(50) | có | - | Trải nghiệm thanh toán (chuỗi: redirect, SDK...) | - | [diễn giải] |
| `business_sub_label` | VARCHAR(64) | có | - | Nhãn con của business (legacy) | - | [diễn giải] |
| `preprocessing_step_id` | VARCHAR | có | - | Mã bước tiền xử lý | - | [diễn giải] |
| `mandate_details` | JSONB | có | - | JSONB chi tiết mandate. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `amount_capturable` | BIGINT | **không** | `0` | Số tiền còn có thể capture, minor unit. `NOT NULL`, mặc định `0` | - | [diễn giải] |
| `updated_by` | VARCHAR(32) | **không** | `'postgres_only'::character varying` | Chuỗi chỉ cách lưu/ai cập nhật (mặc định `'postgres_only'`) | - | [diễn giải] |
| `authentication_data` | JSON | có | - | JSON dữ liệu xác thực 3DS. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `encoded_data` | TEXT | có | - | Dữ liệu mã hóa dạng text (connector) | - | [diễn giải] |
| `net_amount` | BIGINT | có | - | Số tiền ròng sau phụ phí/thuế/vận chuyển, minor unit. Công thức chưa xác minh | - | [diễn giải] |
| `authentication_id` | VARCHAR(64) | có | - | Mã bản ghi xác thực (bảng `authentication`, ngoài phạm vi) | - | [diễn giải] |
| `mandate_data` | JSONB | có | - | JSONB dữ liệu mandate. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `charge_id` | VARCHAR(64) | có | - | Mã charge (split) | - | [diễn giải] |
| `client_version` | VARCHAR(64) | có | `NULL::character varying` | Phiên bản client | - | [diễn giải] |
| `customer_acceptance` | JSONB | có | - | JSONB xác nhận đồng ý của khách. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `organization_id` | VARCHAR(32) | **không** | `'default_org'::character varying` | Tổ chức (mặc định `'default_org'`) | - | [diễn giải] |
| `shipping_cost` | BIGINT | có | - | Phí vận chuyển, minor unit | - | [diễn giải] |
| `order_tax_amount` | BIGINT | có | - | Thuế đơn hàng, minor unit | - | [diễn giải] |
| `connector_transaction_data` | VARCHAR(512) | có | - | Dữ liệu giao dịch connector (phiên bản rút gọn, `VARCHAR(512)`) | - | [diễn giải] |
| `connector_mandate_detail` | JSONB | có | - | JSONB mandate phía connector. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `request_extended_authorization` | BOOLEAN | có | - | Yêu cầu extended authorization | - | [diễn giải] |
| `extended_authorization_applied` | BOOLEAN | có | - | Đã áp extended authorization | - | [diễn giải] |
| `capture_before` | TIMESTAMP | có | - | Hạn cuối capture | - | [diễn giải] |
| `processor_transaction_data` | TEXT | có | - | Dữ liệu giao dịch processor (`TEXT`) | - | [diễn giải] |
| `card_discovery` | ENUM `CardDiscovery` | có | - | Cách tìm ra thẻ (enum `CardDiscovery`). Xem danh sách giá trị của `CardDiscovery` dưới bảng. | - | [diễn giải] |
| `charges` | JSONB | có | - | JSONB charge (split). Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `processor_merchant_id` | VARCHAR(64) | có | - | Merchant xử lý (mô hình platform) | - | [diễn giải] |
| `created_by` | VARCHAR(255) | có | - | Chuỗi chỉ nguồn tạo | - | [diễn giải] |
| `setup_future_usage_applied` | ENUM `FutureUsage` | có | - | Giá trị `setup_future_usage` đã áp (enum `FutureUsage`). Xem danh sách giá trị của `FutureUsage` dưới bảng. | - | [diễn giải] |
| `network_transaction_id` | VARCHAR(255) | có | - | Mã giao dịch phía card network | - | [diễn giải] |
| `is_overcapture_enabled` | BOOLEAN | có | - | Cờ overcapture | - | [diễn giải] |
| `network_details` | JSONB | có | - | JSONB chi tiết network. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `is_stored_credential` | BOOLEAN | có | - | Cờ dùng thông tin đã lưu | - | [diễn giải] |
| `authorized_amount` | BIGINT | có | - | Số tiền đã authorize, minor unit | - | [diễn giải] |
| `extended_authorization_last_applied_at` | TIMESTAMP | có | - | Lần cuối áp extended authorization | - | [diễn giải] |
| `tokenization` | VARCHAR(64) | có | - | Cờ/chế độ tokenization (chuỗi) | - | [diễn giải] |
| `encrypted_payment_method_data` | BYTEA | có | - | Dữ liệu phương thức thanh toán mã hóa `BYTEA`. Cảnh báo: không dùng trong analytics hay ví dụ công khai | - | [diễn giải] |
| `installment_data` | JSONB | có | - | JSONB dữ liệu trả góp. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `external_surcharge_details` | JSONB | có | - | JSONB phụ phí bên ngoài. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `network_transaction_link_id` | VARCHAR(255) | có | - | Mã liên kết giao dịch network | - | [diễn giải] |
| `sender_payment_instrument_id` | VARCHAR(255) | có | - | Mã công cụ thanh toán bên gửi | - | [diễn giải] |
| `applied_offer_details` | JSONB | có | - | JSONB ưu đãi đã áp. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `fingerprint_type` | VARCHAR(10) | có | - | Loại fingerprint (chuỗi ngắn) | - | [diễn giải] |
| `payment_account_reference` | VARCHAR(255) | có | - | Payment Account Reference (PAR) của thẻ. Cảnh báo: định danh thẻ, không dùng trong ví dụ công khai | - | [diễn giải] |
| `applied_overrides` | JSONB | có | - | JSONB ghi đè đã áp. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |

**Enum dùng trong bảng** (nhãn lấy từ migrations đã áp dụng **[nguồn]**; định nghĩa phía code ở `crates/common_enums/src/enums.rs`; không diễn giải thêm ý nghĩa):

- `AttemptStatus`: `started`, `authentication_failed`, `router_declined`, `authentication_successful`, `authentication_pending`, `authorized`, `authorization_failed`, `charged`, `authorizing`, `cod_initiated`, `voided`, `void_initiated`, `capture_initiated`, `capture_failed`, `void_failed`, `auto_refunded`, `partial_charged`, `pending`, `failure`, `payment_method_awaited`, `confirmation_awaited`, `device_data_collection_pending`, `unresolved`, `partial_charged_and_chargeable`, `integrity_failure`, `expired`, `partially_authorized`, `voided_post_charge`, `capture_review`
- `CaptureMethod`: `automatic`, `manual`, `sequential_automatic`, `manual_multiple`, `scheduled`
- `AuthenticationType`: `three_ds`, `no_three_ds`
- `CardDiscovery`: `manual`, `saved_card`, `click_to_pay`
- `FutureUsage`: `on_session`, `off_session`
- `RoutingApproach`: `success_rate_exploitation`, `success_rate_exploration`, `contract_based_routing`, `debit_routing`, `rule_based_routing`, `volume_based_routing`, `default_fallback`, `straight_through_routing`

### 5.3 `captures`

- **Một dòng là:** Một lần **capture** của một authorization. Chỉ có dòng khi `capture_method = manual_multiple` (§4.1 bước 5).
- **Khóa chính:** `capture_id` **[nguồn: schema.rs]**.
- **Số cột:** 19 (bằng số cột của `captures` trong `schema.rs`, đã đối chiếu tên từng cột).

#### Cột dùng cho KPI/luồng POC (11 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `capture_id` | VARCHAR(64) | **không** | - | Mã một lần capture (khóa chính) | Sự kiện tiền "capture" (docs/02 §6.1) | [diễn giải] |
| `payment_id` | VARCHAR(64) | **không** | - | Mã đơn | Gom theo đơn | [diễn giải] |
| `merchant_id` | VARCHAR(64) | **không** | - | Merchant | Chiều Merchant | [diễn giải] |
| `status` | ENUM `CaptureStatus` | **không** | - | Trạng thái capture (enum `CaptureStatus`). Xem danh sách giá trị của `CaptureStatus` dưới bảng. | Chỉ tính capture thành công cho RECON | [nguồn] |
| `amount` | BIGINT | **không** | - | Số tiền của lần capture, minor unit | RECON-01/02 (giá trị); GMV | [nguồn] |
| `currency` | ENUM `Currency` | có | - | Tiền tệ (enum `Currency`). Giá trị: xem `common_enums/src/enums.rs`. | Quy đổi VND | [diễn giải] |
| `connector` | VARCHAR(255) | **không** | - | Tên connector. `NOT NULL` | Khóa ghép đối soát | [diễn giải] |
| `created_at` | TIMESTAMP | **không** | - | Thời điểm tạo dòng capture (UTC, xem §5.0) | Ngày của sự kiện capture; ngày đến hạn quyết toán (RECON, nguồn 3) | [nguồn] |
| `authorized_attempt_id` | VARCHAR(64) | **không** | - | Attempt đã authorize, trỏ `payment_attempt.attempt_id` | Nối capture về attempt (card network, merchant_connector_id) | [nguồn] |
| `connector_capture_id` | VARCHAR(128) | có | - | Mã capture phía connector | Khóa ghép đối soát khi capture nhiều lần (docs/02 §6.1) | [nguồn] |
| `connector_response_reference_id` | VARCHAR(128) | có | - | Mã tham chiếu connector trả về | Khóa ghép đối soát - ứng viên | [diễn giải] |

#### Các cột còn lại (8 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `error_message` | VARCHAR(255) | có | - | Thông báo lỗi khi capture lỗi | - | [diễn giải] |
| `error_code` | VARCHAR(255) | có | - | Mã lỗi khi capture lỗi | - | [diễn giải] |
| `error_reason` | VARCHAR(255) | có | - | Lý do lỗi khi capture lỗi | - | [diễn giải] |
| `tax_amount` | BIGINT | có | - | Thuế, minor unit | - | [diễn giải] |
| `modified_at` | TIMESTAMP | **không** | - | Thời điểm sửa gần nhất | - | [diễn giải] |
| `capture_sequence` | SMALLINT | **không** | - | Thứ tự capture của cùng một authorization | - | [nguồn] |
| `connector_capture_data` | VARCHAR(512) | có | - | Dữ liệu capture phía connector, `VARCHAR(512)` | - | [diễn giải] |
| `processor_capture_data` | TEXT | có | - | Dữ liệu capture phía processor, `TEXT` | - | [diễn giải] |

**Enum dùng trong bảng** (nhãn lấy từ migrations đã áp dụng **[nguồn]**; định nghĩa phía code ở `crates/common_enums/src/enums.rs`; không diễn giải thêm ý nghĩa):

- `CaptureStatus`: `started`, `charged`, `pending`, `failed`

### 5.4 `refund`

- **Một dòng là:** Một lần **hoàn tiền** (đầy đủ hoặc một phần) trên một attempt đã thanh toán.
- **Khóa chính:** `(merchant_id, refund_id)` **[nguồn: schema.rs]**.
- **Số cột:** 39 (bằng số cột của `refund` trong `schema.rs`, đã đối chiếu tên từng cột).

#### Cột dùng cho KPI/luồng POC (17 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `refund_id` | VARCHAR(64) | **không** | - | Mã refund (một phần của khóa chính `(merchant_id, refund_id)`) | Grain của KPI-DISP-01 | [diễn giải] |
| `payment_id` | VARCHAR(64) | **không** | - | Mã đơn | Gom theo đơn | [diễn giải] |
| `merchant_id` | VARCHAR(64) | **không** | - | Merchant | Chiều Merchant | [diễn giải] |
| `connector_transaction_id` | VARCHAR(128) | **không** | - | Mã giao dịch phía connector của attempt thanh toán gốc. `NOT NULL` | Khóa ghép đối soát (loại sự kiện refund) | [nguồn] |
| `connector` | VARCHAR(64) | **không** | - | Tên connector. `NOT NULL` | Chiều Connector; khóa ghép đối soát | [diễn giải] |
| `connector_refund_id` | VARCHAR(128) | có | - | Mã refund phía connector. Nullable cho tới khi connector trả về | Khóa ghép đối soát refund (docs/02 §6.1) | [nguồn] |
| `total_amount` | BIGINT | **không** | - | Tổng số tiền thanh toán gốc, minor unit | Tỷ lệ refund theo giao dịch | [nguồn] |
| `currency` | ENUM `Currency` | **không** | - | Tiền tệ (enum `Currency`). Giá trị: xem `common_enums/src/enums.rs`. | Quy đổi VND | [diễn giải] |
| `refund_amount` | BIGINT | **không** | - | Số tiền hoàn của dòng này, minor unit | KPI-DISP-01; RECON (dấu trừ) | [nguồn] |
| `refund_status` | ENUM `RefundStatus` | **không** | - | Trạng thái refund (enum `RefundStatus`). Chỉ `success` tính là sự kiện refund thành công. Xem danh sách giá trị của `RefundStatus` dưới bảng. | KPI-DISP-01; RECON | [nguồn] |
| `refund_arn` | VARCHAR(128) | có | - | Acquirer Reference Number của refund, nếu có | Khóa ghép đối soát - ứng viên | [diễn giải] |
| `created_at` | TIMESTAMP | **không** | - | Thời điểm tạo refund (UTC, xem §5.0) | Ngày quy về của refund (docs/02 §4.5) | [nguồn] |
| `modified_at` | TIMESTAMP | **không** | - | Thời điểm sửa gần nhất | Ngày refund thành công - ứng viên (chưa có cột riêng cho thời điểm chuyển sang `success`) | [diễn giải] |
| `attempt_id` | VARCHAR(64) | **không** | - | Attempt thanh toán thành công của refund, trỏ `payment_attempt.attempt_id` | Nối refund về attempt (card network, merchant_connector_id) | [nguồn] |
| `refund_reason` | VARCHAR(255) | có | `NULL::character varying` | Lý do refund do merchant nhập | KPI-DISP-01 xem theo lý do | [diễn giải] |
| `profile_id` | VARCHAR(64) | có | - | Profile | Chiều Profile | [diễn giải] |
| `merchant_connector_id` | VARCHAR(32) | có | - | Tài khoản connector, trỏ `merchant_connector_account` | Chiều Connector; loại trừ test | [diễn giải] |

#### Các cột còn lại (22 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `internal_reference_id` | VARCHAR(64) | **không** | - | Mã tham chiếu nội bộ của refund | - | [diễn giải] |
| `external_reference_id` | VARCHAR(64) | có | - | Mã tham chiếu ngoài do merchant đặt | - | [diễn giải] |
| `refund_type` | ENUM `RefundType` | **không** | - | Loại refund (enum `RefundType`: `instant_refund`, `regular_refund`, `retry_refund`). Xem danh sách giá trị của `RefundType` dưới bảng. | - | [nguồn] |
| `sent_to_gateway` | BOOLEAN | **không** | `false` | Đã gửi sang connector chưa. Mặc định `false` | - | [diễn giải] |
| `refund_error_message` | TEXT | có | - | Thông báo lỗi refund | - | [diễn giải] |
| `metadata` | JSON | có | - | JSON metadata do merchant gửi. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `description` | VARCHAR(255) | có | - | Mô tả refund | - | [diễn giải] |
| `refund_error_code` | TEXT | có | - | Mã lỗi refund | - | [diễn giải] |
| `updated_by` | VARCHAR(32) | **không** | `'postgres_only'::character varying` | Chuỗi chỉ cách lưu/ai cập nhật (mặc định `'postgres_only'`) | - | [diễn giải] |
| `charges` | JSONB | có | - | JSONB charge (split). Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `organization_id` | VARCHAR(32) | **không** | `'default_org'::character varying` | Tổ chức (mặc định `'default_org'`) | - | [diễn giải] |
| `connector_refund_data` | VARCHAR(512) | có | - | Dữ liệu refund phía connector, `VARCHAR(512)` | - | [diễn giải] |
| `connector_transaction_data` | VARCHAR(512) | có | - | Dữ liệu giao dịch phía connector, `VARCHAR(512)` | - | [diễn giải] |
| `split_refunds` | JSONB | có | - | JSONB refund chia. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `unified_code` | VARCHAR(255) | có | `NULL::character varying` | Mã lỗi thống nhất của refund | - | [diễn giải] |
| `unified_message` | VARCHAR(1024) | có | `NULL::character varying` | Thông báo lỗi thống nhất của refund | - | [diễn giải] |
| `processor_refund_data` | TEXT | có | - | Dữ liệu refund phía processor, `TEXT` | - | [diễn giải] |
| `processor_transaction_data` | TEXT | có | - | Dữ liệu giao dịch phía processor, `TEXT` | - | [diễn giải] |
| `issuer_error_code` | VARCHAR(64) | có | `NULL::character varying` | Mã lỗi từ issuer | - | [diễn giải] |
| `issuer_error_message` | TEXT | có | - | Thông báo lỗi từ issuer | - | [diễn giải] |
| `processor_merchant_id` | VARCHAR(64) | có | - | Merchant xử lý (mô hình platform) | - | [diễn giải] |
| `created_by` | VARCHAR(255) | có | - | Chuỗi chỉ nguồn tạo | - | [diễn giải] |

**Enum dùng trong bảng** (nhãn lấy từ migrations đã áp dụng **[nguồn]**; định nghĩa phía code ở `crates/common_enums/src/enums.rs`; không diễn giải thêm ý nghĩa):

- `RefundType`: `instant_refund`, `regular_refund`, `retry_refund`
- `RefundStatus`: `failure`, `manual_review`, `pending`, `success`, `transaction_failure`

### 5.5 `dispute`

- **Một dòng là:** Một vụ **khiếu nại / chargeback** trên một attempt đã thanh toán, tạo từ webhook của connector.
- **Khóa chính:** `dispute_id` **[nguồn: schema.rs]**.
- **Số cột:** 27 (bằng số cột của `dispute` trong `schema.rs`, đã đối chiếu tên từng cột).

#### Cột dùng cho KPI/luồng POC (16 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `dispute_id` | VARCHAR(64) | **không** | - | Mã dispute (khóa chính), do Hyperswitch sinh khi nhận webhook | Grain của KPI-DISP-02…05 | [nguồn] |
| `dispute_stage` | ENUM `DisputeStage` | **không** | - | Giai đoạn dispute (enum `DisputeStage`). `pre_dispute` không tính là chargeback (DISP-02). Xem danh sách giá trị của `DisputeStage` dưới bảng. | KPI-DISP-02; sự kiện chargeback (đối soát) | [nguồn] |
| `dispute_status` | ENUM `DisputeStatus` | **không** | - | Trạng thái dispute (enum `DisputeStatus`). Xem danh sách giá trị của `DisputeStatus` dưới bảng. | KPI-DISP-03/04/05 | [nguồn] |
| `attempt_id` | VARCHAR(64) | **không** | - | Attempt đã thanh toán, trỏ `payment_attempt.attempt_id` | Nối dispute về attempt (card network, connector) | [nguồn] |
| `merchant_id` | VARCHAR(255) | **không** | - | Merchant (`VARCHAR(255)`, dài hơn các bảng khác) | Chiều Merchant | [diễn giải] |
| `connector_dispute_id` | VARCHAR(255) | **không** | - | Mã dispute phía connector | Khóa ghép đối soát chargeback | [diễn giải] |
| `connector_reason_code` | VARCHAR(255) | có | - | Mã lý do dispute do connector trả | KPI-DISP-03/05 xem theo nhóm lý do | [diễn giải] |
| `challenge_required_by` | TIMESTAMP | có | - | Hạn phản hồi dispute (nullable) | KPI-DISP-04 | [diễn giải] |
| `connector_created_at` | TIMESTAMP | có | - | Thời điểm connector tạo dispute | Ngày mở dispute - ứng viên (DISP-02 "mở trong tháng") | [diễn giải] |
| `created_at` | TIMESTAMP | **không** | `(now())::timestamp without time zone` | Thời điểm tạo dòng dispute trong DB. Mặc định `now()` (kiểu `TIMESTAMP`, xem §5.0) | Ngày của sự kiện chargeback - ứng viên | [diễn giải] |
| `modified_at` | TIMESTAMP | **không** | `(now())::timestamp without time zone` | Thời điểm sửa gần nhất. Mặc định `now()` | Ngày dispute chuyển sang `dispute_lost`/`dispute_expired` - ứng viên (không có cột riêng) | [diễn giải] |
| `connector` | VARCHAR(255) | **không** | - | Tên connector. `NOT NULL` | Chiều Connector; khóa ghép đối soát | [diễn giải] |
| `profile_id` | VARCHAR(64) | có | - | Profile | Chiều Profile | [diễn giải] |
| `merchant_connector_id` | VARCHAR(32) | có | - | Tài khoản connector (`VARCHAR(32)`) | Chiều Connector | [nguồn] |
| `dispute_amount` | BIGINT | **không** | `0` | Số tiền dispute, **BIGINT minor unit**, mặc định `0`. Đây là cột dùng tính KPI | KPI-DISP-05; RECON (dấu trừ) | [nguồn] |
| `dispute_currency` | ENUM `Currency` | có | - | Tiền tệ của `dispute_amount` (enum `Currency`). Giá trị: xem `common_enums/src/enums.rs`. | Quy đổi VND | [diễn giải] |

#### Các cột còn lại (11 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `amount` | VARCHAR(255) | **không** | - | Số tiền dispute do connector trả, dạng **chuỗi** `VARCHAR(255)`. Không dùng để tính; dùng `dispute_amount` | - | [nguồn] |
| `currency` | VARCHAR(255) | **không** | - | Tiền tệ dạng **chuỗi** `VARCHAR(255)` do connector trả. Tiền tệ có kiểu enum nằm ở `dispute_currency` | - | [nguồn] |
| `payment_id` | VARCHAR(64) | **không** | - | Mã đơn | - | [diễn giải] |
| `connector_status` | VARCHAR(255) | **không** | - | Trạng thái dispute do connector trả, chuỗi thô | - | [nguồn] |
| `connector_reason` | VARCHAR(255) | có | - | Lý do dispute dạng text do connector trả | - | [diễn giải] |
| `connector_updated_at` | TIMESTAMP | có | - | Thời điểm connector cập nhật dispute | - | [diễn giải] |
| `evidence` | JSONB | **không** | `'{}'::jsonb` | JSONB bằng chứng phản bác. Mặc định `'{}'`. Cảnh báo: có thể chứa nội dung do merchant nhập, không đưa vào ví dụ công khai. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `organization_id` | VARCHAR(32) | **không** | `'default_org'::character varying` | Tổ chức (`NOT NULL`, mặc định `'default_org'`) | - | [diễn giải] |
| `processor_merchant_id` | VARCHAR(64) | có | - | Merchant xử lý (mô hình platform) | - | [diễn giải] |
| `created_by` | VARCHAR(255) | có | - | Chuỗi chỉ nguồn tạo | - | [diễn giải] |
| `additional_details` | JSONB | có | - | JSONB chi tiết bổ sung. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |

**Enum dùng trong bảng** (nhãn lấy từ migrations đã áp dụng **[nguồn]**; định nghĩa phía code ở `crates/common_enums/src/enums.rs`; không diễn giải thêm ý nghĩa):

- `DisputeStage`: `pre_dispute`, `dispute`, `pre_arbitration`, `arbitration`, `dispute_reversal`
- `DisputeStatus`: `dispute_opened`, `dispute_expired`, `dispute_accepted`, `dispute_cancelled`, `dispute_challenged`, `dispute_won`, `dispute_lost`

### 5.6 `gateway_status_map`

- **Một dòng là:** Một **quy tắc ánh xạ** mã lỗi của một connector sang quyết định xử lý và nhóm lỗi. Là bảng cấu hình, không phải giao dịch.
- **Khóa chính:** `(connector, flow, sub_flow, code, message)` **[nguồn: schema.rs]**.
- **Số cột:** 20 (bằng số cột của `gateway_status_map` trong `schema.rs`, đã đối chiếu tên từng cột).

#### Cột dùng cho KPI/luồng POC (10 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `connector` | VARCHAR(64) | **không** | - | Tên connector (một phần của khóa chính 5 cột) | Khớp `payment_attempt.connector` (PERF-04) | [nguồn] |
| `flow` | VARCHAR(64) | **không** | - | Luồng nghiệp vụ nơi lỗi xảy ra (chuỗi). Là một phần của khóa tra cứu GSM trong code (`perform_gsm_lookup`); chưa liệt kê đầy đủ giá trị | Khớp khi tra cứu | [nguồn] |
| `sub_flow` | VARCHAR(64) | **không** | - | Luồng con (chuỗi) | Khớp khi tra cứu | [nguồn] |
| `code` | VARCHAR(255) | **không** | - | Mã lỗi của connector, khớp với `payment_attempt.error_code` | PERF-04 | [nguồn] |
| `message` | VARCHAR(1024) | **không** | - | Thông báo lỗi của connector, khớp với `payment_attempt.error_message`. `VARCHAR(1024)` | PERF-04 | [nguồn] |
| `decision` | VARCHAR(64) | **không** | - | Quyết định xử lý. Enum Rust `GsmDecision` có hai giá trị `retry`, `do_default`, lưu `VARCHAR(64)` | PERF-04 (soft/hard, retry được hay không) | [nguồn] |
| `unified_code` | VARCHAR(255) | có | - | Mã lỗi thống nhất | PERF-04 (docs/02 nhắc `unified_code`) | [diễn giải] |
| `unified_message` | VARCHAR(1024) | có | - | Thông báo lỗi thống nhất | PERF-04 | [diễn giải] |
| `error_category` | VARCHAR(64) | có | - | Nhóm lỗi. Enum Rust `ErrorCategory` có 7 giá trị: `frm_decline`, `processor_downtime`, `processor_decline_unauthorized`, `issue_with_payment_method`, `processor_decline_incorrect_data`, `hard_decline`, `soft_decline` (`common_enums`), lưu `VARCHAR(64)`. Các nhóm này **không trùng** với 6 nhóm lỗi của docs/02 KPI-PERF-04, nên cần bảng ánh xạ riêng | PERF-04 (nhóm lỗi, soft/hard) | [nguồn] |
| `standardised_code` | VARCHAR(64) | có | - | Mã chuẩn hóa (enum Rust `StandardisedCode`, nhiều giá trị) | PERF-04 - ứng viên | [nguồn] |

#### Các cột còn lại (10 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `status` | VARCHAR(64) | **không** | - | Trạng thái gán cho attempt khi gặp lỗi này (chuỗi) | - | [diễn giải] |
| `router_error` | VARCHAR(64) | có | - | Lỗi nội bộ của router tương ứng | - | [diễn giải] |
| `created_at` | TIMESTAMP | **không** | `(now())::timestamp without time zone` | Thời điểm tạo dòng (mặc định `now()` kiểu `TIMESTAMP`) | - | [diễn giải] |
| `last_modified` | TIMESTAMP | **không** | `(now())::timestamp without time zone` | Thời điểm sửa gần nhất (mặc định `now()`) | - | [diễn giải] |
| `step_up_possible` | BOOLEAN | **không** | `false` | Có thể step-up (đẩy lên 3DS) sau lỗi này | - | [diễn giải] |
| `clear_pan_possible` | BOOLEAN | **không** | `false` | Có thể retry bằng PAN thật sau lỗi này | - | [diễn giải] |
| `feature_data` | JSONB | có | - | JSONB dữ liệu tính năng GSM. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `feature` | VARCHAR(64) | có | `NULL::character varying` | Tính năng GSM (enum Rust `GsmFeature` hiện chỉ có `retry`) | - | [nguồn] |
| `description` | VARCHAR(1024) | có | - | Mô tả lỗi | - | [diễn giải] |
| `user_guidance_message` | VARCHAR(1024) | có | - | Thông điệp hướng dẫn khách | - | [diễn giải] |

### 5.7 `merchant_connector_account`

- **Một dòng là:** Một **tài khoản connector** của merchant (kết nối merchant với một connector, kèm cấu hình và credential).
- **Khóa chính:** `merchant_connector_id` **[nguồn: schema.rs]**.
- **Số cột:** 29 (bằng số cột của `merchant_connector_account` trong `schema.rs`, đã đối chiếu tên từng cột).

#### Cột dùng cho KPI/luồng POC (8 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `merchant_id` | VARCHAR(64) | **không** | - | Merchant sở hữu tài khoản connector | Chiều Merchant | [diễn giải] |
| `connector_name` | VARCHAR(64) | **không** | - | Tên connector (chuỗi) | Chiều Connector | [nguồn] |
| `test_mode` | BOOLEAN | có | - | Chế độ test. Nullable | Loại trừ test (docs/02 §4.3) | [diễn giải] |
| `disabled` | BOOLEAN | có | - | Tài khoản bị tắt. Nullable | Lọc cấu hình đang hoạt động - ứng viên | [diễn giải] |
| `merchant_connector_id` | VARCHAR(128) | **không** | - | Mã tài khoản connector (khóa chính) | Nối từ `payment_attempt.merchant_connector_id` | [nguồn] |
| `connector_type` | ENUM `ConnectorType` | **không** | `'payment_processor'::"ConnectorType"` | Loại connector (enum `ConnectorType`; mặc định `payment_processor`). Xem danh sách giá trị của `ConnectorType` dưới bảng. | Lọc chỉ lấy `payment_processor` - ứng viên | [diễn giải] |
| `profile_id` | VARCHAR(64) | có | - | Profile, trỏ `business_profile.profile_id`. Nullable | Chiều Profile | [nguồn] |
| `status` | ENUM `ConnectorStatus` | **không** | `'inactive'::"ConnectorStatus"` | Trạng thái kết nối (enum `ConnectorStatus`: `active`, `inactive`; mặc định `inactive`). Xem danh sách giá trị của `ConnectorStatus` dưới bảng. | Lọc cấu hình đang hoạt động - ứng viên | [nguồn] |

#### Các cột còn lại (21 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `connector_account_details` | BYTEA | **không** | - | Thông tin kết nối connector (khóa API...), mã hóa `BYTEA`, `NOT NULL`. Cảnh báo: bí mật, tuyệt đối không dùng trong analytics hay ví dụ công khai | - | [nguồn] |
| `payment_methods_enabled` | JSON[] | có | - | Mảng JSON phương thức được bật. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `metadata` | JSONB | có | - | JSONB metadata. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `connector_label` | VARCHAR(255) | có | - | Nhãn connector | - | [diễn giải] |
| `business_country` | ENUM `CountryAlpha2` | có | - | Quốc gia kinh doanh (enum `CountryAlpha2`). Giá trị: xem `common_enums/src/enums.rs`. | - | [diễn giải] |
| `business_label` | VARCHAR(255) | có | - | Nhãn kinh doanh (legacy) | - | [diễn giải] |
| `business_sub_label` | VARCHAR(64) | có | - | Nhãn con (legacy) | - | [diễn giải] |
| `frm_configs` | JSONB | có | - | JSONB cấu hình FRM (cột cũ). Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `created_at` | TIMESTAMP | **không** | - | Thời điểm tạo | - | [diễn giải] |
| `modified_at` | TIMESTAMP | **không** | - | Thời điểm sửa gần nhất | - | [diễn giải] |
| `connector_webhook_details` | JSONB | có | - | JSONB cấu hình webhook của connector. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `frm_config` | JSONB[] | có | - | Mảng JSONB cấu hình FRM. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `applepay_verified_domains` | TEXT[] | có | - | Mảng text domain Apple Pay đã xác minh | - | [diễn giải] |
| `pm_auth_config` | JSONB | có | - | JSONB cấu hình xác thực phương thức thanh toán. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `additional_merchant_data` | BYTEA | có | - | Dữ liệu merchant bổ sung, mã hóa `BYTEA`. Cảnh báo: không dùng trong analytics hay ví dụ công khai | - | [diễn giải] |
| `connector_wallets_details` | BYTEA | có | - | Thông tin ví của connector, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `version` | ENUM `ApiVersion` | **không** | `'v1'::"ApiVersion"` | Phiên bản API (enum `ApiVersion`, mặc định `v1`) | - | [nguồn] |
| `id` | VARCHAR(64) | có | - | Cột `id` do migration thêm vào (tên gợi ý định danh kiểu v2, mục đích chưa xác minh), nullable. Không dùng | - | [diễn giải] |
| `connector_webhook_registration_details` | JSONB | có | - | JSONB chi tiết đăng ký webhook. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `apple_pay_certificates` | JSONB | có | - | JSONB chứng chỉ Apple Pay. Cảnh báo: bí mật. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `apple_pay_certificates_encrypted` | BYTEA | có | - | Chứng chỉ Apple Pay mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |

**Enum dùng trong bảng** (nhãn lấy từ migrations đã áp dụng **[nguồn]**; định nghĩa phía code ở `crates/common_enums/src/enums.rs`; không diễn giải thêm ý nghĩa):

- `ConnectorType`: `payment_processor`, `payment_vas`, `fin_operations`, `fiz_operations`, `networks`, `banking_entities`, `non_banking_finance`, `payout_processor`, `payment_method_auth`, `authentication_processor`, `tax_processor`, `vault_processor`, `billing_processor`, `surcharge_processor`
- `ConnectorStatus`: `active`, `inactive`

### 5.8 `merchant_account`

- **Một dòng là:** Một **merchant** trên nền tảng.
- **Khóa chính:** `merchant_id` **[nguồn: schema.rs]**.
- **Số cột:** 37 (bằng số cột của `merchant_account` trong `schema.rs`, đã đối chiếu tên từng cột).

#### Cột dùng cho KPI/luồng POC (4 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `merchant_id` | VARCHAR(64) | **không** | - | Mã merchant (khóa chính) | Chiều Merchant | [nguồn] |
| `merchant_name` | BYTEA | có | - | Tên merchant, mã hóa `BYTEA`. Cảnh báo: không dùng trong analytics hay ví dụ công khai (dữ liệu giả cần dùng tên hư cấu) | Hiển thị tên merchant - cần cơ chế giải mã hoặc bảng nhãn riêng | [diễn giải] |
| `metadata` | JSONB | có | - | JSONB metadata. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | Ứng viên đánh dấu "merchant test" (chưa xác minh) | [diễn giải] |
| `primary_business_details` | JSON | **không** | - | JSON ngành/quốc gia kinh doanh chính, `NOT NULL`. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | Ứng viên chiều "ngành hàng" (docs/02 §4.6, chưa xác minh) | [diễn giải] |

#### Các cột còn lại (33 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `return_url` | VARCHAR(255) | có | - | URL quay về mặc định | - | [diễn giải] |
| `enable_payment_response_hash` | BOOLEAN | **không** | `false` | Bật băm phản hồi thanh toán | - | [diễn giải] |
| `payment_response_hash_key` | VARCHAR(255) | có | `NULL::character varying` | Khóa băm phản hồi. Cảnh báo: bí mật | - | [diễn giải] |
| `redirect_to_merchant_with_http_post` | BOOLEAN | **không** | `false` | Chuyển hướng về merchant bằng HTTP POST | - | [diễn giải] |
| `merchant_details` | BYTEA | có | - | Chi tiết merchant, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `webhook_details` | JSON | có | - | JSON cấu hình webhook. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `sub_merchants_enabled` | BOOLEAN | có | `false` | Cờ cho phép sub-merchant | - | [diễn giải] |
| `parent_merchant_id` | VARCHAR(64) | có | - | Merchant cha | - | [diễn giải] |
| `publishable_key` | VARCHAR(128) | có | - | Khóa công khai (client) | - | [diễn giải] |
| `storage_scheme` | ENUM `MerchantStorageScheme` | **không** | `'postgres_only'::"MerchantStorageScheme"` | Cách lưu dữ liệu của merchant (enum `MerchantStorageScheme`: `postgres_only`, `redis_kv`). Xem danh sách giá trị của `MerchantStorageScheme` dưới bảng. | - | [nguồn] |
| `locker_id` | VARCHAR(64) | có | - | Mã locker | - | [diễn giải] |
| `routing_algorithm` | JSON | có | - | JSON thuật toán routing (cột cũ ở mức merchant). Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `intent_fulfillment_time` | BIGINT | có | - | Thời gian tối đa hoàn tất đơn, đơn vị chưa xác minh | - | [diễn giải] |
| `created_at` | TIMESTAMP | **không** | - | Thời điểm tạo | - | [diễn giải] |
| `modified_at` | TIMESTAMP | **không** | - | Thời điểm sửa gần nhất | - | [diễn giải] |
| `frm_routing_algorithm` | JSONB | có | - | JSONB routing FRM. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `payout_routing_algorithm` | JSONB | có | - | JSONB routing payout. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `organization_id` | VARCHAR(32) | **không** | - | Tổ chức chứa merchant, `NOT NULL` | - | [diễn giải] |
| `is_recon_enabled` | BOOLEAN | **không** | `false` | Cờ bật tính năng recon tích hợp sẵn của Hyperswitch. Không liên quan tới đối soát của dự án (docs/02 mục 6) | - | [diễn giải] |
| `default_profile` | VARCHAR(64) | có | - | Profile mặc định | - | [diễn giải] |
| `recon_status` | ENUM `ReconStatus` | **không** | `'not_requested'::"ReconStatus"` | Trạng thái recon (enum `ReconStatus`; mặc định `not_requested`). Xem danh sách giá trị của `ReconStatus` dưới bảng. | - | [nguồn] |
| `payment_link_config` | JSONB | có | - | JSONB cấu hình payment link. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `pm_collect_link_config` | JSONB | có | - | JSONB cấu hình link thu phương thức thanh toán. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `version` | ENUM `ApiVersion` | **không** | `'v1'::"ApiVersion"` | Phiên bản API (enum `ApiVersion`, mặc định `v1`) | - | [nguồn] |
| `is_platform_account` | BOOLEAN | **không** | `false` | Cờ merchant nền tảng | - | [diễn giải] |
| `id` | VARCHAR(64) | có | - | Cột `id` do migration thêm vào (tên gợi ý định danh kiểu v2, mục đích chưa xác minh), nullable. Không dùng | - | [diễn giải] |
| `product_type` | VARCHAR(64) | có | - | Loại sản phẩm (chuỗi) | - | [diễn giải] |
| `merchant_account_type` | VARCHAR(64) | có | - | Loại tài khoản merchant (chuỗi) | - | [diễn giải] |
| `network_tokenization_credentials` | BYTEA | có | - | Credential network tokenization, mã hóa `BYTEA`. Cảnh báo: bí mật | - | [diễn giải] |
| `fingerprint_secret` | VARCHAR(128) | có | - | Khóa bí mật dùng băm fingerprint. Cảnh báo: bí mật, không đưa vào analytics hay ví dụ công khai | - | [diễn giải] |
| `offer_engine_config` | BYTEA | có | - | Cấu hình offer engine, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `apple_pay_certificates` | JSONB | có | - | JSONB chứng chỉ Apple Pay. Cảnh báo: bí mật. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `apple_pay_certificates_encrypted` | BYTEA | có | - | Chứng chỉ Apple Pay mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |

**Enum dùng trong bảng** (nhãn lấy từ migrations đã áp dụng **[nguồn]**; định nghĩa phía code ở `crates/common_enums/src/enums.rs`; không diễn giải thêm ý nghĩa):

- `MerchantStorageScheme`: `postgres_only`, `redis_kv`
- `ReconStatus`: `requested`, `active`, `disabled`, `not_requested`

### 5.9 `business_profile`

- **Một dòng là:** Một **profile** của merchant (nhóm cấu hình routing, retry, 3DS, webhook...).
- **Khóa chính:** `profile_id` **[nguồn: schema.rs]**.
- **Số cột:** 68 (bằng số cột của `business_profile` trong `schema.rs`, đã đối chiếu tên từng cột).

#### Cột dùng cho KPI/luồng POC (15 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `profile_id` | VARCHAR(64) | **không** | - | Mã profile (khóa chính) | Chiều Profile; điểm nối từ `payment_intent.profile_id` | [nguồn] |
| `merchant_id` | VARCHAR(64) | **không** | - | Merchant sở hữu profile | Chiều Merchant | [nguồn] |
| `profile_name` | VARCHAR(64) | **không** | - | Tên profile | Hiển thị | [diễn giải] |
| `routing_algorithm` | JSON | có | - | JSON thuật toán routing của profile. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | Cấu hình routing (PERF-01 theo cách routing, DS-1) - ứng viên | [diễn giải] |
| `session_expiry` | BIGINT | có | - | Thời hạn phiên thanh toán (`BIGINT`, đơn vị chưa xác minh) | PERF-06 "bỏ ngang quá hạn phiên" - ứng viên | [diễn giải] |
| `authentication_connector_details` | JSONB | có | - | JSONB connector xác thực 3DS. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | PERF-06 - ứng viên | [diễn giải] |
| `dynamic_routing_algorithm` | JSON | có | - | JSON routing động. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | DS-1 - ứng viên | [diễn giải] |
| `is_auto_retries_enabled` | BOOLEAN | có | - | Bật auto-retry (retry tự động sang connector khác). Nullable | Cấu hình retry cho KPI-PERF-03 | [nguồn] |
| `max_auto_retries_enabled` | SMALLINT | có | - | Số lần auto-retry tối đa (`SMALLINT`). Hàm `get_retries` (`core/payments/retry.rs`) dùng giá trị truyền vào nếu có, rồi đến cấu hình mức merchant, cuối cùng mới đến cột này | Cấu hình retry cho KPI-PERF-03 | [nguồn] |
| `card_testing_guard_config` | JSONB | có | - | JSONB cấu hình chống dò thẻ. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | PERF-05 (dò thẻ) - ứng viên | [diễn giải] |
| `force_3ds_challenge` | BOOLEAN | có | `false` | Ép thử thách 3DS | PERF-06 - ứng viên | [diễn giải] |
| `three_ds_decision_rule_algorithm` | JSONB | có | - | JSONB luật quyết định 3DS. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | PERF-06 - ứng viên | [diễn giải] |
| `acquirer_config_map` | JSONB | có | - | JSONB cấu hình acquirer. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | Chiều acquirer - ứng viên | [diễn giải] |
| `merchant_category_code` | VARCHAR(16) | có | `NULL::character varying` | Mã MCC (`VARCHAR(16)`) | Ứng viên chiều "ngành hàng" (docs/02 §4.6, chưa xác minh) | [diễn giải] |
| `is_manual_retry_enabled` | BOOLEAN | có | - | Bật retry thủ công (do khách) | Phân biệt retry khách/tự động (PERF-03) - ứng viên | [diễn giải] |

#### Các cột còn lại (53 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `created_at` | TIMESTAMP | **không** | - | Thời điểm tạo | - | [diễn giải] |
| `modified_at` | TIMESTAMP | **không** | - | Thời điểm sửa gần nhất | - | [diễn giải] |
| `return_url` | TEXT | có | - | URL quay về mặc định | - | [diễn giải] |
| `enable_payment_response_hash` | BOOLEAN | **không** | `true` | Bật băm phản hồi | - | [diễn giải] |
| `payment_response_hash_key` | VARCHAR(255) | có | `NULL::character varying` | Khóa băm phản hồi. Cảnh báo: bí mật | - | [diễn giải] |
| `redirect_to_merchant_with_http_post` | BOOLEAN | **không** | `false` | Chuyển hướng bằng HTTP POST | - | [diễn giải] |
| `webhook_details` | JSON | có | - | JSON cấu hình webhook. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `metadata` | JSON | có | - | JSON metadata. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `intent_fulfillment_time` | BIGINT | có | - | Thời gian tối đa hoàn tất đơn | - | [diễn giải] |
| `frm_routing_algorithm` | JSONB | có | - | JSONB routing FRM. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `payout_routing_algorithm` | JSONB | có | - | JSONB routing payout. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `is_recon_enabled` | BOOLEAN | **không** | `false` | Cờ recon tích hợp của Hyperswitch (không liên quan đối soát của dự án) | - | [diễn giải] |
| `applepay_verified_domains` | TEXT[] | có | - | Mảng text domain Apple Pay | - | [diễn giải] |
| `payment_link_config` | JSONB | có | - | JSONB cấu hình payment link. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `payout_link_config` | JSONB | có | - | JSONB cấu hình payout link. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `is_extended_card_info_enabled` | BOOLEAN | có | `false` | Cờ thông tin thẻ mở rộng | - | [diễn giải] |
| `extended_card_info_config` | JSONB | có | - | JSONB cấu hình thông tin thẻ mở rộng. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `is_connector_agnostic_mit_enabled` | BOOLEAN | có | `false` | Cờ MIT không phụ thuộc connector | - | [diễn giải] |
| `use_billing_as_payment_method_billing` | BOOLEAN | có | `true` | Dùng billing của đơn làm billing phương thức | - | [diễn giải] |
| `collect_shipping_details_from_wallet_connector` | BOOLEAN | có | `false` | Thu địa chỉ giao hàng từ ví | - | [diễn giải] |
| `collect_billing_details_from_wallet_connector` | BOOLEAN | có | `false` | Thu địa chỉ billing từ ví | - | [diễn giải] |
| `outgoing_webhook_custom_http_headers` | BYTEA | có | - | Header webhook tùy chỉnh, mã hóa `BYTEA`. Cảnh báo: có thể chứa bí mật | - | [diễn giải] |
| `always_collect_billing_details_from_wallet_connector` | BOOLEAN | có | `false` | Luôn thu billing từ ví | - | [diễn giải] |
| `always_collect_shipping_details_from_wallet_connector` | BOOLEAN | có | `false` | Luôn thu giao hàng từ ví | - | [diễn giải] |
| `tax_connector_id` | VARCHAR(64) | có | - | Connector thuế | - | [diễn giải] |
| `is_tax_connector_enabled` | BOOLEAN | có | - | Bật connector thuế | - | [diễn giải] |
| `version` | ENUM `ApiVersion` | **không** | `'v1'::"ApiVersion"` | Phiên bản API (enum `ApiVersion`, mặc định `v1`) | - | [nguồn] |
| `is_network_tokenization_enabled` | BOOLEAN | **không** | `false` | Bật network tokenization | - | [diễn giải] |
| `always_request_extended_authorization` | BOOLEAN | có | - | Luôn yêu cầu extended authorization | - | [diễn giải] |
| `is_click_to_pay_enabled` | BOOLEAN | **không** | `false` | Bật Click to Pay | - | [diễn giải] |
| `authentication_product_ids` | JSONB | có | - | JSONB mã sản phẩm xác thực. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `card_testing_secret_key` | BYTEA | có | - | Khóa bí mật chống dò thẻ, mã hóa `BYTEA`. Cảnh báo: bí mật | - | [diễn giải] |
| `is_clear_pan_retries_enabled` | BOOLEAN | **không** | `false` | Bật retry bằng PAN thật | - | [diễn giải] |
| `is_debit_routing_enabled` | BOOLEAN | **không** | `false` | Bật debit routing | - | [diễn giải] |
| `merchant_business_country` | ENUM `CountryAlpha2` | có | - | Quốc gia kinh doanh của merchant (enum `CountryAlpha2`). Giá trị: xem `common_enums/src/enums.rs`. | - | [diễn giải] |
| `id` | VARCHAR(64) | có | - | Cột `id` do migration thêm vào (tên gợi ý định danh kiểu v2, mục đích chưa xác minh), nullable. Không dùng | - | [diễn giải] |
| `is_iframe_redirection_enabled` | BOOLEAN | có | - | Bật chuyển hướng trong iframe | - | [diễn giải] |
| `is_pre_network_tokenization_enabled` | BOOLEAN | có | - | Bật pre network tokenization | - | [diễn giải] |
| `merchant_country_code` | VARCHAR(32) | có | - | Mã quốc gia merchant (`VARCHAR(32)`) | - | [diễn giải] |
| `dispute_polling_interval` | INTEGER | có | - | Chu kỳ poll dispute (`INTEGER`) | - | [diễn giải] |
| `always_enable_overcapture` | BOOLEAN | có | - | Luôn bật overcapture | - | [diễn giải] |
| `billing_processor_id` | VARCHAR(64) | có | - | Connector billing | - | [diễn giải] |
| `is_external_vault_enabled` | BOOLEAN | có | - | Bật vault ngoài | - | [diễn giải] |
| `external_vault_connector_details` | JSONB | có | - | JSONB connector vault ngoài. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `is_l2_l3_enabled` | BOOLEAN | có | - | Bật dữ liệu L2/L3 | - | [diễn giải] |
| `network_tokenization_credentials` | BYTEA | có | - | Credential network tokenization, mã hóa `BYTEA`. Cảnh báo: bí mật | - | [diễn giải] |
| `payment_method_blocking` | JSONB | có | - | JSONB cấu hình chặn phương thức. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `default_fallback_routing` | JSONB | có | - | JSONB routing dự phòng mặc định. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `surcharge_connector_details` | JSONB | có | - | JSONB connector phụ phí. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `order_fulfillment_time` | BIGINT | có | - | Thời gian tối đa hoàn tất đơn (`BIGINT`) | - | [diễn giải] |
| `apple_pay_certificates` | JSONB | có | - | JSONB chứng chỉ Apple Pay. Cảnh báo: bí mật. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `apple_pay_certificates_encrypted` | BYTEA | có | - | Chứng chỉ Apple Pay mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `auto_fallback_capture_method` | VARCHAR(16) | có | - | Capture method dự phòng (chuỗi) | - | [diễn giải] |

### 5.10 `customers`

- **Một dòng là:** Một **khách** của một merchant.
- **Khóa chính:** `(customer_id, merchant_id)` **[nguồn: schema.rs]**.
- **Số cột:** 21 (bằng số cột của `customers` trong `schema.rs`, đã đối chiếu tên từng cột).

#### Cột dùng cho KPI/luồng POC (4 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `customer_id` | VARCHAR(64) | **không** | - | Mã khách do merchant đặt (một phần khóa chính) | DS-2 lịch sử khách; nối từ `payment_intent.customer_id` | [diễn giải] |
| `merchant_id` | VARCHAR(64) | **không** | - | Merchant (một phần khóa chính) | Chiều Merchant | [diễn giải] |
| `created_at` | TIMESTAMP | **không** | - | Thời điểm tạo khách | DS-2 (tuổi tài khoản khách) - ứng viên | [diễn giải] |
| `address_id` | VARCHAR(64) | có | - | Địa chỉ mặc định, trỏ `address.address_id` | DS-2 quốc gia khách - ứng viên | [diễn giải] |

#### Các cột còn lại (17 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `name` | BYTEA | có | - | Tên khách, mã hóa `BYTEA`. Cảnh báo: dữ liệu cá nhân, không dùng trong analytics hay ví dụ công khai | - | [diễn giải] |
| `email` | BYTEA | có | - | Email khách, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `phone` | BYTEA | có | - | Số điện thoại, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `phone_country_code` | VARCHAR(8) | có | - | Mã vùng điện thoại | - | [diễn giải] |
| `description` | VARCHAR(255) | có | - | Mô tả khách | - | [diễn giải] |
| `metadata` | JSON | có | - | JSON metadata. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `connector_customer` | JSONB | có | - | JSONB mã khách phía connector. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `modified_at` | TIMESTAMP | **không** | - | Thời điểm sửa gần nhất | - | [diễn giải] |
| `default_payment_method_id` | VARCHAR(64) | có | - | Phương thức thanh toán mặc định | - | [diễn giải] |
| `updated_by` | VARCHAR(64) | có | - | Chuỗi chỉ cách lưu/ai cập nhật | - | [diễn giải] |
| `version` | ENUM `ApiVersion` | **không** | `'v1'::"ApiVersion"` | Phiên bản API (enum `ApiVersion`, mặc định `v1`) | - | [nguồn] |
| `tax_registration_id` | BYTEA | có | - | Mã số thuế, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `created_by` | VARCHAR(255) | có | - | Chuỗi chỉ nguồn tạo | - | [diễn giải] |
| `last_modified_by` | VARCHAR(255) | có | - | Chuỗi chỉ nguồn sửa gần nhất | - | [diễn giải] |
| `document_details` | BYTEA | có | - | Chi tiết giấy tờ, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `id` | VARCHAR(64) | có | - | Cột `id` do migration thêm vào (tên gợi ý định danh kiểu v2, mục đích chưa xác minh), nullable. Không dùng | - | [diễn giải] |
| `preferred_connectors` | JSONB | có | - | JSONB connector ưu tiên. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |

### 5.11 `fraud_check`

- **Một dòng là:** Một lần **kiểm tra gian lận** (FRM) cho một attempt.
- **Khóa chính:** `frm_id` **[nguồn: schema.rs]**.
- **Số cột:** 20 (bằng số cột của `fraud_check` trong `schema.rs`, đã đối chiếu tên từng cột).

#### Cột dùng cho KPI/luồng POC (8 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `frm_id` | VARCHAR(64) | **không** | - | Mã một lần kiểm tra FRM (khóa chính) | DS-2 | [diễn giải] |
| `merchant_id` | VARCHAR(64) | **không** | - | Merchant | Chiều Merchant | [diễn giải] |
| `attempt_id` | VARCHAR(64) | **không** | - | Attempt được kiểm tra, trỏ `payment_attempt.attempt_id` | Nối nhãn/điểm về attempt (DS-2) | [nguồn] |
| `created_at` | TIMESTAMP | **không** | `now()` | Thời điểm tạo (mặc định `now()` kiểu `TIMESTAMP`) | DS-2 (thời điểm ra quyết định) | [diễn giải] |
| `frm_transaction_type` | ENUM `FraudCheckType` | **không** | - | Kiểm tra trước hay sau authorize (enum `FraudCheckType`: `pre_frm`, `post_frm`). Xem danh sách giá trị của `FraudCheckType` dưới bảng. | DS-2 | [nguồn] |
| `frm_status` | ENUM `FraudCheckStatus` | **không** | - | Kết quả kiểm tra (enum `FraudCheckStatus`). Xem danh sách giá trị của `FraudCheckStatus` dưới bảng. | DS-2; nhóm lỗi "FRM chặn" (PERF-04) | [nguồn] |
| `frm_score` | INTEGER | có | - | Điểm gian lận (`INTEGER`, nullable). Thang điểm phụ thuộc nhà cung cấp, chưa xác minh | DS-2 (ghi điểm vào đây) | [diễn giải] |
| `modified_at` | TIMESTAMP | **không** | `now()` | Thời điểm sửa gần nhất (mặc định `now()`) | DS-2 | [diễn giải] |

#### Các cột còn lại (12 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `payment_id` | VARCHAR(64) | có | - | Mã đơn. Nullable | - | [diễn giải] |
| `frm_name` | VARCHAR(255) | **không** | - | Tên nhà cung cấp FRM | - | [diễn giải] |
| `frm_transaction_id` | VARCHAR(255) | có | - | Mã giao dịch phía FRM | - | [diễn giải] |
| `frm_reason` | JSONB | có | - | JSONB lý do. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `frm_error` | VARCHAR(255) | có | - | Thông báo lỗi của FRM | - | [diễn giải] |
| `payment_details` | JSONB | có | - | JSONB chi tiết thanh toán gửi FRM. Cảnh báo: có thể chứa thông tin thẻ/khách. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `metadata` | JSONB | có | - | JSONB metadata. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `last_step` | VARCHAR(64) | **không** | `'processing'::character varying` | Bước hiện tại của quy trình FRM (`VARCHAR(64)`, mặc định `'processing'`). Enum Rust `FraudCheckLastStep`: `processing`, `checkout_or_sale`, `transaction_or_record_refund`, `fulfillment`, `po_frm` | - | [nguồn] |
| `payment_capture_method` | ENUM `CaptureMethod` | có | - | Cách capture của đơn lúc kiểm tra (enum `CaptureMethod`). Xem danh sách giá trị của `CaptureMethod` dưới bảng. | - | [diễn giải] |
| `processor_merchant_id` | VARCHAR(64) | có | - | Merchant xử lý (mô hình platform) | - | [diễn giải] |
| `created_by` | VARCHAR(255) | có | - | Chuỗi chỉ nguồn tạo | - | [diễn giải] |
| `payout_id` | VARCHAR(64) | có | - | Mã payout (ngoài phạm vi) | - | [diễn giải] |

**Enum dùng trong bảng** (nhãn lấy từ migrations đã áp dụng **[nguồn]**; định nghĩa phía code ở `crates/common_enums/src/enums.rs`; không diễn giải thêm ý nghĩa):

- `FraudCheckType`: `pre_frm`, `post_frm`
- `FraudCheckStatus`: `fraud`, `manual_review`, `pending`, `legit`, `transaction_failure`
- `CaptureMethod`: `automatic`, `manual`, `sequential_automatic`, `manual_multiple`, `scheduled`

### 5.12 `blocklist`

- **Một dòng là:** Một mục **chặn** theo fingerprint hoặc BIN của một merchant.
- **Khóa chính:** `(merchant_id, fingerprint_id)` **[nguồn: schema.rs]**.
- **Số cột:** 8 (bằng số cột của `blocklist` trong `schema.rs`, đã đối chiếu tên từng cột).

#### Cột dùng cho KPI/luồng POC (4 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `merchant_id` | VARCHAR(64) | **không** | - | Merchant (một phần khóa chính) | Chiều Merchant | [diễn giải] |
| `fingerprint_id` | VARCHAR(64) | **không** | - | Mã fingerprint bị chặn (một phần khóa chính). Cầu nối giá trị với `payment_attempt.fingerprint_id` / `payment_intent.fingerprint_id` | DS-2 chặn qua blocklist; PERF-04 nhóm "PSP chặn" | [nguồn] |
| `data_kind` | ENUM `BlocklistDataKind` | **không** | - | Loại dữ liệu bị chặn (enum `BlocklistDataKind`). Xem danh sách giá trị của `BlocklistDataKind` dưới bảng. | DS-2 (chặn theo BIN) | [nguồn] |
| `created_at` | TIMESTAMP | **không** | - | Thời điểm thêm vào blocklist | DS-2 | [diễn giải] |

#### Các cột còn lại (4 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `metadata` | JSONB | có | - | JSONB metadata. Cấu trúc JSON chưa xác minh, không giả định mọi dòng cùng shape. | - | [diễn giải] |
| `processor_merchant_id` | VARCHAR(64) | có | - | Merchant xử lý (mô hình platform) | - | [diễn giải] |
| `created_by` | VARCHAR(255) | có | - | Chuỗi chỉ nguồn tạo | - | [diễn giải] |
| `profile_id` | VARCHAR(64) | có | - | Profile | - | [diễn giải] |

**Enum dùng trong bảng** (nhãn lấy từ migrations đã áp dụng **[nguồn]**; định nghĩa phía code ở `crates/common_enums/src/enums.rs`; không diễn giải thêm ý nghĩa):

- `BlocklistDataKind`: `payment_method`, `card_bin`, `extended_card_bin`, `generic_card_bin`

### 5.13 `address`

- **Một dòng là:** Một **địa chỉ** billing/shipping, gắn với đơn hoặc khách.
- **Khóa chính:** `address_id` **[nguồn: schema.rs]**.
- **Số cột:** 20 (bằng số cột của `address` trong `schema.rs`, đã đối chiếu tên từng cột).

#### Cột dùng cho KPI/luồng POC (2 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `address_id` | VARCHAR(64) | **không** | - | Mã địa chỉ (khóa chính) | Nối từ `payment_intent.billing_address_id` / `shipping_address_id` | [diễn giải] |
| `country` | ENUM `CountryAlpha2` | có | - | Quốc gia (enum `CountryAlpha2`). Giá trị: xem `common_enums/src/enums.rs`. | DS-2 "quốc gia thẻ so với quốc gia khách" | [diễn giải] |

#### Các cột còn lại (18 cột)

| Tên cột | Kiểu PostgreSQL | Null? | Default | Ý nghĩa | Dùng cho | Nhãn |
|---|---|---|---|---|---|---|
| `city` | VARCHAR(128) | có | - | Thành phố (không mã hóa) | - | [diễn giải] |
| `line1` | BYTEA | có | - | Dòng địa chỉ 1, mã hóa `BYTEA`. Cảnh báo: dữ liệu cá nhân, không dùng trong analytics hay ví dụ công khai | - | [diễn giải] |
| `line2` | BYTEA | có | - | Dòng địa chỉ 2, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `line3` | BYTEA | có | - | Dòng địa chỉ 3, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `state` | BYTEA | có | - | Tỉnh/bang, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `zip` | BYTEA | có | - | Mã bưu chính, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `first_name` | BYTEA | có | - | Tên, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `last_name` | BYTEA | có | - | Họ, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `phone_number` | BYTEA | có | - | Số điện thoại, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `country_code` | VARCHAR(8) | có | - | Mã vùng điện thoại | - | [diễn giải] |
| `created_at` | TIMESTAMP | **không** | - | Thời điểm tạo | - | [diễn giải] |
| `modified_at` | TIMESTAMP | **không** | - | Thời điểm sửa gần nhất | - | [diễn giải] |
| `customer_id` | VARCHAR(64) | có | - | Khách sở hữu địa chỉ | - | [diễn giải] |
| `merchant_id` | VARCHAR(64) | **không** | - | Merchant | - | [diễn giải] |
| `payment_id` | VARCHAR(64) | có | - | Đơn liên quan | - | [diễn giải] |
| `updated_by` | VARCHAR(32) | **không** | `'postgres_only'::character varying` | Chuỗi chỉ cách lưu/ai cập nhật (mặc định `'postgres_only'`) | - | [diễn giải] |
| `email` | BYTEA | có | - | Email, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |
| `origin_zip` | BYTEA | có | - | Mã bưu chính gốc, mã hóa `BYTEA`. Cảnh báo như trên | - | [diễn giải] |

---

## 6. Ánh xạ KPI và luồng sang nguồn dữ liệu

Mục này nối từng KPI/luồng của docs/02 với các cột ở §5. **Không** định nghĩa lại công thức (công thức thuộc docs/02). Với mỗi KPI có ba cột: **đọc trực tiếp** (cột có sẵn trong OLTP), **phải suy ra / biến đổi** (không có cột sẵn, cần tính hoặc join), **thiếu trong OLTP** (phải lấy từ nguồn 2 = file settlement, nguồn 3 = biểu phí/tỷ giá/cam kết T+n, hoặc từ quyết định thiết kế dữ liệu giả ở docs/05).

Ký hiệu: `bảng.cột`. "(ứng viên)" nghĩa là cột có vẻ phù hợp nhưng chưa xác minh trong code; cần chốt khi viết docs/05.

### 6.1 Các thao tác dùng chung cho mọi KPI

| Việc | Đọc trực tiếp | Phải suy ra | Thiếu / lưu ý |
|---|---|---|---|
| Loại connector test (docs/02 §4.3) | `payment_attempt.merchant_connector_id` -> `merchant_connector_account.test_mode` | Join theo ID (`merchant_connector_id`). `test_mode` nullable: cách xử lý `NULL` chưa xác minh | `payment_attempt.merchant_connector_id` cũng nullable; attempt không có giá trị này không xác định được test hay không |
| Loại merchant test (docs/02 §4.3) | - | - | **Không tìm thấy cột cờ "merchant test"** trong `merchant_account`. Ứng viên: `merchant_account.metadata` (JSONB, chưa xác minh). Docs/05 cần chốt cách đánh dấu |
| Ngày quy về giờ VN | `payment_attempt.created_at`, `payment_intent.created_at`, `captures.created_at`, `refund.created_at`, `dispute.created_at` / `connector_created_at` (đều UTC, `TIMESTAMP`) | Cộng 7 giờ rồi cắt ngày | - |
| Quy VND | `*.currency`, số tiền minor unit | Số tiền theo `Currency` (VND không nhân/chia thêm; USD chia 100 rồi nhân tỷ giá) | Tỷ giá theo ngày: nguồn 3 |
| Chiều Merchant / Profile | `merchant_id`, `profile_id` trên các bảng giao dịch | Join `merchant_account`, `business_profile` | Tên merchant nằm trong `merchant_account.merchant_name` (`BYTEA` mã hóa): cần bảng nhãn riêng cho dữ liệu giả |
| Chiều "ngành hàng" | - | - | Ứng viên: `business_profile.merchant_category_code`, `merchant_account.primary_business_details` (JSON). Docs/02 §4.6 nói ngành hàng là thuộc tính ta gán khi sinh dữ liệu: cần chốt cột nào chứa |
| Chiều Connector | `payment_attempt.connector` (chuỗi), `payment_attempt.merchant_connector_id` | Join `merchant_connector_account.connector_name` | Hai cột có thể không khớp nhau: script sinh dữ liệu phải giữ nhất quán |
| Chiều thẻ (BIN, issuer, quốc gia phát hành, debit/credit) | `payment_attempt.payment_method_data` (JSONB) | Trích khóa trong nhánh thẻ của `AdditionalPaymentData`: `card_isin`, `card_issuer`, `card_issuing_country`, `card_type`, `card_network` | Không giả định mọi dòng có đủ khóa (mục 5.0) |

### 6.2 Bài toán 1: Hiệu suất thanh toán

| KPI | Đọc trực tiếp | Phải suy ra | Thiếu / lưu ý |
|---|---|---|---|
| **KPI-PERF-01** auth rate theo attempt | `payment_attempt.status`, `amount`, `currency`, `created_at`, `connector`, `merchant_id`, `authentication_type`, `card_network`, `routing_approach`, `payment_method`, `payment_method_type` | Gán nhóm Approved/Declined/Blocked từ `status` (docs/02 §4.4); loại `router_declined` khỏi mẫu số; giờ trong ngày (VN); khoảng số tiền; BIN/issuer/quốc gia từ `payment_method_data` | Tổng giá trị đa tiền tệ cần tỷ giá (nguồn 3). "Thiết bị/kênh" chưa có cột chắc chắn (ứng viên: `browser_info`, `client_source`, `payment_intent.payment_channel`) |
| **KPI-PERF-02** conversion theo đơn | `payment_intent.created_at`, `merchant_id`; `payment_attempt.payment_id`, `merchant_id`, `status` | Đơn "đã thử" = có attempt đã gửi connector; đơn "thành công" = có attempt Approved; không dùng `payment_intent.status` | Chiều "card network"/"phương thức" ở mức đơn: lấy từ attempt nào (đầu, cuối hay thành công) là quy tắc cần chốt (OQ-04-12) |
| **KPI-PERF-03** doanh thu cứu được | `payment_attempt.created_at`, `status`, `connector`, `retry_type`; `payment_intent.amount`, `currency` | Attempt đầu tiên đã gửi connector = `created_at` sớm nhất; đơn được cứu; cặp connector `A -> B`; nhóm lỗi của attempt đầu (qua §6.2 PERF-04) | `retry_type` có hai giá trị trong enum Rust (`manual_retry`, `auto_retry`) và nullable; tỷ lệ dòng `NULL` do generator quyết định. Cấu hình retry: `business_profile.is_auto_retries_enabled`, `max_auto_retries_enabled` |
| **KPI-PERF-04** nguyên nhân thất bại | `payment_attempt.error_code`, `error_message`, `unified_code`, `unified_message`, `error_details`, `status`; `gateway_status_map.connector`, `code`, `message`, `error_category`, `decision` | Join `payment_attempt` với `gateway_status_map` **theo giá trị** (`connector` + `error_code`/`error_message`, và `flow`/`sub_flow` cần chốt); ánh xạ `error_category` (7 giá trị) sang 6 nhóm lỗi của docs/02; soft/hard từ `decision`/`error_category` **[diễn giải]**; "PSP chặn" = `status = router_declined`; "FRM chặn" từ `fraud_check.frm_status` (ứng viên) | `gateway_status_map` là **bảng cấu hình**: dữ liệu giả phải tự dựng các dòng này. Bảng ánh xạ `error_category` -> nhóm docs/02 chưa tồn tại (cần viết ở docs/05). Mã không join được vào "Chưa phân loại" |
| **KPI-PERF-05** số lần thử trung bình | `payment_attempt.payment_id`, `merchant_id`, `status`; `payment_intent.attempt_count` | Đếm attempt đã gửi connector theo đơn; phân bố 1/2/3/>=4 | `payment_intent.attempt_count` đếm mọi attempt (kể cả chưa gửi), không dùng thay thế phép đếm; chỉ dùng đối chiếu |
| **KPI-PERF-06** rớt ở bước 3DS | `payment_attempt.authentication_type`, `status` (`authentication_failed`, `authentication_pending`), `created_at`, `modified_at`, `merchant_id` | "Bỏ ngang" = kẹt ở `authentication_pending` quá hạn phiên; issuer từ `payment_method_data` | Hạn phiên: ứng viên `payment_intent.session_expiry`, `business_profile.session_expiry` (đơn vị chưa xác minh), hoặc ngưỡng cấu hình (OQ-04-13). Không có cột "thời điểm vào trạng thái" riêng, `modified_at` là ứng viên |

### 6.3 Bài toán 2: Đối soát

OLTP chỉ cung cấp **nửa nội bộ** (sự kiện tiền của PSP). Nửa còn lại (dòng settlement của acquirer, ngày quyết toán, gross/phí/net) **không có trong OLTP** và đến từ nguồn 2.

| Sự kiện tiền nội bộ | Đọc trực tiếp | Phải suy ra | Thiếu / lưu ý |
|---|---|---|---|
| Capture (nhiều lần) | `captures.capture_id`, `connector`, `connector_capture_id`, `amount`, `currency`, `status`, `created_at`, `authorized_attempt_id` | Lấy dòng `status = charged`; nối attempt để có `connector_transaction_id` và `card_network` | Nguồn loại trừ với dòng dưới: đơn có dòng `captures` thì lấy từ `captures`, **không** cộng thêm attempt `charged` cha (tránh đếm đôi) |
| Capture (một lần, không có dòng `captures`) | `payment_attempt.connector`, `connector_transaction_id`, `amount`, `currency`, `status = charged`; `payment_intent.amount_captured` | Số tiền capture của attempt: dùng `amount` hay `amount_to_capture` hay `payment_intent.amount_captured` cần chốt (chưa xác minh) | **Không có cột "thời điểm capture"** cho attempt. Ứng viên `payment_attempt.modified_at` (chưa xác minh). Chỉ áp cho đơn **không** có dòng `captures` (loại trừ với dòng trên). Nhãn `partial_charged` / `partial_charged_and_chargeable` không nằm trong "`charged`", nên "GMV khi `charged`" chưa đầy đủ: xem OQ-04-15 |
| Refund thành công | `refund.refund_status = success`, `connector`, `connector_refund_id`, `connector_transaction_id`, `refund_amount`, `currency`, `created_at`, `refund_arn` | Ngày refund thành công | Không có cột riêng cho thời điểm chuyển sang `success`; ứng viên `refund.modified_at` |
| Chargeback | `dispute.dispute_stage`, `dispute_status`, `connector`, `connector_dispute_id`, `dispute_amount`, `dispute_currency`, `connector_created_at`, `created_at` | Chỉ lấy giai đoạn `dispute` trở đi (không `pre_dispute`); dấu trừ. `DisputeStage` còn có `dispute_reversal` (ý nghĩa chưa xác minh), nên "trở đi" chưa rõ có gồm giá trị này không (OQ-04-09) | Ngày sự kiện: `connector_created_at` (ngày connector mở) hay `created_at` (ngày ghi DB) cần chốt (OQ-04-11). Stage ghi đè tại chỗ nên không khôi phục được ngày mở chargeback/lịch sử leo thang nếu không có CDC (OQ-04-10) |

| KPI | Từ OLTP | Phải suy ra | Thiếu trong OLTP |
|---|---|---|---|
| **KPI-RECON-01** tỷ lệ khớp | Các sự kiện tiền ở bảng trên (mẫu số: sự kiện đã đến hạn) | Trạng thái `matched`/`pending`/... sau khi ghép với settlement; ngày đến hạn = ngày sự kiện + T+n | Dòng settlement (nguồn 2); T+n cam kết từng connector (nguồn 3) |
| **KPI-RECON-02** số tiền chưa khớp | Số tiền và tiền tệ của sự kiện nội bộ | Quy VND; phần chênh, phần thừa | Dòng settlement (nguồn 2); tỷ giá (nguồn 3) |
| **KPI-RECON-03** tuổi khoản lệch | Ngày sự kiện | Ngày đến hạn; tuổi theo ngày báo cáo | T+n (nguồn 3); trạng thái lệch từ đối soát |
| **KPI-RECON-04** lệch theo loại | Khóa ghép: `connector` + mã (`connector_transaction_id`, `connector_refund_id`, `connector_capture_id`, `connector_dispute_id`) + loại sự kiện | Phân loại `missing_in_file`, `missing_internal`, lệch số tiền/phí/tỷ giá, `duplicate` | Toàn bộ phía file settlement (nguồn 2) |
| **KPI-RECON-05** thời gian quyết toán | Ngày sự kiện | Ngày quyết toán trừ ngày sự kiện; p90; tỷ lệ trễ | Ngày quyết toán trong file (nguồn 2); T+n (nguồn 3); theo `card_network` thì nối thêm attempt |

### 6.4 Bài toán 3: Phí và lợi nhuận

OLTP chỉ cung cấp **GMV, số tiền và các chiều**. Phí không có cột nào trong 13 bảng này (khác với `payment_attempt.surcharge_amount`, `tax_amount` là phụ phí/thuế của khách, **không phải** phí PSP/connector).

| KPI | Từ OLTP | Phải suy ra | Thiếu trong OLTP |
|---|---|---|---|
| **KPI-FEE-01** doanh thu phí (MDR) | Số tiền capture (như §6.3), `merchant_id`, `card_network`, `currency`, ngày capture; `dispute` cho phí chargeback (đếm vụ) | Số tiền x MDR% + phí cố định; chọn biểu phí có hiệu lực tại ngày capture | Biểu phí merchant (nguồn 3); phí chargeback thu merchant (nguồn 3) |
| **KPI-FEE-02** chi phí trả connector | `connector`, `card_network`, `payment_method_data.card_type` (debit/credit), số tiền | Ước tính theo biểu phí khi chưa có settlement | Phí thực tế trong file (nguồn 2); biểu phí connector IC++/blended (nguồn 3) |
| **KPI-FEE-03** biên lợi nhuận | GMV (số tiền capture), các chiều | FEE-01 trừ FEE-02 trừ phí phát sinh; chia GMV | Cả hai nguồn 2 và 3 |
| **KPI-FEE-04** chênh phí so với hợp đồng | Sự kiện nội bộ để nối | Phí thực tế trừ phí kỳ vọng | Phí thực tế (nguồn 2); biểu phí hợp đồng (nguồn 3) |

### 6.5 Bài toán 4: Refund và khiếu nại

| KPI | Đọc trực tiếp | Phải suy ra | Thiếu / lưu ý |
|---|---|---|---|
| **KPI-DISP-01** tỷ lệ refund | `refund.refund_status`, `refund_amount`, `currency`, `created_at`, `merchant_id`, `refund_reason`; GMV từ §6.3 | Tổng refund `success` theo ngày refund chia GMV cùng kỳ | Ngày refund thành công không có cột riêng (xem §6.3). "Ngành hàng": xem §6.1 |
| **KPI-DISP-02** chargeback so với ngưỡng | `dispute.dispute_stage`, `merchant_id`, `connector_created_at` (ứng viên cho ngày mở, OQ-04-11); qua `dispute.attempt_id` -> `payment_attempt.card_network` | Đếm vụ từ giai đoạn `dispute` mở trong tháng (ngày mở và phạm vi `dispute_reversal`: OQ-04-09, 10, 11); mẫu số = attempt thẻ capture thành công cùng tháng (`payment_method`/`payment_method_type` và `status`) | Ngưỡng 0,65%/0,9% là tham số cấu hình (docs/02), không nằm trong OLTP |
| **KPI-DISP-03** tỷ lệ thắng dispute | `dispute.dispute_status`, `connector_reason_code`, `merchant_id`, `connector` | `dispute_won` / (`dispute_won` + `dispute_lost`); tỷ lệ `dispute_accepted` | Nhóm lý do: `connector_reason_code` là mã của connector, cần bảng gom nhóm riêng |
| **KPI-DISP-04** dispute sắp quá hạn | `dispute.dispute_status`, `challenge_required_by` | Lọc `dispute_opened` có hạn trong 3 ngày tới; đếm `dispute_expired` trong kỳ | Ngày một vụ chuyển `dispute_expired`: ứng viên `dispute.modified_at` |
| **KPI-DISP-05** tiền mất do dispute | `dispute.dispute_amount`, `dispute_currency`, `dispute_status`, `merchant_id`, `connector_reason_code` | Tổng `dispute_amount` của `dispute_lost`, `dispute_accepted`, `dispute_expired`; quy VND | Phí chargeback thực tế: file settlement (nguồn 2); tỷ giá (nguồn 3) |

### 6.6 Bài toán DS (giai đoạn sau)

Mục này chỉ nêu cột đầu vào có sẵn; không thiết kế mô hình.

| Bài toán | Đọc trực tiếp | Phải suy ra | Thiếu / lưu ý |
|---|---|---|---|
| **DS-1** smart routing | `payment_attempt.connector`, `status`, `amount`, `currency`, `created_at`, `card_network`, `payment_method_data`, `routing_approach`, `merchant_id` | Nhãn (Approved/Declined); tỷ lệ thành công gần đây của connector | Trạng thái "như tại thời điểm ra quyết định": 13 bảng chỉ giữ trạng thái hiện tại, không có bảng/cột lịch sử **[nguồn: không thấy trong schema của 13 bảng]**; cần CDC hoặc snapshot (docs/02 §10.2) |
| **DS-2** gian lận | `payment_attempt.fingerprint_id`, `payment_method_data`, `amount`, `created_at`; `payment_intent.customer_id`, `billing_address_id`; `customers`; `address.country`; `fraud_check.frm_score`, `frm_status`, `attempt_id`; `blocklist.fingerprint_id`, `data_kind`; `dispute.connector_reason_code`, `attempt_id` (nhãn đến muộn) | Quốc gia thẻ (`card_issuing_country`) so với `address.country`; số lần thử gần đây theo fingerprint; nhãn gian lận từ lý do dispute; đủ thời gian để có nhãn | Mã lý do nào là "gian lận" phụ thuộc connector: cần bảng ánh xạ ở docs/05. Các cột tên/email/điện thoại/địa chỉ chi tiết đều mã hóa, không dùng |
| **DS-3** bất thường | Như PERF-01 theo connector x network x giờ | Chuỗi giờ của tỷ lệ thành công | - |

### 6.7 Tổng hợp: điều OLTP không có

- **Settlement (nguồn 2):** dòng settlement, ngày quyết toán, gross/phí/net, phí chargeback thực tế. Không có bảng nào trong Hyperswitch tương ứng.
- **Biểu phí, tỷ giá, cam kết T+n (nguồn 3):** biểu phí merchant (MDR), biểu phí connector, tỷ giá theo ngày, số ngày quyết toán cam kết.
- **Câu hỏi mở cho docs/02 / docs/05** (không phải dữ liệu ngoài, nhưng OLTP không có sẵn câu trả lời; tài liệu này chỉ nêu, **không** chốt). Mỗi mục có ID ổn định `OQ-04-NN` để tài liệu khác trích dẫn:
  - **OQ-04-01.** Cách đánh dấu "merchant test" (§6.1).
  - **OQ-04-02.** Cột chứa "ngành hàng" của merchant (§6.1).
  - **OQ-04-03.** Thời điểm capture của attempt khi không có dòng `captures`; thời điểm refund `success`; thời điểm dispute chuyển trạng thái (§6.3, §6.5).
  - **OQ-04-04.** Số tiền capture của attempt: `amount`, `amount_to_capture` hay `payment_intent.amount_captured` (§6.3).
  - **OQ-04-05.** Bảng ánh xạ `gateway_status_map.error_category` (7 giá trị) sang 6 nhóm lỗi của docs/02, và giá trị `flow`/`sub_flow` dùng khi join (§6.2).
  - **OQ-04-06.** Bảng gom nhóm `dispute.connector_reason_code`, gồm mã nào là "gian lận" cho DS-2 (§6.5, §6.6).
  - **OQ-04-07.** Cách xử lý `NULL` của `payment_attempt.retry_type`, `merchant_connector_account.test_mode`, và attempt không có `merchant_connector_id` (không xác định được test hay không) (§6.1, §6.2).
  - **OQ-04-08.** `AttemptStatus` có 29 nhãn, docs/02 §4.4 chỉ xếp nhóm 27; `expired` và `capture_review` chưa có nhóm (§5.2). Cần docs/02 quyết định (hoặc ghi rõ "ngoài phạm vi").
  - **OQ-04-09.** `DisputeStage` có `dispute_reversal`; "giai đoạn `dispute` trở đi" của docs/02 chưa nói có gồm giá trị này không, và ý nghĩa của nó chưa xác minh (§6.3, §6.5).
  - **OQ-04-10.** `dispute_stage` bị ghi đè tại chỗ (chỉ trạng thái hiện tại): lịch sử leo thang và ngày mở chargeback không khôi phục được nếu không có CDC/snapshot. Cần docs/02 và docs/05 quyết định cách chấp nhận hoặc cách sinh dữ liệu (§6.3, §6.5).
  - **OQ-04-11.** Ngày sự kiện của dispute: `connector_created_at` (ngày connector mở) hay `created_at` (ngày ghi DB); đang là ứng viên ở DISP-02 và đối soát (§6.1, §6.3, §6.5).
  - **OQ-04-12.** Chiều ở mức đơn (card network, phương thức) lấy từ attempt nào: đầu, cuối hay thành công (§6.2, PERF-02).
  - **OQ-04-13.** Nguồn và đơn vị của "hạn phiên" cho PERF-06: `payment_intent.session_expiry`, `business_profile.session_expiry` hay ngưỡng cấu hình (§6.2).
  - **OQ-04-14.** Ánh xạ nhóm lỗi "FRM chặn" từ `fraud_check.frm_status` và cách phân soft/hard từ `decision`/`error_category` (§6.2); `fraud_check` và `blocklist` chưa phục vụ KPI POC nào.
  - **OQ-04-15.** "GMV khi `charged`" bỏ sót attempt `partial_charged` và `partial_charged_and_chargeable` (và có thể `partially_authorized`): có tính vào GMV không, tính bao nhiêu (§5.2, §6.3).
  - **OQ-04-16.** Chiều "thiết bị/kênh" chưa có cột chắc chắn (ứng viên `browser_info`, `client_source`, `payment_intent.payment_channel`) (§6.2).

---

## 7. Nguồn tham khảo

Mọi liên kết dưới đây trỏ tới **commit cố định** `1592793d526a62dc08e70f4480ea16eed1728301` (2026-10-08) của repo Hyperswitch (Apache 2.0), nên không đổi khi nhánh chính của họ thay đổi. Dự án chỉ trích dẫn đường dẫn và commit, không copy code (xem CLAUDE.md).

| Nguồn | Liên kết | Dùng để xác minh |
|---|---|---|
| Schema Diesel v1 | [`crates/diesel_models/src/schema.rs`](https://github.com/juspay/hyperswitch/blob/1592793d526a62dc08e70f4480ea16eed1728301/crates/diesel_models/src/schema.rs) | Tên bảng, tên cột, khóa chính, số cột (§2, §5) |
| Migrations v1 | [`migrations/`](https://github.com/juspay/hyperswitch/tree/1592793d526a62dc08e70f4480ea16eed1728301/migrations) | Kiểu PostgreSQL, null?, default, nhãn enum (§5). Tổng 540 thư mục, mỗi thư mục có `up.sql` |
| Enum | [`crates/common_enums/src/enums.rs`](https://github.com/juspay/hyperswitch/blob/1592793d526a62dc08e70f4480ea16eed1728301/crates/common_enums/src/enums.rs) | Nhãn trạng thái, `RetryType`, `Currency::is_zero_decimal_currency` (§4, §5) |
| Hàm thời gian | [`crates/common_utils/src/lib.rs`](https://github.com/juspay/hyperswitch/blob/1592793d526a62dc08e70f4480ea16eed1728301/crates/common_utils/src/lib.rs) | `date_time::now()` ghi UTC (§5.0) |
| Model lưu trữ | [`crates/diesel_models/src/`](https://github.com/juspay/hyperswitch/tree/1592793d526a62dc08e70f4480ea16eed1728301/crates/diesel_models/src) | Kiểu Rust của cột, cột mã hóa (§5) |
| Luồng thanh toán | [`crates/router/src/core/payments/`](https://github.com/juspay/hyperswitch/tree/1592793d526a62dc08e70f4480ea16eed1728301/crates/router/src/core/payments) | `retry.rs`, `helpers.rs`, `operations/payment_create.rs`, `operations/payment_capture.rs` (§4) |
| Refund, webhook | [`core/refunds.rs`](https://github.com/juspay/hyperswitch/blob/1592793d526a62dc08e70f4480ea16eed1728301/crates/router/src/core/refunds.rs), [`core/webhooks/incoming.rs`](https://github.com/juspay/hyperswitch/blob/1592793d526a62dc08e70f4480ea16eed1728301/crates/router/src/core/webhooks/incoming.rs) | Tạo refund, tạo dispute (§4.1) |
| Định dạng ID | [`crates/common_utils/src/id_type/payment.rs`](https://github.com/juspay/hyperswitch/blob/1592793d526a62dc08e70f4480ea16eed1728301/crates/common_utils/src/id_type/payment.rs) | `get_attempt_id` (§4.1) |

**Phần nào đã xác minh từ source, phần nào chưa.**

- **Đã xác minh [nguồn]:** danh sách 13 bảng và 487 cột (tên, kiểu, null?, default) bằng cách áp toàn bộ migrations lên PostgreSQL 16 dùng một lần rồi đọc `information_schema.columns`, đối chiếu với `schema.rs`; nhãn enum trạng thái; các đoạn code được nêu tên trong §4.1.
- **Chưa xác minh [diễn giải]:** ý nghĩa nghiệp vụ của cột suy từ tên; cấu trúc bên trong cột JSON/JSONB; việc code đặt giá trị cho các cột như `retry_type`; luồng đồng bộ trạng thái ngoài các hàm đã đọc.
- **Không nằm trong source:** quan hệ giữa các bảng là quan hệ logic vì schema không khai báo khóa ngoại (§1.1).
- **Tài liệu nội bộ liên quan:** [01-payment-basics.md](01-payment-basics.md), [02-business-problems.md](02-business-problems.md), [decisions/001-use-hyperswitch-schema.md](decisions/001-use-hyperswitch-schema.md), [đặc tả](superpowers/specs/2026-10-09-oltp-schema-reference-design.md).
