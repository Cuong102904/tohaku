# 04 — Tham chiếu schema OLTP (Hyperswitch v1)

> **Mục đích:** trả lời câu hỏi *"dữ liệu giao dịch nằm ở bảng nào, các bảng liên hệ với nhau ra sao?"*
> **Trạng thái:** **đang viết.** Phần danh mục bảng, sơ đồ quan hệ và luồng giao dịch đã có. Từ điển từng cột ở mục 5 sẽ được điền ở bước kế tiếp.
> **Đọc trước:** [01-payment-basics.md](01-payment-basics.md) (thuật ngữ), [02-business-problems.md](02-business-problems.md) (KPI), [decisions/001-use-hyperswitch-schema.md](decisions/001-use-hyperswitch-schema.md).
> **Đặc tả:** [superpowers/specs/2026-10-09-oltp-schema-reference-design.md](superpowers/specs/2026-10-09-oltp-schema-reference-design.md).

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

Lưu ý: `payment_intent` và `payment_attempt` có khóa **ghép** gồm `merchant_id`, nên khi ghép bảng phải ghép cả `merchant_id`, không chỉ `payment_id`.

---

## 2. Danh mục bảng

Một bảng được đưa vào phạm vi **chỉ khi** có KPI, luồng hoặc chiều phân tích trong `docs/02` cần đến nó. Có 13 bảng, chia 3 nhóm theo thời điểm cần:

- **Lõi:** cần cho KPI của giai đoạn POC (bài toán 1–4).
- **Chiều/cấu hình:** không sinh KPI trực tiếp nhưng cung cấp chiều phân tích hoặc điều kiện loại trừ.
- **Giai đoạn sau (DS):** cần cho bài toán DS (`docs/02` mục 10), chưa phục vụ KPI nào của POC.

### 2.1 Bảng trong phạm vi

| # | Bảng | Nhóm | Lưu gì (ngắn) | Dùng cho |
|---|---|---|---|---|
| 1 | `payment_intent` | Lõi | Một **đơn thanh toán** của khách: số tiền, tiền tệ, merchant, khách, `active_attempt_id`, `attempt_count`, `amount_captured` | KPI-PERF-02, 03, 05; ngày quy về theo đơn (§4.5) |
| 2 | `payment_attempt` | Lõi | Một **lần thử** thanh toán của intent: `status`, `connector`, `merchant_connector_id`, phương thức, `card_network`, 3DS, mã lỗi | KPI-PERF-01…06; GMV; chiều connector, network, 3DS, routing |
| 3 | `captures` | Lõi | Từng lần **capture** khi một authorization được capture nhiều lần | Sự kiện tiền "capture" của đối soát (§6.1); KPI-RECON-01…05 |
| 4 | `refund` | Lõi | Một lần **hoàn tiền**: số tiền, `refund_status`, mã refund phía connector | KPI-DISP-01; sự kiện tiền "refund" của đối soát |
| 5 | `dispute` | Lõi | Một vụ **khiếu nại / chargeback**: giai đoạn, trạng thái, hạn phản hồi, lý do | KPI-DISP-02…05; sự kiện tiền "chargeback" của đối soát |
| 6 | `gateway_status_map` | Lõi | Bảng ánh xạ mã lỗi của connector sang nhóm lỗi, quyết định retry | KPI-PERF-04 (nhóm lỗi, soft/hard) |
| 7 | `merchant_connector_account` | Chiều/cấu hình | Một **tài khoản connector** của merchant: `connector_name`, `test_mode`, `disabled`, `status` | Chiều Connector; loại trừ test (§4.3); KPI-PERF-03 (cặp connector) |
| 8 | `merchant_account` | Chiều/cấu hình | **Merchant** | Chiều Merchant; loại trừ merchant test (§4.3) |
| 9 | `business_profile` | Chiều/cấu hình | **Profile** của merchant: cấu hình routing, auto-retry, thông tin ngành | Chiều Profile; cấu hình retry cho KPI-PERF-03; điểm nối `profile_id` |
| 10 | `customers` | Giai đoạn sau (DS) | **Khách** của merchant | DS-2 ("lịch sử của khách"); nhận diện dò thẻ (§9) |
| 11 | `fraud_check` | Giai đoạn sau (DS) | Kết quả một lần **kiểm tra gian lận** (FRM): `frm_status`, `frm_score` | DS-2 (ghi điểm vào `fraud_check`); nhóm lỗi "FRM chặn" của PERF-04 |
| 12 | `blocklist` | Giai đoạn sau (DS) | Danh sách **chặn** theo fingerprint hoặc BIN | DS-2 (chặn qua `blocklist`); nhóm lỗi "PSP chặn" của PERF-04 |
| 13 | `address` | Giai đoạn sau (DS) | **Địa chỉ** billing/shipping | DS-2 ("quốc gia thẻ so với quốc gia khách") |

Ghi chú về phạm vi:

- Quyết định 001 nói "khoảng 12 bảng lõi". Danh mục này có 13 vì thêm `address` (xem lý do ở dòng 13). Nếu muốn giữ đúng 12, `address` là bảng nên bỏ trước, và chiều "quốc gia khách" của DS-2 sẽ phải lấy từ nguồn khác. Đây là câu hỏi cần người duyệt quyết định.
- Quyết định 001 trỏ tới `docs/04-oltp-tables.md`; tên file thực tế là `docs/04-oltp-schema-reference.md`. Theo quy ước "không sửa quyết định cũ", chênh lệch này được ghi ở đây, chưa sửa file quyết định.
- **Settlement và biểu phí không phải bảng OLTP.** File settlement của acquirer (nguồn 2), biểu phí merchant/connector và tỷ giá (nguồn 3) đến từ nguồn ngoài (xem `docs/02` mục 6–7). Hyperswitch không có chúng, nên tài liệu này không mô tả như bảng của Hyperswitch. Vì vậy KPI-RECON-01…05 và KPI-FEE-01…04 chỉ lấy **một nửa** dữ liệu từ các bảng trên (sự kiện tiền nội bộ), nửa còn lại từ nguồn ngoài.

### 2.2 Bảng đã cân nhắc nhưng không đưa vào

**[nguồn]** các bảng sau đều có trong `schema.rs`; lý do loại là **[diễn giải]** dựa trên `docs/02`.

| Bảng | Lý do không đưa vào |
|---|---|
| `payment_methods` | Chỉ lưu phương thức thanh toán **đã lưu** của khách (token, dữ liệu mã hóa `BYTEA`, nhiều cột nhạy cảm). Chiều "phương thức thanh toán", "card network", "BIN/issuer" của docs/02 §4.6 lấy từ các cột trong `payment_attempt` (`payment_method`, `payment_method_type`, `card_network`, `payment_method_data`). Không KPI nào cần bảng này |
| `authentication` | KPI-PERF-06 chỉ cần `payment_attempt.authentication_type` và trạng thái `authentication_failed` / `authentication_pending` của attempt (§4.4). Chi tiết bước 3DS nằm ngoài KPI hiện có |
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
    gateway_status_map }o..o{ payment_attempt : "connector + error_code/error_message khop code/message"
    blocklist }o..o{ payment_attempt : "fingerprint_id khop (theo merchant_id)"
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
| `payment_attempt` | `payment_id` (+ `merchant_id`) | `payment_intent` | `payment_id` | Mọi attempt của một intent | schema.rs |
| `payment_intent` | `active_attempt_id` | `payment_attempt` | `attempt_id` | Attempt hiện hành; `NOT NULL`, migration đặt mặc định `'xxx'` | schema.rs, migration `2023-01-20-113235` |
| `payment_attempt` | `merchant_connector_id` | `merchant_connector_account` | `merchant_connector_id` | Nullable. Attempt cũng có cột `connector` (tên connector, dạng chuỗi) | schema.rs |
| `captures` | `authorized_attempt_id` | `payment_attempt` | `attempt_id` | Đồng thời có `payment_id`, `merchant_id` | schema.rs; code `payment_capture.rs` |
| `refund` | `attempt_id` | `payment_attempt` | `attempt_id` | Đồng thời có `payment_id`, `merchant_id`, `merchant_connector_id` | schema.rs; code `core/refunds.rs` |
| `dispute` | `attempt_id` | `payment_attempt` | `attempt_id` | Đồng thời có `payment_id`, `merchant_id`, `merchant_connector_id` | schema.rs; code `core/webhooks/incoming.rs` |
| `fraud_check` | `attempt_id` | `payment_attempt` | `attempt_id` | `payment_id` nullable. Phía attempt có cột `active_frm_id` (thêm bởi migration `2026-09-08-110000`) | schema.rs |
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
| 0 | Chuẩn bị (đã có từ trước) | `merchant_account` (`M1`), `business_profile` (`P1`), `merchant_connector_account` (`MCA_A`, `MCA_B`), `customers` (`C1`) | `merchant_connector_account.merchant_id = M1`, `profile_id = P1`, `test_mode = false` (nếu `true` thì bị loại, §4.3). `customers.merchant_id = M1` |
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
- **Bước 3.** **[nguồn]** Hàm retry (`core/payments/retry.rs`) chèn attempt mới với `attempt_id = <payment_id>_<attempt_count mới>` rồi cập nhật intent bằng `PaymentAttemptAndAttemptCountUpdate { active_attempt_id, attempt_count }`. Cột `payment_attempt.retry_type` có trong schema **[nguồn]**; giá trị của nó và việc dùng nó để phân biệt retry tự động với retry của khách là **[diễn giải]** (docs/02 KPI-PERF-03 cũng ghi "nếu không phân biệt được thì gộp").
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

> *Phần này sẽ được điền ở bước tiếp theo: với mỗi bảng ở §2.1, liệt kê đầy đủ các cột (tên, kiểu PostgreSQL, nullable/default, diễn giải, cách POC dùng). Chưa viết ở bước này.*
