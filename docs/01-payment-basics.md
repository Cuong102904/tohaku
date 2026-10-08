# 01 — Thanh toán online hoạt động thế nào

> **Mục đích:** kiến thức nền cho người chưa làm nghiệp vụ thanh toán. Đọc xong tài liệu này sẽ hiểu được các tài liệu 02–05.
> **Phạm vi:** thanh toán **thẻ** (card) online qua một PSP/orchestrator. Ví điện tử, chuyển khoản, QR có nguyên lý tương tự nhưng không đi sâu ở đây.
> **Trạng thái:** bản nháp. Các con số tỷ lệ và phí trong tài liệu chỉ để minh họa, không phải số liệu thị trường.

---

## 1. Các bên tham gia

| Bên | Vai trò | Ví dụ ngoài đời |
|---|---|---|
| **Cardholder** (chủ thẻ) | Người mua, trả tiền bằng thẻ | Khách mua hàng online |
| **Merchant** | Người bán, nhận tiền | Shop online, sàn TMĐT, hãng bay |
| **PSP / Payment gateway / Orchestrator** | Đứng giữa merchant và các acquirer. Nhận yêu cầu thanh toán từ merchant, chọn acquirer phù hợp (routing), thử lại khi lỗi (retry), gom báo cáo. **Đây là khách hàng mục tiêu của POC** | Hyperswitch, các cổng thanh toán |
| **Acquirer** (ngân hàng thanh toán) | Ngân hàng/đơn vị được card scheme cấp phép để nhận thanh toán thẻ thay cho merchant. Đây là bên chuyển tiền về cho merchant hoặc PSP | Ngân hàng thanh toán, Adyen, Stripe |
| **Card scheme / Card network** | Mạng lưới thẻ, đặt luật chơi, chuyển tin nhắn giữa acquirer và issuer | Visa, Mastercard, JCB, NAPAS |
| **Issuer** (ngân hàng phát hành) | Ngân hàng phát hành thẻ cho chủ thẻ, quyết định **đồng ý hay từ chối** giao dịch | Ngân hàng của người mua |

> **Trong Hyperswitch:** mỗi acquirer/processor mà orchestrator kết nối tới được gọi là một **connector**. Một merchant có thể bật nhiều connector (bảng `merchant_connector_account`).

## 2. Hai dòng chảy: thông tin và tiền

Một giao dịch thẻ có **hai giai đoạn tách rời nhau về thời gian**:

### 2.1 Authorization: xin phép (realtime, vài giây)

```
Chủ thẻ ─▶ Merchant ─▶ PSP ─▶ Acquirer ─▶ Card scheme ─▶ Issuer
                                                           │ kiểm tra: đủ tiền? thẻ hợp lệ? có dấu hiệu gian lận?
Chủ thẻ ◀─ Merchant ◀─ PSP ◀─ Acquirer ◀─ Card scheme ◀────┘ trả lời: approve / decline
```

- Nếu approve, issuer **giữ (hold) tiền** trên thẻ. Tiền **chưa chuyển đi**.
- Nếu decline, giao dịch thất bại kèm **mã lỗi** (decline code). Có hai loại:
  - **Soft decline**: lỗi tạm thời (hệ thống bận, timeout, cần xác thực thêm), thử lại có thể thành công.
  - **Hard decline**: lỗi cố định (thẻ bị khóa, sai số thẻ, nghi gian lận), thử lại vô ích.

### 2.2 Clearing & settlement: quyết toán (batch, sau vài ngày)

```
Issuer ──tiền──▶ Card scheme ──tiền──▶ Acquirer ──tiền (đã trừ phí)──▶ PSP / Merchant
                                         │
                                         └──▶ gửi FILE SETTLEMENT: liệt kê giao dịch đã quyết toán, phí, số tiền thực nhận
```

- Thường diễn ra từ **T+1 đến T+3** (T là ngày capture), tùy acquirer và loại thẻ.
- Tiền về theo **batch** (một lần chuyển gồm nhiều giao dịch) và **đã bị trừ phí**.
- File settlement là **nguồn sự thật từ phía acquirer**. Nó không phải lúc nào cũng khớp với hệ thống nội bộ của PSP, và đó chính là lý do phải **đối soát** (mục 6).

### 2.3 Payout: chi trả cho merchant

Nếu PSP nhận tiền thay merchant, PSP sẽ chuyển tiếp cho merchant sau khi **trừ phí của PSP** (MDR, mục 5), theo chu kỳ (hằng ngày, hằng tuần…).

## 3. Vòng đời một giao dịch

### 3.1 PaymentIntent và PaymentAttempt

Đây là ý tưởng quan trọng nhất của mô hình Hyperswitch:

- **PaymentIntent** (bảng `payment_intent`): **ý định thanh toán** của khách. Ví dụ "khách A muốn trả 500.000đ cho đơn hàng #123". Mỗi đơn hàng có **một** intent.
- **PaymentAttempt** (bảng `payment_attempt`): **mỗi lần thử** xử lý intent đó qua một connector. Một intent có thể có **nhiều** attempt:
  - khách nhập sai thẻ rồi nhập lại;
  - connector A lỗi, hệ thống tự động thử sang connector B (**retry / fallback**);
  - khách đổi phương thức thanh toán.

```
payment_intent #123 (500.000đ)  ── status: succeeded
   ├── attempt 1  connector=A  status=failure     (error: issuer timeout → soft decline)
   └── attempt 2  connector=B  status=charged     ← active_attempt_id trỏ vào đây
```

> **Hệ quả cho phân tích:** "tỷ lệ thành công" tính theo **attempt** hay theo **intent** cho ra hai con số rất khác nhau. Tính theo attempt đo chất lượng connector; tính theo intent đo trải nghiệm khách và doanh thu thực.

### 3.2 Authorize, capture, void

- **Authorize**: giữ tiền (mục 2.1).
- **Capture**: xác nhận **lấy tiền thật** từ khoản đã giữ. Có hai kiểu (cột `capture_method`):
  - `automatic`: authorize và capture liền một lúc. Phổ biến với hàng số, dịch vụ.
  - `manual`: authorize trước, capture sau. Ví dụ khách sạn giữ tiền khi đặt phòng, shop capture khi giao hàng.
  - Có thể **capture một phần** (giao thiếu hàng) hoặc **capture nhiều lần** (`manual_multiple`, giao hàng nhiều đợt). Mỗi lần capture là một dòng trong bảng `captures`.
- **Void**: hủy khoản đã authorize **trước khi** capture. Tiền được nhả lại, không phát sinh chuyển tiền.

### 3.3 Trạng thái (giá trị thật trong DB Hyperswitch)

**`payment_intent.status`** (rút gọn những trạng thái chính):

| Trạng thái | Nghĩa |
|---|---|
| `requires_payment_method` | Chờ khách chọn/nhập phương thức thanh toán |
| `requires_confirmation` | Chờ xác nhận |
| `requires_customer_action` | Chờ khách làm thêm bước (ví dụ xác thực 3DS/OTP) |
| `processing` | Đang xử lý |
| `requires_capture` | Đã authorize, chờ capture (chế độ manual) |
| `partially_captured` | Đã capture một phần |
| `succeeded` | Thành công |
| `failed` | Thất bại |
| `cancelled` | Đã hủy (void) |

**`payment_attempt.status`** (rút gọn): `started` → `authentication_pending` → `authorizing` → `authorized` → `charged`. Nhánh lỗi gồm `authorization_failed`, `authentication_failed`, `failure`. Ngoài ra có `voided`, `capture_initiated`, `partial_charged`, `pending`.

Danh sách đầy đủ ở `crates/common_enums/src/enums.rs` của Hyperswitch.

> **Lưu ý:** bảng chỉ lưu **trạng thái hiện tại** (bị ghi đè khi thay đổi). Muốn biết giao dịch đã đi qua những trạng thái nào và mất bao lâu, phía dữ liệu phải tự bắt thay đổi (CDC).

### 3.4 Refund: hoàn tiền

Merchant **chủ động** trả lại tiền cho khách sau khi đã capture.

- Hoàn **toàn bộ** hoặc **một phần**; một giao dịch có thể có **nhiều** refund. Tổng tiền refund không được vượt số tiền đã capture.
- Bảng `refund`, trạng thái `refund_status`: `pending` → `success` / `failure`, ngoài ra có `manual_review`.
- Refund cũng xuất hiện trong file settlement (là khoản bị trừ đi).

### 3.5 Dispute / chargeback: khiếu nại

**Chủ thẻ** khiếu nại với **ngân hàng phát hành** ("tôi không thực hiện giao dịch này", "không nhận được hàng"…). Ngân hàng rút lại tiền từ phía merchant. Khác với refund, merchant **không chủ động** và thường mất thêm **phí chargeback**.

Các giai đoạn (`dispute_stage`):

```
pre_dispute ─▶ dispute (chargeback) ─▶ pre_arbitration ─▶ arbitration
  (hỏi thông tin)  (tiền bị rút)          (merchant phản bác lần 2)  (scheme phân xử)
```

- Trạng thái (`dispute_status`): `dispute_opened`, `dispute_challenged` (merchant nộp bằng chứng phản bác), `dispute_accepted` (merchant chấp nhận mất tiền), `dispute_won`, `dispute_lost`, `dispute_expired` (quá hạn không phản hồi), `dispute_cancelled`.
- Có **hạn phản hồi** (`challenge_required_by`). Quá hạn thì tự động thua.
- Có **mã lý do** (`connector_reason_code`). Mỗi scheme có bộ mã riêng, chia nhóm: gian lận, lỗi xử lý, tranh chấp hàng hóa/dịch vụ…
- **Tỷ lệ chargeback** (số chargeback / số giao dịch) của một merchant vượt ngưỡng của scheme (thường quanh mức 1%, tùy scheme và chương trình) thì merchant bị phạt hoặc bị theo dõi đặc biệt. Đây là chỉ số PSP phải giám sát sát sao.
- Dispute có lý do gian lận chính là **nhãn** để huấn luyện mô hình phát hiện gian lận ở giai đoạn DS.

## 4. Routing và retry: giá trị cốt lõi của orchestrator

PSP/orchestrator kết nối **nhiều connector** và quyết định gửi mỗi giao dịch đi đâu:

- **Routing** (cột `routing_approach`): chọn connector theo luật (loại thẻ, quốc gia, số tiền), theo tỷ lệ thành công lịch sử, theo chi phí, hoặc chia tải theo tỷ lệ (volume-based).
- **Retry / fallback**: khi attempt bị soft decline, thử lại, có thể sang connector khác.
- **Mục tiêu:** tăng tỷ lệ thành công (mỗi % là doanh thu thật của merchant) và giảm chi phí phí xử lý.

Các câu hỏi phân tích tự nhiên: connector nào tốt nhất cho loại thẻ X? Retry cứu được bao nhiêu giao dịch? Định tuyến khác đi thì tiết kiệm được bao nhiêu phí?

## 5. Phí: ai trả cho ai

Ví dụ một giao dịch 1.000.000đ (tỷ lệ chỉ để minh họa):

```
Merchant trả PSP:   MDR 2,0%            = 20.000đ   ← doanh thu của PSP
PSP trả acquirer:   interchange 1,2%    = 12.000đ   (acquirer chuyển cho issuer)
                    scheme fee  0,1%    =  1.000đ   (cho Visa/Mastercard…)
                    markup      0,3%    =  3.000đ   (lợi nhuận của acquirer)
                                         ─────────
                    tổng chi phí        = 16.000đ
Biên lợi nhuận của PSP                  =  4.000đ   (0,4%)
```

| Thuật ngữ | Nghĩa |
|---|---|
| **MDR** (Merchant Discount Rate) | Phí merchant trả cho PSP/acquirer, thường là % trên giá trị giao dịch, có thể cộng thêm phí cố định mỗi giao dịch |
| **Interchange** | Phí trả cho issuer. Phụ thuộc loại thẻ (debit/credit/thẻ doanh nghiệp), quốc gia phát hành… |
| **Scheme fee** | Phí của card scheme |
| **Markup** | Phần acquirer thu thêm |
| **Interchange++** (IC++) | Mô hình tính phí tách riêng ba thành phần trên. Minh bạch, và là cách file settlement kiểu Adyen trình bày |
| **Blended** | Mô hình gộp tất cả thành một tỷ lệ cố định |

Điểm phức tạp thực tế:
- Biểu phí **khác nhau theo merchant** (hợp đồng riêng) và **thay đổi theo thời gian**.
- Chi phí thực chỉ biết chắc khi **có file settlement**.
- Refund và chargeback cũng phát sinh phí. Phí xử lý ban đầu thường không được hoàn lại.

## 6. Đối soát (reconciliation)

**Đối soát** là kiểm tra xem các nguồn ghi nhận cùng một giao dịch có khớp nhau không:

```
[Hệ thống nội bộ PSP]   ←──khớp?──▶   [File settlement của acquirer]   ←──khớp?──▶   [Sao kê ngân hàng]
 (OLTP: đã capture gì)                 (acquirer nói đã quyết toán gì)                (tiền thực sự về tài khoản)
```

POC làm cặp đầu tiên (nội bộ ↔ file settlement). Sao kê ngân hàng để mở rộng sau.

Khóa nối giữa hai bên thường là **mã giao dịch phía connector** (`connector_transaction_id`) hoặc mã tham chiếu do PSP gửi đi.

Các loại lệch thường gặp:

| Loại lệch | Ví dụ |
|---|---|
| Có ở nội bộ, thiếu ở file | Giao dịch đã capture nhưng acquirer chưa quyết toán (về trễ) hoặc bị sót |
| Có ở file, thiếu ở nội bộ | Chargeback, phí phát sinh, hoặc giao dịch hệ thống nội bộ ghi nhận lỗi |
| Lệch số tiền | Capture một phần, tỷ giá khi khác tiền tệ |
| Lệch phí | Acquirer tính phí khác biểu phí hợp đồng |
| Lệch thời gian | Quyết toán T+3 thay vì T+1 |
| Trùng | File gửi lại hai lần, một giao dịch xuất hiện hai lần |

Đội tài chính/đối soát của PSP cần biết **mỗi ngày**: bao nhiêu % đã khớp, cái gì chưa khớp, lệch bao nhiêu tiền, và lệch có tồn đọng lâu không.

## 7. Gian lận và xác thực

- **3DS** (3-D Secure; cột `authentication_type`: `three_ds` / `no_three_ds`): bước xác thực thêm, ví dụ OTP. Giảm gian lận và thường chuyển trách nhiệm chargeback gian lận sang issuer, đổi lại khách có thể bỏ ngang (giảm tỷ lệ chuyển đổi).
- **FRM** (Fraud & Risk Management, bảng `fraud_check`): công cụ chấm điểm rủi ro trước hoặc sau authorize, kết quả `legit` / `fraud` / `manual_review`.
- **Blocklist** (bảng `blocklist`): chặn thẻ, BIN hoặc fingerprint đã biết là xấu.
- **Fingerprint** (`fingerprint_id`): dấu vết nhận diện thẻ hoặc thiết bị mà không lưu số thẻ.

## 8. Từ điển thuật ngữ

| Thuật ngữ | Giải thích ngắn |
|---|---|
| Acquirer | Ngân hàng/đơn vị nhận thanh toán thẻ thay merchant |
| Attempt | Một lần thử xử lý thanh toán (bảng `payment_attempt`) |
| Authorization (auth) | Xin phép và giữ tiền trên thẻ |
| Auth rate / success rate | Tỷ lệ giao dịch được approve / thành công |
| Batch (settlement) | Một lần quyết toán gồm nhiều giao dịch |
| BIN / IIN | 6–8 số đầu của thẻ, cho biết ngân hàng phát hành, loại thẻ, quốc gia |
| Capture | Xác nhận lấy tiền đã giữ |
| Card network / scheme | Visa, Mastercard, JCB, NAPAS… |
| Chargeback | Tiền bị rút lại do chủ thẻ khiếu nại (một giai đoạn của dispute) |
| Clearing | Trao đổi thông tin giao dịch để chuẩn bị quyết toán |
| Connector | Trong Hyperswitch: một acquirer/processor được kết nối |
| Decline (soft / hard) | Bị từ chối (tạm thời / vĩnh viễn) |
| Dispute | Khiếu nại của chủ thẻ, gồm nhiều giai đoạn |
| Fallback | Chuyển sang connector khác khi connector đầu lỗi |
| Interchange | Phí trả cho issuer |
| Intent | Ý định thanh toán tổng thể (bảng `payment_intent`) |
| Issuer | Ngân hàng phát hành thẻ |
| MDR | Phí merchant trả cho PSP/acquirer |
| Merchant | Người bán |
| Minor unit | Đơn vị nhỏ nhất của tiền tệ: 1 USD = 100 cent nên lưu `100`; VND không có đơn vị lẻ nên lưu nguyên |
| Orchestrator | PSP kết nối nhiều connector và định tuyến giữa chúng |
| Payout | PSP chi trả tiền cho merchant |
| PSP | Payment Service Provider: đơn vị cung cấp dịch vụ thanh toán |
| Reconciliation | Đối soát |
| Refund | Merchant chủ động hoàn tiền |
| Retry | Thử lại attempt thất bại |
| Routing | Chọn connector cho giao dịch |
| Settlement | Quyết toán: tiền thực sự được chuyển, kèm file báo cáo |
| T+n | n ngày sau ngày giao dịch |
| 3DS | Bước xác thực thêm (OTP…) |
| Void | Hủy khoản đã authorize trước khi capture |

## 9. Tham khảo

- Hyperswitch, commit `1592793`:
  - Schema: `crates/diesel_models/src/schema.rs`
  - Enum trạng thái: `crates/common_enums/src/enums.rs`
  - Metric analytics: `crates/analytics/docs/clickhouse/scripts/`
- Format settlement công khai, sẽ phân tích ở `03-data-sources.md`: Adyen Settlement Details Report, Stripe payout reconciliation report, PayPal Settlement Report (STL).
