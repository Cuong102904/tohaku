# 02 — Các bài toán nghiệp vụ

> **Mục đích:** trả lời câu hỏi *"dữ liệu này dùng để làm gì?"*: ai trong PSP cần biết điều gì, đo bằng con số nào, và tính con số đó ra sao.
> **Trạng thái:** **bản chi tiết, đã duyệt** (2026-10-09). Bản đơn giản đã duyệt ở commit `d9e18b2`. Câu hỏi mở về schema phát sinh khi viết tài liệu 04 nằm ở `04-oltp-schema-reference.md` §6.7 (OQ-04-xx).
> **Đọc trước:** [01-payment-basics.md](01-payment-basics.md).
> **Cách đọc:** mục 1–3 cho cái nhìn tổng quan. Mục 4 là các định nghĩa dùng chung, **phải đọc trước khi đọc chi tiết KPI**. Mục 5–8 đi vào chi tiết từng bài toán.

---

## 1. Tài liệu này nằm ở đâu trong dự án

```
01 Thanh toán hoạt động thế nào
        ↓
02 Ai cần biết gì, đo bằng gì        ← tài liệu này
        ↓
03 Dữ liệu lấy từ đâu  →  04 Bảng & cột nào  →  05 Sinh dữ liệu giả thế nào
```

Mọi bảng, cột, pipeline và dashboard sau này đều phải chỉ ra được nó phục vụ bài toán hay KPI nào trong tài liệu này. Cái gì không phục vụ bài toán nào thì chưa làm.

## 2. Ai trong PSP cần dữ liệu

| Người dùng | Điều họ lo | Họ cần dữ liệu trả lời | Nhịp xem |
|---|---|---|---|
| **Đội vận hành thanh toán** (Payment Ops) | Giao dịch thất bại nhiều làm merchant mất doanh thu | Connector nào đang kém? Lỗi chủ yếu do đâu? Retry có hiệu quả không? | Hằng giờ / hằng ngày |
| **Đội tài chính / đối soát** | Tiền về không khớp sổ sách | Hôm nay khớp được bao nhiêu? Khoản nào lệch, lệch bao nhiêu, tồn bao lâu? | Hằng ngày |
| **Đội kinh doanh / định giá** | Có merchant hay connector đang làm PSP lỗ | PSP lãi bao nhiêu trên từng merchant, từng connector? Acquirer có tính phí đúng hợp đồng không? | Hằng tuần / hằng tháng |
| **Đội rủi ro & khiếu nại** | Merchant bị card scheme phạt vì chargeback cao | Merchant nào sắp vượt ngưỡng? Dispute nào sắp quá hạn phản hồi? | Hằng ngày |
| **Ban lãnh đạo** | Bức tranh tổng thể | Tổng giá trị giao dịch, tỷ lệ thành công, doanh thu phí, xu hướng | Hằng tuần / hằng tháng |

## 3. Tổng quan bài toán và KPI

| Mức | Bài toán | KPI |
|---|---|---|
| **Lõi** | 1. Hiệu suất thanh toán | KPI-PERF-01 … 06 |
| **Lõi** | 2. Đối soát | KPI-RECON-01 … 05 |
| **Lõi** | 3. Phí & lợi nhuận | KPI-FEE-01 … 04 |
| **Mở rộng** | 4. Refund & khiếu nại | KPI-DISP-01 … 05 |
| **Giai đoạn sau** | Bài toán DS | DS-1, DS-2, DS-3 |

Bài toán 1 và 4 là những gì PSP nào cũng đo; bản thân Hyperswitch cũng đã có các chỉ số này (`crates/analytics/src/`). Bài toán 2 và 3 Hyperswitch **không có**, vì nó thiếu dữ liệu settlement và biểu phí. Đây là **phần giá trị thêm** của nền tảng.

## 4. Định nghĩa dùng chung

> Các định nghĩa ở đây áp dụng cho **mọi** KPI. Khi một KPI cần định nghĩa khác, KPI đó ghi rõ ở phần "Luật & trường hợp biên" của nó.

### 4.1 Giả định đã chốt

| # | Chủ đề | Quyết định |
|---|---|---|
| A1 | Tiền tệ | **VND là chính**, thêm một phần nhỏ giao dịch **USD** xuyên biên giới. Tiền tệ báo cáo là VND |
| A2 | Múi giờ | Dữ liệu lưu **UTC**. Báo cáo cắt ngày theo **giờ Việt Nam (UTC+7)** |
| A3 | Độ dài lịch sử dữ liệu giả | **12 tháng** |
| A4 | Quy mô | **20–50 merchant**, **3 connector** (mỗi connector một format settlement) |
| A5 | Tần suất cập nhật | Hiệu suất: **hằng giờ** (S10 hiện chạy **hằng ngày** 06:30 giờ VN, chủ repo chốt 2026-12-11: dựng lại fact mỗi giờ để lại ~168 bản snapshot mỗi bảng). Đối soát, phí, khiếu nại: **hằng ngày** |
| A6 | Refund và phí MDR | Khi refund, PSP **không hoàn** MDR cho merchant. Là tham số theo hợp đồng |
| A7 | Ngưỡng chargeback | Cảnh báo **0,65%**, vượt **0,9%**. Là tham số cấu hình; chỉ để demo, phải kiểm lại theo chương trình hiện hành của từng scheme trước khi trình bày với khách |
| A8 | Dispute sắp quá hạn | Còn **≤ 3 ngày** tới hạn phản hồi. Là tham số |
| A9 | Attempt treo | Ở trạng thái "Đang xử lý" **quá 24 giờ**. Là tham số |
| A10 | Chỉ tiêu đối soát trên dữ liệu giả | Bắt được **≥ 99%** số khoản lệch đã cài, báo nhầm **≤ 1%**. Là chỉ số chất lượng nội bộ |

### 4.2 Tiền

- Số tiền trong OLTP lưu theo **minor unit**: VND không có đơn vị lẻ (100.000đ lưu `100000`); USD có 2 chữ số lẻ ($12,50 lưu `1250`).
- Quy đổi sang VND bằng **tỷ giá của ngày giao dịch** (theo giờ VN). Bảng tỷ giá theo ngày là dữ liệu tham chiếu, thuộc nguồn 3 (xem `03`).
- **GMV** (tổng giá trị giao dịch) = tổng số tiền **đã capture** thành công, chưa trừ refund.

### 4.3 Loại trừ

- Bỏ qua giao dịch qua connector ở chế độ test (`merchant_connector_account.test_mode = true`).
- Bỏ qua merchant đánh dấu là merchant test.

### 4.4 Phân loại trạng thái attempt

Mọi KPI hiệu suất đều dựa trên phân loại này (giá trị lấy đúng theo `payment_attempt.status` trong DB):

| Nhóm | Ý nghĩa | Trạng thái |
|---|---|---|
| **Approved** | Issuer đã **chấp thuận** ở bước authorize, bất kể sau đó capture hay void | `authorized`, `charged`, `partial_charged`, `partial_charged_and_chargeable`, `partially_authorized`, `capture_initiated`, `capture_failed`, `void_initiated`, `voided`, `void_failed`, `voided_post_charge`, `auto_refunded` |
| **Declined** | Connector/issuer **từ chối**, hoặc xác thực thất bại | `failure`, `authorization_failed`, `authentication_failed` |
| **Blocked** | **PSP tự chặn**, không gửi sang connector | `router_declined` |
| **Đang xử lý** | Chưa có kết quả cuối | `started`, `authentication_pending`, `authentication_successful`, `authorizing`, `pending`, `unresolved`, `payment_method_awaited`, `confirmation_awaited`, `device_data_collection_pending`, `cod_initiated` |
| **Bất thường** | Kết quả không nhất quán, cần điều tra | `integrity_failure` |

- **Attempt đã gửi connector** = Approved + Declined. Đây là mẫu số của các tỷ lệ thành công.
- Attempt "Đang xử lý" **quá 24 giờ** được coi là **treo** và theo dõi riêng, không tính vào tỷ lệ.
- Attempt "Bất thường" không tính vào tỷ lệ nhưng phải hiện trên báo cáo chất lượng dữ liệu.

### 4.5 Đơn (intent) và ngày quy về

- **Đơn đã thử thanh toán** = intent có **ít nhất một** attempt đã gửi connector.
- **Đơn thành công** = intent có **ít nhất một** attempt Approved.
- KPI không dựa vào `payment_intent.status` để xác định thành công. Lý do: enum này có nhiều trạng thái và đang thay đổi giữa các phiên bản Hyperswitch, còn dựa vào attempt thì ổn định và kiểm chứng được.
- **Ngày quy về:**
  - KPI theo attempt lấy ngày tạo attempt.
  - KPI theo đơn lấy ngày tạo intent.
  - Sự kiện tiền (capture, refund, dispute) lấy ngày của chính sự kiện đó.
  - Tất cả đều quy về giờ VN.

### 4.6 Chiều phân tích chung

| Chiều | Ý nghĩa | Ghi chú |
|---|---|---|
| Thời gian | giờ, ngày, tuần, tháng (giờ VN) | |
| Merchant | merchant, ngành hàng | Ngành hàng là thuộc tính do ta gán khi sinh dữ liệu |
| Connector | connector đã xử lý attempt | |
| Phương thức thanh toán | thẻ, ví…; loại phương thức chi tiết | POC chủ yếu là thẻ |
| Card network | Visa, Mastercard, JCB, NAPAS… | |
| Thẻ | BIN, issuer, quốc gia phát hành, debit/credit | Nằm trong JSON `payment_method_data` |
| Tiền tệ | VND, USD | |
| Xác thực | có hay không có 3DS | |
| Cách routing | luật, theo tỷ lệ thành công, theo tải… | |
| Nhóm lỗi | xem KPI-PERF-04 | |
| Khoảng số tiền | ví dụ <100k, 100k–1tr, 1–10tr, >10tr | |

---

## 5. Bài toán 1: Hiệu suất thanh toán

**Vấn đề:** mỗi giao dịch thất bại là doanh thu merchant mất đi. Merchant chọn PSP phần lớn vì tỷ lệ thành công.
**Người dùng chính:** Payment Ops, Ban lãnh đạo.
**Nguồn:** nguồn 1 (OLTP).

```mermaid
sequenceDiagram
    participant OLTP as DB giao dịch
    participant Pipeline as Pipeline phân tích
    participant Mart as Kho dữ liệu phân tích
    participant Ops as Payment Ops

    OLTP-->>Pipeline: Các PaymentAttempt
    Pipeline->>Pipeline: Phân loại trạng thái attempt
    alt Attempt đã gửi connector: Approved hoặc Declined
        Pipeline->>Pipeline: Tính auth rate theo attempt
        Pipeline->>Pipeline: Gom attempts theo PaymentIntent
        Pipeline->>Pipeline: Tính conversion theo đơn
        opt Có lần đầu Declined, lần sau Approved
            Pipeline->>Pipeline: Tính số đơn và giá trị được cứu nhờ retry
        end
    else PSP chặn: router_declined
        Pipeline->>Pipeline: Theo dõi riêng, không đưa vào auth rate
    end
    Pipeline->>Mart: Lưu KPI theo connector, merchant, thời gian...
    Mart-->>Ops: Báo cáo hiệu suất và nguyên nhân lỗi
```

### KPI-PERF-01 — Tỷ lệ thành công theo lần thử (auth rate)

- **Đo gì:** chất lượng xử lý của connector và issuer.
- **Công thức:** số attempt Approved ÷ số attempt đã gửi connector.
- **Grain:** attempt. **Ngày:** ngày tạo attempt.
- **Xem theo:** connector, card network, BIN/issuer, quốc gia phát hành, merchant, giờ trong ngày, 3DS, khoảng số tiền.
- **Luật & trường hợp biên:**
  - Attempt Blocked (`router_declined`) **không** tính, vì không được gửi đi. Theo dõi riêng bằng KPI-PERF-04.
  - Attempt `authentication_failed` (khách rớt 3DS) thuộc nhóm Declined nên **có** trong mẫu số: KPI này thấp hơn tỷ lệ chấp thuận của issuer. Trên dữ liệu giả lập (S10, 14 ngày) loại các attempt rớt 3DS ra thì tỷ lệ khớp xác suất chấp thuận cài sẵn của simulator trong ±0,06 điểm; chênh lệch còn lại là do rớt 3DS (khoảng 2,8 điểm), không phải do issuer.
  - Tính cả theo **số lượng** và theo **giá trị** (tổng tiền Approved ÷ tổng tiền đã gửi).

### KPI-PERF-02 — Tỷ lệ thành công theo đơn (conversion)

- **Đo gì:** trải nghiệm khách và doanh thu thực của merchant.
- **Công thức:** số đơn thành công ÷ số đơn đã thử thanh toán.
- **Grain:** intent. **Ngày:** ngày tạo intent.
- **Xem theo:** merchant, phương thức thanh toán, card network, ngày.
- **Luật & trường hợp biên:**
  - Khách bỏ đi **trước khi** có attempt nào được gửi thì không tính (đó là phễu checkout của merchant, ngoài phạm vi).
  - Đơn có attempt kéo dài qua nhiều ngày vẫn tính theo ngày tạo intent.
  - Luôn có PERF-02 ≥ PERF-01. Khoảng chênh giữa hai số chính là hiệu quả của retry.

### KPI-PERF-03 — Doanh thu cứu được nhờ retry

- **Đo gì:** giá trị của khả năng retry/fallback, tức lý do merchant dùng orchestrator.
- **Công thức:**
  - **Số đơn được cứu** = số đơn có attempt đầu tiên **Declined** nhưng có một attempt sau đó **Approved**.
  - **Số tiền được cứu** = tổng số tiền của các đơn đó.
  - **Tỷ lệ cứu** = số đơn được cứu ÷ số đơn có attempt đầu tiên Declined.
- **Grain:** intent.
- **Xem theo:** cặp connector (đầu → sau), nhóm lỗi của attempt đầu, merchant.
- **Luật & trường hợp biên:**
  - "Attempt đầu tiên" là attempt đã gửi connector có `created_at` sớm nhất của intent.
  - Phân biệt retry **tự động** (do PSP chuyển connector, có `retry_type`) với retry **do khách** (khách nhập lại thẻ). Nếu không phân biệt được thì gộp và ghi chú. `retry_type` nhận `auto_retry` hoặc `manual_retry` (attempt đầu có `retry_type` rỗng); mart tách thành `rescue_kind` = `auto_retry`, `manual_retry` hoặc `mixed` (đơn có cả hai loại retry trước lần approved).

### KPI-PERF-04 — Phân bố nguyên nhân thất bại

- **Đo gì:** thất bại do đâu, để biết nên xử lý ở phía nào.
- **Công thức:** số attempt (Declined + Blocked) theo **nhóm lỗi** ÷ tổng số attempt (Declined + Blocked).
- **Nhóm lỗi:**

| Nhóm | Ví dụ | Ai xử lý |
|---|---|---|
| Khách / thẻ | không đủ tiền, thẻ hết hạn, sai thông tin | Khách |
| Issuer từ chối | "do not honor", vượt hạn mức | Không xử lý được, có thể retry |
| Nghi gian lận | issuer nghi gian lận | Rủi ro |
| Xác thực | 3DS/OTP thất bại | Khách / sản phẩm |
| Kỹ thuật | timeout, lỗi connector, lỗi hệ thống | Payment Ops |
| PSP chặn | `router_declined`, FRM chặn | Rủi ro / cấu hình |

- **Grain:** attempt.
- **Luật & trường hợp biên:**
  - Nhóm lỗi suy ra từ `unified_code` / `error_code`, ánh xạ qua bảng `gateway_status_map` (cột `error_category`, `decision`). Mã nào không ánh xạ được thì vào nhóm "Chưa phân loại", và tỷ lệ của nhóm này phải được theo dõi.
  - Trong lake, tên nhóm: `customer_card`, `issuer`, `fraud_suspect`, `authentication`, `technical`, `psp_blocked` (PSP chặn), `unclassified` (Chưa phân loại). `gateway_status_map` không đủ để suy ra 6 nhóm (`error_category` gộp thẻ bị hạn chế với nghi gian lận), nên ánh xạ `(connector, mã lỗi)` → nhóm và soft/hard nằm ở `core.perf_error_group`, do tohaku sở hữu (S10); production thay các dòng bằng bảng mã thật của từng connector.
  - Mỗi nhóm đánh dấu thêm **soft** (retry có thể thành công) hay **hard** (retry vô ích).

### KPI-PERF-05 — Số lần thử trung bình mỗi đơn

- **Công thức:** số attempt đã gửi connector ÷ số đơn đã thử thanh toán. Xem kèm phân bố (1, 2, 3, ≥4 lần).
- **Grain:** intent.
- **Ý nghĩa:** tăng đột ngột thường là dấu hiệu một connector đang lỗi, hoặc có người đang dò thẻ (card testing).

### KPI-PERF-06 — Tỷ lệ rớt ở bước 3DS

- **Công thức:** số attempt có 3DS **không vượt qua xác thực** ÷ số attempt có 3DS (`authentication_type = three_ds`) đã có kết quả (vượt qua, thất bại hoặc bỏ ngang; attempt bị PSP chặn trước 3DS và attempt `pending` không tính).
- **Không vượt qua** gồm hai loại, báo cáo tách riêng:
  - **Thất bại:** `authentication_failed`.
  - **Bỏ ngang:** kẹt ở `authentication_pending` quá `three_ds_timeout_minutes` (biến dbt, mặc định 15 phút) kể từ lúc tạo chính lần thử đó, tính đến mốc cắt của lần chạy (00:00 giờ VN của ngày sau `as_of`). Lần thử trẻ hơn là `pending`: chưa kết thúc, chưa tính vào mẫu số. Trước go-live phải kiểm hạn 3DS thật của acquirer rồi chỉnh biến này.
- **Grain:** attempt.
- **Xem theo:** issuer, merchant, thiết bị/kênh. Hiện lake mới có `card_network` (BIN, issuer, quốc gia phát hành, thiết bị nằm trong `payment_method_data`, bị chặn ở `column-policy.yaml`; mở lại phụ thuộc SMT của S2).

---

## 6. Bài toán 2: Đối soát

**Vấn đề:** PSP ghi nhận một đằng, acquirer quyết toán một nẻo. Tiền lệch mà không phát hiện kịp thì thất thoát thật.
**Người dùng chính:** Tài chính / đối soát.
**Nguồn:** nguồn 1 (OLTP) và nguồn 2 (file settlement); nguồn 3 cho cam kết thời gian quyết toán.

### 6.1 Đối soát là ghép cái gì với cái gì

**Sự kiện tiền nội bộ** (phía PSP), mỗi sự kiện là một dòng cần ghép:

| Sự kiện | Lấy từ | Dấu |
|---|---|---|
| Capture thành công | bảng `captures` (hoặc attempt `charged` nếu không có dòng capture) | + |
| Refund thành công | bảng `refund` (`refund_status = success`) | − |
| Chargeback | bảng `dispute` (giai đoạn `dispute` trở đi) | − |

**Dòng file settlement** (phía acquirer): mỗi dòng là một sự kiện (quyết toán, hoàn, chargeback, phí…) kèm số tiền gộp (gross), phí và số tiền thực nhận (net).

**Khóa ghép:** connector + `connector_transaction_id` + loại sự kiện. Với refund dùng mã refund phía connector; với capture nhiều lần dùng mã capture phía connector.

**Trạng thái của mỗi sự kiện nội bộ sau khi ghép:**

| Trạng thái | Nghĩa |
|---|---|
| `matched` | Có trong file, khớp số tiền và tiền tệ |
| `matched_with_diff` | Có trong file nhưng lệch số tiền, lệch phí hoặc lệch tỷ giá |
| `pending` | Chưa có trong file nhưng **vẫn trong hạn** quyết toán (T+n theo cam kết) |
| `missing_in_file` | Chưa có trong file và **đã quá hạn** |

Ngoài ra, phía file còn có:
- `missing_internal`: dòng có trong file nhưng nội bộ không có.
- `duplicate`: một dòng xuất hiện nhiều lần.

**Ngày đến hạn quyết toán** = ngày sự kiện + số ngày cam kết của connector (nguồn 3).

```mermaid
sequenceDiagram
    participant OLTP as DB giao dịch PSP
    participant Acquirer as Acquirer
    participant Pipeline as Pipeline đối soát
    participant Finance as Đội tài chính

    OLTP-->>Pipeline: Capture, refund, chargeback nội bộ
    Acquirer-->>Pipeline: File settlement
    Pipeline->>Pipeline: Chuẩn hóa mã, loại sự kiện, tiền tệ, số tiền
    Pipeline->>Pipeline: Loại file gửi lại; đánh dấu dòng trùng
    loop Với từng sự kiện nội bộ
        Pipeline->>Pipeline: Ghép theo connector, mã tham chiếu, loại sự kiện
        alt Có dòng tương ứng và số liệu khớp
            Pipeline->>Pipeline: Ghi trạng thái matched
        else Có dòng nhưng số tiền, phí hoặc tỷ giá lệch
            Pipeline->>Pipeline: Ghi trạng thái matched_with_diff
        else Chưa thấy sự kiện trong settlement
            Pipeline->>Pipeline: Kiểm tra hạn quyết toán T+n
            alt Còn trong hạn
                Pipeline->>Pipeline: Ghi trạng thái pending
            else Đã quá hạn
                Pipeline->>Pipeline: Ghi trạng thái missing_in_file
            end
        end
    end
    loop Với dòng settlement không có sự kiện nội bộ
        Pipeline->>Pipeline: Ghi trạng thái missing_internal
    end
    Pipeline-->>Finance: Báo cáo khoản khớp, lệch, thiếu, trùng
```

### KPI-RECON-01 — Tỷ lệ khớp

- **Công thức:** số sự kiện `matched` ÷ số sự kiện nội bộ **đã đến hạn** quyết toán (tính đến ngày báo cáo). Tính cả theo **số lượng** và theo **giá trị**.
- **Grain:** sự kiện tiền.
- **Xem theo:** connector, ngày, loại sự kiện, merchant.
- **Luật & trường hợp biên:** sự kiện `pending` (chưa đến hạn) **không** tính vào mẫu số, vì chưa có lý do để coi là lệch.

### KPI-RECON-02 — Số tiền chưa khớp

- **Công thức:** tổng giá trị tuyệt đối (quy VND) của:
  - sự kiện `missing_in_file`;
  - dòng `missing_internal`;
  - **phần chênh** của `matched_with_diff`;
  - **phần thừa** của `duplicate`.
- **Xem theo:** loại lệch, connector.
- **Ý nghĩa:** đây là con số Tài chính quan tâm nhất: tổng tiền đang ở trạng thái "không rõ".

### KPI-RECON-03 — Tuổi khoản chưa khớp

- **Công thức:** với mỗi khoản lệch đang mở, tuổi = ngày báo cáo − ngày đến hạn quyết toán. Gom theo nhóm tuổi: **0–2**, **3–7**, **8–30**, **>30 ngày**. Báo cáo cả số lượng và số tiền trong từng nhóm.
- **Ý nghĩa:** khoản lệch càng cũ càng khó truy và khó đòi.

### KPI-RECON-04 — Số khoản lệch theo loại

- **Công thức:** đếm số khoản lệch và số tiền theo loại: `missing_in_file`, `missing_internal`, lệch số tiền, lệch phí, lệch tỷ giá, `duplicate`.
- **Xem theo:** connector, ngày.

### KPI-RECON-05 — Thời gian quyết toán thực tế

- **Công thức:** với sự kiện đã `matched`, số ngày = ngày quyết toán trong file − ngày sự kiện. Báo cáo **trung bình** và **p90**, so với cam kết (T+n) của connector. Kèm **tỷ lệ quyết toán trễ** = số sự kiện quyết toán sau ngày đến hạn ÷ số sự kiện đã matched.
- **Xem theo:** connector, card network, tháng.

### 6.2 Luật chung của đối soát

- **Không có ngưỡng chênh lệch** (tolerance) cho VND: lệch 1đ cũng là lệch. Với USD quy đổi, cho phép chênh do làm tròn tỷ giá, ngưỡng cấu hình được.
- **File gửi lại:** nếu acquirer gửi lại file cùng ngày cho cùng một connector, bản mới **thay thế** bản cũ, không cộng dồn. Còn một dòng xuất hiện hai lần **trong cùng một file**, hoặc ở hai file khác ngày, thì là `duplicate`.
- **Một capture có thể được quyết toán thành nhiều dòng**, nên việc ghép cho phép quan hệ nhiều-một.
- **Dữ liệu đến muộn:** kết quả đối soát của một ngày cũ **được phép thay đổi** khi file đến muộn. Báo cáo luôn ghi rõ "tính đến ngày …".
- **Kiểm tra độ chính xác của chính bước đối soát:** do dữ liệu là giả lập, generator ghi lại đáp án cho mọi khoản lệch đã cài vào. Pipeline phải bắt được **≥ 99%** số khoản lệch đã cài, và **tỷ lệ báo nhầm** (khoản pipeline báo lệch nhưng đáp án nói không lệch) phải **≤ 1%** (giả định A10). Đây là chỉ số chất lượng nội bộ, không phải KPI nghiệp vụ.

---

## 7. Bài toán 3: Phí & lợi nhuận

**Vấn đề:** PSP thu phí từ merchant và trả phí cho acquirer. Không đo thì không biết mình lãi hay lỗ ở đâu.
**Người dùng chính:** Kinh doanh / định giá, Ban lãnh đạo.
**Nguồn:** nguồn 1 (giao dịch), nguồn 2 (phí thực tế acquirer tính), nguồn 3 (biểu phí hợp đồng, tỷ giá).

### 7.1 Biểu phí

| Loại | Nội dung | Thay đổi theo thời gian? |
|---|---|---|
| **Biểu phí merchant** (MDR) | % trên giá trị + phí cố định mỗi giao dịch; có thể khác nhau theo card network và debit/credit | Có, theo hợp đồng |
| **Biểu phí connector** (chi phí của PSP) | Mỗi connector chọn một mô hình: **IC++** (interchange + scheme fee + markup) hoặc **blended** (một tỷ lệ gộp) | Có |
| **Phí phát sinh khác** | Phí chargeback mỗi vụ, phí refund nếu có | Có |

Mọi phép tính dùng **biểu phí có hiệu lực tại ngày sự kiện**.

### KPI-FEE-01 — Doanh thu phí (MDR)

- **Công thức:** với mỗi capture thành công: số tiền capture × MDR% + phí cố định, theo biểu phí merchant có hiệu lực. Cộng thêm phí chargeback thu từ merchant (nếu hợp đồng có).
- **Ngày quy về:** ngày capture.
- **Xem theo:** merchant, card network, tháng.
- **Luật & trường hợp biên:** khi refund, **MDR không hoàn lại** cho merchant (giả định phổ biến; cấu hình được theo hợp đồng).

### KPI-FEE-02 — Chi phí trả connector

- **Công thức:** tổng phí acquirer tính trên các sự kiện đã quyết toán, lấy từ **file settlement**: interchange + scheme fee + markup với IC++, hoặc phí gộp với blended.
- Sự kiện chưa có trong file: dùng **chi phí ước tính** theo biểu phí connector và đánh dấu là "ước tính". Khi file về thì thay bằng số thực tế.
- **Xem theo:** connector, card network, debit/credit, tháng.

### KPI-FEE-03 — Biên lợi nhuận

```mermaid
sequenceDiagram
    participant OLTP as DB giao dịch PSP
    participant MerchantTariff as Biểu phí merchant
    participant ConnectorTariff as Biểu phí connector
    participant Acquirer as File settlement
    participant Pipeline as Pipeline tính phí
    participant Business as Kinh doanh / định giá

    OLTP-->>Pipeline: Capture thành công và số tiền
    MerchantTariff-->>Pipeline: MDR có hiệu lực tại ngày capture
    Pipeline->>Pipeline: Tính doanh thu phí PSP
    alt Đã có settlement
        Acquirer-->>Pipeline: Phí thực tế connector đã tính
        Pipeline->>Pipeline: Dùng chi phí thực tế
    else Chưa có settlement
        ConnectorTariff-->>Pipeline: Biểu phí connector có hiệu lực
        Pipeline->>Pipeline: Ước tính chi phí, gắn nhãn ước tính
    end
    Pipeline->>Pipeline: Trừ chi phí và phí PSP chịu khỏi doanh thu phí
    Pipeline->>Pipeline: Tính biên lợi nhuận và biên % trên GMV
    Pipeline-->>Business: Báo cáo biên theo merchant, connector, network
```

- **Công thức:**
  - **Biên** = Doanh thu phí (FEE-01) − Chi phí connector (FEE-02) − phí phát sinh PSP chịu.
  - **Biên %** = Biên ÷ GMV.
- **Xem theo:** merchant, connector, card network, tháng.
- **Ý nghĩa:**
  - Biên âm theo merchant: cần đàm phán lại giá với merchant.
  - Biên thấp theo connector: cần chuyển routing sang connector rẻ hơn. Đây là nơi bài toán 3 nối với DS-1.

### KPI-FEE-04 — Chênh lệch phí so với hợp đồng

- **Công thức:** với mỗi sự kiện đã quyết toán: phí thực tế (file) − phí kỳ vọng (biểu phí connector). Báo cáo tổng chênh lệch, số giao dịch bị tính sai, và **danh sách chi tiết** để đi đòi lại tiền.
- **Xem theo:** connector, loại phí, tháng.
- **Liên quan:** cùng hiện tượng với "lệch phí" ở KPI-RECON-04. RECON-04 **phát hiện**, còn FEE-04 **định lượng** ảnh hưởng tài chính.

---

## 8. Bài toán 4: Refund & khiếu nại (mở rộng)

**Vấn đề:** chargeback cao thì merchant bị card scheme phạt hoặc cấm. Dispute quá hạn phản hồi là mất tiền oan.
**Người dùng chính:** Rủi ro & khiếu nại.
**Nguồn:** nguồn 1 (bảng `refund`, `dispute`), nguồn 2 (phí chargeback thực tế).

### KPI-DISP-01 — Tỷ lệ refund

- **Công thức:** tổng tiền refund thành công trong kỳ ÷ GMV trong kỳ. Kèm tỷ lệ theo số lượng.
- **Ngày quy về:** ngày refund (không phải ngày giao dịch gốc).
- **Xem theo:** merchant, ngành hàng, lý do refund.

### KPI-DISP-02 — Tỷ lệ chargeback so với ngưỡng

- **Công thức:** số chargeback (dispute ở giai đoạn `dispute` trở đi) **mở trong tháng** ÷ số giao dịch thẻ capture thành công **trong cùng tháng**, theo từng merchant và từng card network.
- **Ngưỡng:**
  - mức **cảnh báo**, mặc định 0,65%;
  - mức **vượt**, mặc định 0,9%.

  Đây là **tham số cấu hình** do mỗi scheme có chương trình và ngưỡng riêng; giá trị mặc định chỉ để minh họa.
- **Đầu ra:** danh sách merchant theo mức (bình thường / cảnh báo / vượt) và xu hướng 3 tháng gần nhất.
- **Luật & trường hợp biên:** `pre_dispute` (mới hỏi thông tin) **không** tính là chargeback.

### KPI-DISP-03 — Tỷ lệ thắng dispute

- **Công thức:** số vụ `dispute_won` ÷ số vụ đã có kết quả sau khi phản bác (`dispute_won` + `dispute_lost`).
- **Kèm theo:** tỷ lệ chấp nhận ngay = số vụ `dispute_accepted` ÷ tổng số vụ đã đóng.
- **Xem theo:** nhóm lý do (`connector_reason_code`), merchant, connector.

### KPI-DISP-04 — Dispute sắp quá hạn

- **Công thức:** số vụ đang mở (`dispute_opened`) có hạn phản hồi (`challenge_required_by`) trong **3 ngày** tới. Kèm số vụ đã `dispute_expired` trong kỳ (mất tiền vì không phản hồi).
- **Đầu ra:** danh sách công việc hằng ngày cho đội khiếu nại.

### KPI-DISP-05 — Tiền mất do dispute

- **Công thức:** tổng `dispute_amount` của các vụ `dispute_lost`, `dispute_accepted` và `dispute_expired`, cộng phí chargeback (từ file settlement).
- **Xem theo:** merchant, nhóm lý do, tháng.

---

## 9. Câu chuyện demo

Mỗi bài toán có ít nhất một "phát hiện" mà dashboard phải chỉ ra được. Các tình huống này sẽ được **cố ý cài vào dữ liệu giả** (tài liệu 05), kèm đáp án.

| Bài toán | Phát hiện | KPI chỉ ra |
|---|---|---|
| 1. Hiệu suất | Từ một ngày X, connector B từ chối nhiều thẻ JCB vào buổi tối. Retry sang connector A cứu được một phần doanh thu | PERF-01 theo connector × network × giờ; PERF-03 |
| 1. Hiệu suất | Một merchant bị dò thẻ (card testing): nhiều đơn giá trị nhỏ, nhiều lần thử, tỷ lệ thất bại cao | PERF-05, PERF-04 |
| 2. Đối soát | Connector C thường xuyên quyết toán trễ hơn cam kết | RECON-05 |
| 2. Đối soát | Một nhóm giao dịch bị tính phí hai lần | RECON-04, FEE-04 |
| 3. Phí | Một merchant lớn có biên lợi nhuận âm vì phần lớn giao dịch đi qua connector đắt nhất | FEE-03 |
| 4. Khiếu nại | Một merchant có tỷ lệ chargeback tăng dần qua 3 tháng, sắp vượt ngưỡng | DISP-02 |

---

## 10. Bài toán DS (giai đoạn sau)

KPI ở trên trả lời câu hỏi **"đã xảy ra gì"**. DS trả lời **"sẽ xảy ra gì, và nên làm gì"**. Giai đoạn này **chưa làm DS**, nhưng dữ liệu phải được chuẩn bị để sau này dùng được.

### 10.1 Ba bài toán ưu tiên

| | DS-1 Smart routing | DS-2 Phát hiện gian lận | DS-3 Phát hiện bất thường |
|---|---|---|---|
| **Dự đoán gì** | Xác suất attempt được Approved nếu gửi qua từng connector | Xác suất giao dịch là gian lận | Connector hoặc nhóm thẻ nào đang có tỷ lệ thành công tụt bất thường |
| **Lúc nào dự đoán** | Ngay trước khi gửi attempt | Ngay trước authorize | Liên tục, theo cửa sổ thời gian (POC: theo giờ, batch) |
| **Nhãn** | Kết quả attempt: Approved hay Declined. Có ngay | Dispute có lý do gian lận. **Đến sau 1–4 tháng** | Không cần nhãn |
| **Dữ liệu đầu vào chính** | Connector, BIN/issuer, network, số tiền, giờ, tỷ lệ thành công gần đây của connector | BIN, quốc gia thẻ so với quốc gia khách, fingerprint, số lần thử gần đây, số tiền, giờ, lịch sử của khách | Chuỗi PERF-01 theo connector × network theo giờ |
| **Dùng kết quả** | Chọn connector | Ghi điểm vào `fraud_check`; chặn qua `blocklist`; hoặc bắt 3DS | Cảnh báo Payment Ops |
| **Đo hiệu quả** | PERF-01, PERF-02 tăng bao nhiêu so với routing hiện tại | Bắt được bao nhiêu % gian lận ở mức báo nhầm chấp nhận được | Phát hiện được bao nhiêu sự cố đã cài, sau bao lâu |

**Để sau nữa:** tối ưu retry, dự báo rủi ro chargeback của merchant, dự báo dòng tiền settlement.

### 10.2 Phần dữ liệu cần chuẩn bị ngay từ bây giờ

| Yêu cầu | Vì sao |
|---|---|
| **Lưu lịch sử thay đổi**, không chỉ trạng thái cuối | Model phải học từ dữ liệu "như tại thời điểm ra quyết định". Nếu chỉ có trạng thái cuối, model sẽ "nhìn trộm tương lai" và cho kết quả ảo |
| **Giữ chi tiết từng attempt** | Smart routing và gian lận cần từng lần thử, không phải số tổng |
| **Gắn được nhãn đến muộn** | Nhãn gian lận đến sau vài tháng, phải nối ngược được về giao dịch gốc, và biết giao dịch nào đã đủ thời gian để có nhãn tin cậy |
| **Dữ liệu giả có quy luật** | Dữ liệu ngẫu nhiên thì model không học được gì. Phải cài quy luật (ví dụ gian lận tập trung ở một số BIN, quốc gia, khung giờ) và ghi lại đáp án |
| **Có đường ghi ngược về OLTP** | Bảng `fraud_check` và `blocklist` đã có sẵn trong schema |

> **Lưu ý khi trình bày với khách:** model học trên dữ liệu giả chỉ chứng minh **quy trình và kiến trúc chạy đúng**, không chứng minh được độ chính xác trên dữ liệu thật của khách.

---

## 11. Ngoài phạm vi

- Sức khỏe connector theo thời gian thực (streaming). Để sau; DS-3 làm theo batch trước.
- Đối soát với sao kê ngân hàng (nguồn thứ ba của đối soát ba bên).
- Payout cho merchant, ví điện tử, chuyển khoản, QR.
- Phễu checkout của merchant (khách bỏ đi trước khi thanh toán).
- Dữ liệu PaySim (xem `decisions/004`).

## 12. Câu hỏi còn mở

Không còn câu hỏi mở trong tài liệu này. Q1–Q5 đã chốt thành giả định A1–A5, Q6–Q10 thành A6–A10 (mục 4.1). Các câu hỏi về schema và dữ liệu nguồn nằm ở `04-oltp-schema-reference.md` §6.7.
