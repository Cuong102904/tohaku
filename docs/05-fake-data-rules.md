# 05 — Luật sinh dữ liệu giả

- **Trạng thái:** đã duyệt (2026-10-09). **Bổ sung 2026-10-12:** 14 case mới lấy từ khảo sát thực tế (`research/2026-10-10-mock-cases.md`), đánh dấu **[bổ sung]**; phần bổ sung đã duyệt (2026-10-12).
- **Ngày:** 2026-10-09
- **Đọc trước:** `02` (bài toán, KPI, giả định A1–A10), `03` (nguồn dữ liệu), `04` (bảng OLTP), `decisions/006` (kiến trúc).
- **Phạm vi tài liệu:** mô tả **dữ liệu nào được sinh ra và theo quy luật nào**. Không mô tả code. Mọi con số là **tham số mặc định**, sẽ đặt trong file cấu hình khi viết code và đổi được mà không sửa code. Nhãn nguồn gốc mặc định là **giả lập**, trừ khi ghi khác.

## Mục lục

1. [Mục đích và nguyên tắc](#1-mục-đích-và-nguyên-tắc)
2. [Khung thời gian và quy mô](#2-khung-thời-gian-và-quy-mô)
3. [Thực thể nền](#3-thực-thể-nền)
4. [Hành vi thanh toán](#4-hành-vi-thanh-toán)
5. [Refund](#5-refund)
6. [Dispute](#6-dispute)
7. [File settlement](#7-file-settlement)
8. [Bảng tham chiếu và các lần thay đổi trong năm](#8-bảng-tham-chiếu-và-các-lần-thay-đổi-trong-năm)
9. [Câu chuyện demo](#9-câu-chuyện-demo)
10. [Lỗi cố ý cài để kiểm tra pipeline](#10-lỗi-cố-ý-cài-để-kiểm-tra-pipeline)
11. [Quy luật cho DS](#11-quy-luật-cho-ds)
12. [Luật điền cột OLTP](#12-luật-điền-cột-oltp)
13. [Cơ chế sinh](#13-cơ-chế-sinh)
14. [File đáp án](#14-file-đáp-án)
15. [Kiểm tra chính generator](#15-kiểm-tra-chính-generator)
16. [Ước lượng khối lượng](#16-ước-lượng-khối-lượng)
17. [Chốt các câu hỏi mở của 04](#17-chốt-các-câu-hỏi-mở-của-04)
18. [Câu hỏi còn mở của tài liệu này](#18-câu-hỏi-còn-mở-của-tài-liệu-này)
19. [Ngoài phạm vi](#19-ngoài-phạm-vi)

---

## 1. Mục đích và nguyên tắc

Dữ liệu ngẫu nhiên thuần túy thì dashboard không phát hiện được gì, đối soát không có gì để bắt, DS không có gì để học. Tài liệu này là **kịch bản** cho bộ dữ liệu giả, trả lời 4 câu hỏi:

| Câu hỏi | Phần |
|---|---|
| Thế giới bình thường trông thế nào? | §2–§8 |
| Cố ý cài gì vào để demo? | §9, §11 |
| Cố ý làm hỏng gì để kiểm tra pipeline? | §10 |
| Sinh ra bằng cách nào, kiểm tra ra sao? | §12–§16 |
| **[bổ sung]** Nguồn ngoài OLTP và file settlement (fraud report, sao kê) | §7.4 |
| **[bổ sung]** Chịu tải lớn | §13.2 (chế độ stress) |

Nguyên tắc:

1. **Không dùng dữ liệu thẻ hay dữ liệu cá nhân thật.**
   - Không sinh số thẻ đầy đủ: chỉ có BIN giả và 4 số cuối.
   - Tên issuer, merchant, khách hàng đều hư cấu.
2. **Có quy luật và có đáp án.** Mọi thứ cố ý cài vào đều được ghi trong file đáp án (§14).
3. **Tái lập được.** Cùng seed và cùng cấu hình thì ra cùng dữ liệu, kể cả ID.
4. **Đi đúng vòng đời.** Mỗi thực thể được insert ở trạng thái đầu rồi update dần, để CDC thấy lịch sử (`decisions/006`).
5. **Generator đóng vai thế giới bên ngoài.**
   - Generator đóng vai PSP và acquirer. Nó chỉ ghi vào Postgres OLTP và bucket `landing/`, không đụng tới lake.
   - Pipeline chỉ thấy những gì hệ thống thật thấy.

---

## 2. Khung thời gian và quy mô

| Tham số | Mặc định | Ghi chú |
|---|---|---|
| Cửa sổ backfill | **2025-10-01 → 2026-09-30** (12 tháng, giờ VN) | A3. Cố định ngày để đáp án ổn định. Cửa sổ chứa 11/11, 12/12 và Tết Bính Ngọ (17/02/2026) |
| Chế độ live | Từ 2026-10-01 trở đi | §13 |
| Merchant | 30 merchant thật + 2 merchant test | A4 |
| Connector | Kestrel, Heron, Ibis | A4, `03` §3.1 |
| Số đơn trung bình | **3.000 đơn/ngày** | Trước khi áp mùa vụ (§4.1) |
| Số attempt trung bình mỗi đơn | ≈ 1,25 | Do retry (§4.6) |
| Tỷ trọng tiền tệ | 90% VND, 10% USD | A1. USD chỉ ở merchant bán xuyên biên giới (§3.1) |

**Cách đặt mốc thời gian trong kịch bản:** tài liệu ghi ngày tuyệt đối. Đổi cửa sổ thì các mốc dời theo, cùng khoảng cách tính từ đầu cửa sổ.

---

## 3. Thực thể nền

### 3.1 Merchant

| Thuộc tính | Quy luật |
|---|---|
| Phân nhóm | **Lớn:** 3 merchant, chiếm 50% số đơn. **Vừa:** 10 merchant, 35%. **Nhỏ:** 17 merchant, 15%. Trong mỗi nhóm, tỷ trọng giảm dần theo thứ hạng (merchant đầu nhóm lớn hơn merchant cuối nhóm khoảng 3 lần) |
| Ngành (MCC) | Lấy từ danh sách MCC công khai (`03` §4.5). Dùng khoảng 12 ngành hợp với thanh toán online ở Việt Nam: TMĐT tổng hợp, thời trang, điện tử, giao đồ ăn, gọi xe, du lịch, khách sạn, hàng không, hàng số (game, phần mềm), giáo dục, tiện ích (điện, nước, viễn thông), sách |
| Bán xuyên biên giới | 5 merchant (khách sạn, hàng không, du lịch, hàng số, 1 TMĐT) nhận cả USD. Tỷ trọng USD trong các merchant này được chỉnh để tổng toàn hệ thống ra 10% |
| Ngày bắt đầu hợp tác | 26 merchant bắt đầu trước cửa sổ. 4 merchant mới bắt đầu vào 2025-12-01, 2026-02-01, 2026-04-01 và 2026-06-01. Merchant mới có lượng đơn tăng dần trong 60 ngày đầu và được quyết toán T+7 trong 90 ngày đầu (§7) |
| Merchant test | 2 merchant có `merchant_profile.is_test = true`. Mỗi merchant khoảng 20 đơn/ngày, hành vi như merchant nhỏ. Mọi KPI phải loại hai merchant này (`02` §4.3) |
| Tên hiển thị | Tên hư cấu (`merchant_profile.display_name`). Tên trong OLTP bị mã hóa nên điền bytes giả (§12) |
| **[bổ sung]** Merchant của câu chuyện D7–D10 | Lấy từ 30 merchant sẵn có, không tăng tổng số. **D8:** merchant mới bắt đầu 2026-02-01. **D9:** một merchant nhỏ, khai MCC 7392 (tư vấn quản lý), ngành riêng chỉ merchant này có. **D10:** một merchant vừa ngành điện tử. Không trùng merchant của D2, D5, D6 |

### 3.2 Tài khoản connector và cấu hình định tuyến

| Bảng | Quy luật |
|---|---|
| `business_profile` | Mỗi merchant 1 profile. `routing_algorithm` lưu tỷ trọng định tuyến của merchant. Bật auto retry (`is_auto_retries_enabled`, tối đa 2 lần) |
| `merchant_connector_account` | Mỗi merchant có 2 hoặc 3 connector: 20 merchant có cả 3, 10 merchant có 2. Toàn hệ thống: Kestrel khoảng 45%, Heron 35%, Ibis 20% số attempt lần đầu. Ngoại lệ: merchant ở câu chuyện D5 (§9) đi qua Ibis 70% |
| Tài khoản test | 3 merchant thật có thêm một tài khoản `test_mode = true` (sandbox), khoảng 30 attempt/ngày mỗi merchant. Các attempt này phải bị loại khỏi KPI (`02` §4.3) |

### 3.3 Khách hàng và địa chỉ

| Thuộc tính | Quy luật |
|---|---|
| Khách hàng | Khách gắn với một merchant (`customers` có khóa `customer_id` + `merchant_id`). Khoảng 20% đơn là khách vãng lai, không có `customer_id` |
| Khách quay lại | Khoảng 60% đơn có khách đã từng mua ở merchant đó. Số lần mua mỗi khách theo phân phối đuôi dài: đa số 1–2 lần, một ít trên 20 lần |
| Địa chỉ thanh toán | Mỗi khách có 1 địa chỉ, khách vãng lai có địa chỉ theo đơn. Chỉ cột `country` mang ý nghĩa: 95% `VN` với merchant nội địa, tỷ lệ nước ngoài cao hơn ở merchant xuyên biên giới. Các cột cá nhân khác theo §12 |
| Thẻ của khách | Khách quay lại dùng lại thẻ cũ 80% số lần (cùng `fingerprint_id`) |

### 3.4 Thẻ và issuer

| Thuộc tính | Quy luật |
|---|---|
| Issuer | 12 ngân hàng Việt Nam **hư cấu** và 10 issuer nước ngoài hư cấu (Hàn Quốc, Nhật, Mỹ, Singapore, Trung Quốc, Úc, Thái Lan, Pháp, Anh, Đức) |
| BIN | Mỗi issuer có 2–6 BIN 6 chữ số **giả**, bắt đầu đúng tiền tố theo network: Visa `4`, Mastercard `51–55`, JCB `3528–3589`, NAPAS `9704`. Bảng BIN giả do generator tạo, có issuer, network, loại thẻ và quốc gia |
| Network | Visa 45%, Mastercard 30%, NAPAS 15%, JCB 10% |
| Nội địa / quốc tế | 80% thẻ do issuer Việt Nam phát hành. NAPAS luôn nội địa |
| Debit / credit | Visa và Mastercard nội địa: 55% credit. NAPAS: 100% debit. Thẻ quốc tế: 80% credit |
| Số thẻ | **Không sinh số đầy đủ.** Chỉ có BIN, 4 số cuối ngẫu nhiên, tháng/năm hết hạn. `fingerprint_id` là chuỗi giả, ổn định cho mỗi thẻ |

### 3.5 Bảng ánh xạ mã lỗi `gateway_status_map`

Generator nạp bảng này một lần lúc khởi tạo. **Mỗi connector có mã lỗi riêng:**
- Kestrel dùng mô tả dạng chữ, ví dụ "Refused: Not enough balance";
- Heron dùng mã dạng `card_declined/insufficient_funds`;
- Ibis dùng mã số 2 chữ số.

Chính sự khác nhau này là lý do cần bảng ánh xạ.

| Nhóm lỗi của `02` (PERF-04) | `error_category` (`04` §5.6) | `decision` | Số mã mỗi connector |
|---|---|---|---|
| Khách / thẻ | `issue_with_payment_method`, `processor_decline_incorrect_data` | `do_default` | 4 |
| Issuer từ chối | `soft_decline` (cho phép retry), `hard_decline` | `retry` / `do_default` | 3 |
| Nghi gian lận | `hard_decline` | `do_default` | 1 |
| Xác thực | `processor_decline_unauthorized` | `do_default` | 2 |
| Kỹ thuật | `processor_downtime` | `retry` | 2 |
| PSP chặn | `frm_decline` | `do_default` | 1 |

Mỗi connector có thêm **2 mã không có trong bảng ánh xạ**, chiếm khoảng 0,5% số lần từ chối. Chúng phải rơi vào nhóm "Chưa phân loại" của PERF-04 (§10.3).

### 3.6 Danh sách chặn `blocklist`

- Đầu cửa sổ có sẵn khoảng 300 `fingerprint_id` bị chặn.
- Khi một giao dịch bị dispute với lý do gian lận (§6), thẻ đó được thêm vào blocklist sau 1–3 ngày.
- Mọi attempt sau đó bằng thẻ trong blocklist đều thành `router_declined` (nhóm Blocked), không gửi tới connector.
- Câu chuyện D2 thêm thẻ vào blocklist ngay trong ngày (§9).

### 3.7 Bảng không sinh dữ liệu

`fraud_check` **để trống** trong POC (OQ-04-14). Giai đoạn DS sẽ ghi vào bảng này.

---

## 4. Hành vi thanh toán

### 4.1 Mùa vụ

Số đơn của một giờ = trung bình ngày × hệ số giờ × hệ số thứ × hệ số ngày đặc biệt × nhiễu ngẫu nhiên (±10%).

| Hệ số | Mặc định |
|---|---|
| Giờ trong ngày (giờ VN) | 0–5h: 0,2. 6–10h: 0,8. **11–13h: 1,6**. 14–18h: 1,0. **19–22h: 1,8**. 23h: 0,8. Chuẩn hóa để trung bình bằng 1 |
| Thứ | Thứ 2–5: 0,95. Thứ 6: 1,0. Thứ 7, CN: 1,15 |
| Ngày lương | Ngày 25 tới ngày 5 tháng sau: 1,15 |
| Sale lớn | 11/11, 12/12: **3,0**. 9/9, 10/10, Black Friday (28/11/2025): 1,8 |
| Tết | 7 ngày trước Tết: 1,3. Từ 2 ngày trước Tết tới mùng 4: 0,4. Hai tuần sau Tết: 1,1 |
| Theo ngành | Du lịch, khách sạn tăng 1,5 trong tháng 6–8. Giáo dục tăng 1,4 trong tháng 8–9 |
| Theo thời gian | Toàn hệ thống tăng 1%/tháng (tăng trưởng tự nhiên) |

### 4.2 Số tiền

Số tiền mỗi đơn theo **phân phối log-normal** theo ngành. VND làm tròn tới 1.000đ, USD tới cent.

| Ngành | Trung vị (VND) | Độ lệch |
|---|---|---|
| Giao đồ ăn, gọi xe | 120.000 | thấp |
| Thời trang, sách, tiện ích | 350.000 | trung bình |
| TMĐT tổng hợp | 450.000 | cao |
| Giáo dục, hàng số | 600.000 | cao |
| Điện tử | 3.500.000 | trung bình |
| Khách sạn, du lịch | 2.500.000 | cao |
| Hàng không | 4.000.000 | trung bình |

Đơn USD có trung vị $45 (hàng số) đến $180 (khách sạn, hàng không). Khoảng 2% đơn trên 10 triệu đồng, để có đủ mẫu cho khoảng ">10tr" (`02` §4.6).

### 4.3 Định tuyến

| Lần thử | Cách chọn connector | `routing_approach` |
|---|---|---|
| Lần đầu | Theo tỷ trọng của merchant (§3.2) | `rule_based_routing` (80%), `volume_based_routing` (20%, merchant có chia tải) |
| Retry tự động | Connector khác với lần trước, ưu tiên connector có tỷ lệ approve cao nhất cho network đó | `default_fallback` |
| Retry do khách | 50% giữ connector cũ, 50% đổi | `rule_based_routing` |
| Bị chặn | Không gửi connector | — (để trống) |

### 4.4 Tỷ lệ approve

Xác suất một attempt **đã gửi connector** được Approved = tỷ lệ gốc của connector + các điều chỉnh, kẹp trong khoảng 5%–98%.

| Thành phần | Mặc định |
|---|---|
| Tỷ lệ gốc | Kestrel 0,88. Heron 0,86. Ibis 0,82 |
| Theo network | NAPAS +0,03. Visa 0. Mastercard −0,01. JCB −0,03 |
| Thẻ quốc tế | −0,10 |
| Số tiền > 10 triệu | −0,05 |
| 0–5h sáng | −0,03 |
| Issuer × connector | Mỗi issuer có một connector "hợp" (+0,04) và một connector "không hợp" (−0,04). Đây là tín hiệu cho DS-1 (§11) |
| Giao dịch gian lận | −0,25 (issuer nghi ngờ) (§11) |
| Retry | Retry sau lỗi soft hoặc lỗi kỹ thuật: tỷ lệ bình thường. Retry sau lỗi hard: tỷ lệ × 0,2 |

Kết quả chung khoảng 85%, thẻ quốc tế thấp hơn khoảng 10 điểm.

### 4.5 Lý do từ chối

Khi attempt bị từ chối, nhóm lỗi được chọn theo bảng dưới, sau đó chọn một mã cụ thể của connector trong nhóm đó (§3.5).

| Nhóm | Tỷ trọng | Ghi chú |
|---|---|---|
| Khách / thẻ | 35% | Không đủ tiền chiếm phần lớn |
| Issuer từ chối | 32% | 60% là soft |
| Nghi gian lận | 8% | Cao hơn hẳn ở giao dịch gian lận (§11) |
| Kỹ thuật | 5% | Tăng vọt trong các sự cố ở §11 |
| Xác thực | — | Sinh ra ở bước 3DS (§4.6), không chọn ở đây |
| PSP chặn | — | Sinh ra từ blocklist (§3.6) |
| Chưa phân loại | ≈ 0,5% | Mã không có trong bảng ánh xạ (§3.5) |

Trạng thái attempt khi bị từ chối: `failure` (85%) hoặc `authorization_failed` (15%). Các cột `error_code`, `error_message`, `unified_code`, `unified_message` và `error_details` được điền nhất quán với mã đã chọn.

### 4.6 Vòng đời một đơn

**Vòng đời attempt** (mỗi mũi tên là một lần update):

| Nhánh | Các trạng thái | Thời gian giữa các bước |
|---|---|---|
| Không 3DS, capture tự động | `started` → `authorizing` → `charged` hoặc `failure` / `authorization_failed` | 1–5 giây |
| Có 3DS, capture tự động | `started` → `authentication_pending` → `authentication_successful` → `authorizing` → `charged` hoặc từ chối | Khách nhập OTP trong 20–90 giây |
| 3DS thất bại | `started` → `authentication_pending` → `authentication_failed` | 30–300 giây |
| 3DS bỏ dở | `started` → `authentication_pending` (dừng ở đây) | — (xem OQ-05-01) |
| Capture thủ công | … → `authorized` → (`capture_initiated` → `charged`) | Capture sau 2 giờ tới 5 ngày |
| Void | … → `authorized` → `void_initiated` → `voided` | 1–48 giờ |
| Bị chặn | `started` → `router_declined` | dưới 1 giây |
| Treo | `started` → `authorizing` → `pending` (dừng lâu) | §4.8 |

| Tham số | Mặc định |
|---|---|
| Tỷ lệ attempt có 3DS (`authentication_type = three_ds`) | NAPAS 100%. Visa/MC/JCB nội địa 70%. Thẻ quốc tế 50% |
| Rớt ở 3DS | 8% số attempt có 3DS: 60% `authentication_failed`, 40% bỏ dở |
| Cách capture (`capture_method`) | `automatic` 88%, `manual` 10%, `manual_multiple` 2% của toàn hệ thống, tập trung ở merchant du lịch và khách sạn |
| Trong số capture thủ công | **[bổ sung]** 86% capture, 8% void, 2% `capture_failed`, **4% zombie**: không capture cũng không void, attempt nằm mãi ở `authorized` và intent ở `requires_capture` (không dùng `expired`, §17) |
| `manual_multiple` | 2–3 lần capture, tổng đúng bằng số tiền đã authorize; mỗi lần là một dòng `captures`. Không sinh trường hợp capture thiếu (OQ-04-15) |

**Retry:**

| Tình huống | Hành vi |
|---|---|
| Lỗi soft hoặc lỗi kỹ thuật | 60% PSP tự retry sang connector khác ngay (`retry_type = auto_retry`), tối đa 2 lần |
| Mọi lỗi khác, hoặc retry tự động đã hết | 25% khách tự thử lại sau 1–10 phút (`manual_retry`), có thể bằng thẻ khác (30%) |
| Giới hạn | Tối đa **3 attempt** mỗi đơn, trừ câu chuyện D2 |

**Trạng thái đơn (`payment_intent.status`)** được update theo attempt đang hoạt động:

| Tình huống | `status` |
|---|---|
| Vừa tạo, chưa có attempt | `requires_payment_method` |
| Attempt đang chạy | `processing` |
| Đang chờ 3DS | `requires_customer_action` |
| Attempt bị từ chối, khách có thể thử lại | `requires_payment_method` |
| Đã authorize, chờ capture thủ công | `requires_capture` |
| Đã capture | `succeeded` |
| Đã void | `cancelled` |
| Hết lượt thử hoặc khách bỏ đi | `failed` |

`attempt_count`, `active_attempt_id` và `amount_captured` được update cùng lúc.

### 4.7 Đơn và attempt bất thường

| Loại | Tỷ lệ | Mô tả |
|---|---|---|
| `integrity_failure` | khoảng 50 attempt/năm | Số tiền connector trả về khác số tiền gửi đi |
| Không gửi được connector | Theo blocklist (§3.6) | `router_declined` |
| **[bổ sung]** Double charge | khoảng 500 cặp/năm | Khách bấm hai lần hoặc client retry sau timeout mà backend không chặn được. Sinh **2 `payment_intent` khác nhau**: cùng merchant, cùng khách (hoặc cùng vãng lai), cùng thẻ (`fingerprint_id`), cùng số tiền, cách nhau 2–60 giây, cả hai `charged`. Hậu quả: 60% merchant refund đơn thứ hai trong 1–5 ngày với lý do "trùng thanh toán"; 15% khách mở dispute nhóm "trùng tiền" sau 15–60 ngày; 25% không ai phát hiện. Cả hai đơn đều có dòng settlement, nên đối soát **khớp**: đây là lỗi đối soát không bắt được, phải phát hiện bằng phân tích |
| **[bổ sung]** Trạng thái bị lùi | khoảng 100 attempt/năm, chỉ Heron | Webhook đến lệch thứ tự: attempt đã `charged`, sau đó 1–30 phút có một update ghi đè thành `authorized`; intent quay về `requires_capture`, `amount_captured` giữ nguyên. Đây là mô phỏng bug của backend. CDC thấy chuỗi `charged → authorized`. File Heron vẫn có dòng `charge` cho attempt này |
| **[bổ sung]** Zombie auth | khoảng 3.500–4.000 attempt/năm | §4.6. Không có dòng settlement nào. Là doanh thu bị bỏ quên |

### 4.8 Attempt treo (A9)

- Khoảng **0,2%** attempt dừng ở `pending` hoặc `authorizing` do connector không phản hồi.
- 70% trong số đó được giải quyết sau 1–3 ngày (update sang `charged` hoặc `failure`). Như vậy có các update đến muộn để CDC và pipeline xử lý.
- 30% còn lại dừng hẳn tới cuối cửa sổ.

---

## 5. Refund

| Tham số | Mặc định |
|---|---|
| Tỷ lệ đơn có refund | 3% đơn đã capture, theo ngành: thời trang 6%, điện tử 4%, du lịch/khách sạn 5%, hàng số 1%, các ngành khác 2–3% |
| Thời điểm | 70% trong 7 ngày đầu, còn lại rải tới 30 ngày (phân phối mũ) |
| Refund một phần | 30% số refund, số tiền 20–80% đơn. 10% số đơn có refund một phần sẽ có thêm refund lần hai, tổng không vượt số đã capture |
| Vòng đời | Insert `pending` → update `success` (98%, sau 0–2 ngày) hoặc `failure` (2%) |
| Lý do (`refund_reason`) | Danh sách tự đặt: khách đổi ý, hàng lỗi, giao sai, hủy dịch vụ, trùng thanh toán |
| Mã phía connector | `connector_refund_id` theo kiểu của từng connector; `refund_arn` có khi `success` |
| Phí MDR | Không hoàn cho merchant (A6) |

---

## 6. Dispute

| Tham số | Mặc định |
|---|---|
| Tỷ lệ | **0,3%** đơn đã capture (chưa tính D6, giao dịch gian lận ở §11, và **[bổ sung]** dispute do double charge ở §4.7 và của D8) |
| Thời điểm mở | 15–120 ngày sau capture. Vì vậy các tháng cuối cửa sổ có ít dispute hơn: đây là hiện tượng nhãn đến muộn |
| Có bước `pre_dispute` | 25% số vụ. Trong đó 60% chuyển sang `dispute` sau 5–15 ngày, 40% kết thúc `dispute_cancelled` |
| Hạn phản hồi (`challenge_required_by`) | Ngày mở + 7 tới 10 ngày |
| Kết quả ở giai đoạn `dispute` | Chấp nhận ngay (`dispute_accepted`) 30%. Phản bác (`dispute_challenged`) 60%, rồi thắng 35% hoặc thua 25% sau 30–75 ngày. Không phản hồi kịp (`dispute_expired`) 10% |
| Không sinh | `pre_arbitration`, `arbitration`, `dispute_reversal` (§17) |
| Mã lý do | Bộ mã tự đặt khoảng 10 mã, mỗi mã có nhóm (gian lận, không nhận được hàng, hàng không đúng mô tả, trùng tiền, chưa hoàn tiền, hủy thuê bao) và cờ "là gian lận". Mỗi connector viết mã theo kiểu riêng |
| Số tiền | Bằng số đã capture (95%) hoặc một phần (5%) |
| Ghi vào OLTP | Insert khi mở; update `dispute_stage` và `dispute_status` theo từng bước, cập nhật `modified_at`. CDC giữ lại lịch sử (OQ-04-10) |

**Tiền đi kèm dispute** (dùng ở §7):
- `pre_dispute` không có dòng tiền.
- Khi sang giai đoạn `dispute`, acquirer trừ tiền chargeback và thu phí chargeback.
- Nếu thắng, tiền được hoàn lại; phí không được hoàn.

---

## 7. File settlement

### 7.1 Sự kiện nào sinh dòng nào

| Sự kiện nội bộ | Ngày quyết toán | Kestrel (`Type`) | Heron (`reporting_category`) | Ibis (mã sự kiện tự đặt) |
|---|---|---|---|---|
| Capture thành công | T + n | `Settled` | `charge` | thanh toán, `CR` |
| Refund `success` | T + n (T = ngày success) | `Refunded` | `refund` | hoàn tiền, `DR` |
| Chargeback (vào giai đoạn `dispute`) | T + 1 | `Chargeback` | `dispute` | chargeback, `DR` |
| Phí chargeback | Cùng ngày với chargeback | `Fee` | `fee` | phí, `DR` |
| Thắng dispute | T + 1 | `ChargebackReversed` | `dispute_reversal` | hoàn chargeback, `CR` |
| **[bổ sung]** Giữ ký quỹ (rolling reserve) | Cùng ngày với dòng capture | `ReserveAdjustment` (âm) | — | — |
| **[bổ sung]** Trả ký quỹ | Ngày giữ + 90 ngày | `ReserveAdjustment` (dương) | — | — |
| Chuyển tiền cuối batch | Cuối mỗi file | `MerchantPayout` | (gộp theo `automatic_payout_id`) | rút tiền |

- **n (ngày làm việc):**
  - Kestrel 1, Heron 2, Ibis 3;
  - **merchant mới: 7 trong 90 ngày đầu**.
- Ngày làm việc là thứ 2 tới thứ 6, trừ ngày nghỉ lễ Việt Nam trong bảng lịch của generator (OQ-05-02).
- Không có ngày quyết toán vào ngày nghỉ. Dòng rơi vào ngày nghỉ được dồn sang ngày làm việc kế tiếp.
- **[bổ sung] Rolling reserve (chỉ Kestrel):** merchant trong **180 ngày đầu** hợp tác bị giữ **10%** gross mỗi ngày, trả lại sau 90 ngày. Tiền giữ làm `MerchantPayout` nhỏ hơn gross − phí, và **không phải** lệch phí. Áp cho 4 merchant mới (§3.1), trong đó có D8.
- **[bổ sung] Cut-off theo UTC (chỉ Heron):** Heron tính ngày giao dịch theo **UTC**, tức ngày của Heron bắt đầu lúc 07:00 giờ VN. Capture từ 00:00 tới 06:59 giờ VN được Heron xếp vào ngày hôm trước rồi mới cộng T + 2. Đây là luật cố định, không phải lỗi: đối soát ghép theo khóa thì khớp, nhưng so tổng theo ngày VN thì lệch. Không ghi vào `recon_breaks`.

### 7.2 Số tiền, phí, tỷ giá

| Mục | Quy luật |
|---|---|
| Phí | Tính theo `connector_cost` có hiệu lực tại ngày giao dịch: tỷ lệ % + phí cố định. Làm tròn tới đơn vị nhỏ nhất của tiền tệ |
| Tách phí (Kestrel) | Tổng phí chia thành interchange, scheme fee, markup theo các khoảng ở `03` §4.3. Ba phần cộng lại đúng bằng tổng phí, phần lẻ do làm tròn dồn vào markup |
| Giao dịch USD | Kestrel ghi gross bằng USD, net bằng VND, `Exchange Rate` = tỷ giá chuyển khoản Vietcombank ngày giao dịch trừ chênh lệch 100 bps (giả lập). Heron và Ibis ghi theo tiền tệ gốc, không có tỷ giá |
| Dấu và đơn vị | Theo đúng format từng connector (`03` §3.2): Kestrel tách cột Debit/Credit, Heron đơn vị lớn và gross âm cho refund/dispute, Ibis minor unit không dấu kèm `CR`/`DR` |
| **[bổ sung]** Interchange downgrade (Kestrel) | Capture muộn hơn **48 giờ** sau authorize (capture thủ công muộn, attempt treo được giải quyết muộn ở §4.8) bị tính interchange **× 1,5**. Tổng phí cao hơn biểu phí `connector_cost`, nhưng có lý do. Ghi vào `recon_breaks` với loại `fee_downgrade`, nhóm "lệch có giải thích", tách khỏi "lệch phí" ở §10.1 |
| Khóa ghép | `connector_transaction_id` của attempt có dạng riêng cho từng connector: Kestrel 16 ký tự chữ và số, Heron `ch_` + 24 ký tự, Ibis 17 ký tự chữ và số |

**[bổ sung 2026-12-10]** Phí refund bằng 0; phí chargeback lấy từ `connector_cost.chargeback_fee_minor`; payout Ibis tách một dòng mỗi tiền tệ. Nguồn và lý do: `decisions/012`.

### 7.3 Đóng gói và giao file

| Mục | Quy luật |
|---|---|
| Số file | Mỗi connector **một file mỗi ngày làm việc**, tên theo `03` §3.2 |
| Batch | Kestrel: `Batch Number` tăng 1 mỗi file. Heron: một `automatic_payout_id` cho mỗi merchant mỗi ngày. Ibis: mỗi file là một batch |
| Footer Ibis | Đủ các dòng `SF`, `SC`, `RF`, `RC`, `FF`, với số dòng và tổng tiền đúng |
| Giờ giao | 06:00 sáng (giờ VN) ngày quyết toán, vào `landing/<connector>/` |
| File chia nhiều phần | Một số ngày (§10.2), file được chia thành 2 phần. Kestrel và Heron thêm hậu tố `_part<N>`. Ibis dùng số thứ tự ở giữa tên: `STL-<yyyymmdd>.<NN>.002.CSV` với `NN` = 01, 02 (quy ước của ta) |

**[bổ sung 2026-12-10]** Heron dùng **một `automatic_payout_id` cho mỗi ngày quyết toán và mỗi tiền tệ**, trả về tài khoản PSP, thay cho "mỗi merchant mỗi ngày" ở bảng trên (payout theo merchant chỉ đúng khi acquirer trả thẳng cho merchant, và khi đó tiền không về tài khoản PSP). Chi tiết: `decisions/013`.

### 7.4 [bổ sung] Nguồn bổ sung: fraud report và sao kê ngân hàng

Hai nguồn này không có trong OLTP và không có trong file settlement. Chúng được sinh để có dữ liệu cho chỉ số giám sát của card scheme và cho đối soát ba bên. KPI cho hai nguồn này **chưa có** trong `02`, làm ở giai đoạn sau. Nhãn: **giả lập**.

**Fraud report (kiểu TC40 / SAFE).** Issuer báo một giao dịch là gian lận, không nhất thiết kèm chargeback.

| Mục | Quy luật |
|---|---|
| File | Một file CSV mỗi ngày cho cả 3 connector: `landing/fraud_reports/fraud_report_<YYYY-MM-DD>.csv` |
| Cột | `report_id`, `connector`, `connector_transaction_id`, `card_network`, `report_date`, `transaction_date`, `fraud_type` (bộ mã tự đặt: thẻ bị mất cắp, thẻ giả, chiếm tài khoản, khác), `amount`, `currency` |
| Giao dịch nào có report | 70% giao dịch gian lận đã capture (§11.2, D7, D8), báo sau **5–60 ngày** kể từ capture, tức thường sớm hơn dispute. 30% trong số có report **không bao giờ** có dispute |
| Thêm cho D6 | §9 |
| Chỉ số dùng nó | Tỷ lệ kiểu Visa VAMP theo merchant theo tháng = (số fraud report + số dispute) / số giao dịch đã quyết toán. Ngưỡng tham khảo **1,5%**. Là tham số, chỉ để demo; phải kiểm lại theo chương trình hiện hành của Visa trước khi trình bày với khách |

**Sao kê ngân hàng.** Tài khoản ngân hàng của PSP nhận tiền từ acquirer.

| Mục | Quy luật |
|---|---|
| File | Một file CSV mỗi ngày làm việc: `landing/bank_statement/bank_statement_<YYYY-MM-DD>.csv` |
| Mỗi dòng là | Một khoản tiền về từ một connector, ứng với **một batch** của file settlement (Kestrel: `Batch Number`; Heron: `automatic_payout_id`; Ibis: một file) |
| Cột | `statement_date`, `value_date`, `amount` (VND), `currency`, `counterparty` (tên connector), `description` (chứa mã batch) |
| Thời điểm | Ngày quyết toán + 0 hoặc 1 ngày làm việc |
| Lỗi cài | Mỗi năm: 3 khoản bị **trừ phí chuyển khoản** 11.000đ; 2 khoản **không về**; 2 lần **hai batch gộp làm một** khoản; 5 khoản có `description` **bị cắt** còn 12 ký tự đầu, làm mã batch không đọc được. Ghi vào đáp án `bank_breaks` (§14) |

**[bổ sung 2026-12-10]** Một dòng sao kê cho mỗi `(connector, batch, tiền tệ)` có payout dương, kể cả USD (cột `amount` theo đơn vị lớn của tiền tệ, không chỉ VND); khoảng 750–900 dòng mỗi năm. Batch có payout không dương không có dòng sao kê. Chi tiết: `decisions/013`.

---

**[bổ sung 2026-12-10]** Lát A chỉ sinh fraud ground truth tối thiểu (tập F_d, F_nd, file fraud report với `amount` ở minor unit); bộ sinh gian lận đầy đủ cho DS để lát sau. Chi tiết: `decisions/012`.

## 8. Bảng tham chiếu và các lần thay đổi trong năm

Mục đích là để SCD2 có việc để làm: phí của giao dịch tháng 2 phải tính theo biểu phí tháng 2, không theo biểu phí hiện tại.

| Bảng | Giá trị ban đầu | Thay đổi trong cửa sổ |
|---|---|---|
| `merchant_pricing` | MDR nội địa 2,2–3,0%, quốc tế 3,0–3,5% (`03` §4.2). Merchant lớn ở mức thấp, merchant nhỏ ở mức cao | **2026-01-01:** merchant D5 được giảm MDR còn 2,0% nội địa / 2,6% quốc tế. **2026-04-01:** 3 merchant vừa được điều chỉnh giá |
| `connector_cost` | Theo `03` §4.3. Chi phí Ibis theo từng card scheme, chưa phụ thuộc vùng thẻ (Napas 1,55%, Visa 2,10%, Mastercard 2,20%, JCB 2,45%; xem `decisions/015`) | **2026-03-01:** Heron tăng markup thêm 0,10 điểm |
| `merchant_profile` | §3.1 | **2026-06-01:** một merchant nhỏ được nâng lên nhóm vừa |
| `fx_rate` | Tỷ giá chuyển khoản Vietcombank **thật** cho từng ngày trong cửa sổ (`03` §4.1, nhãn **thật**). Ngày không có giá dùng giá ngày làm việc gần nhất trước đó | — |
| `mcc` | Toàn bộ danh sách công khai (nhãn **thật**) | — |

Các bảng tham chiếu được sinh **trước** file settlement (`03` §4.6). Mỗi lần thay đổi là một dòng mới có `effective_from`, và dòng cũ được đóng bằng `effective_to`.

---

## 9. Câu chuyện demo

Mỗi câu chuyện có **tiêu chí nghiệm thu**: con số mà dashboard phải cho ra. Nếu không ra, hoặc là generator sai, hoặc là pipeline sai.

| # | Câu chuyện | Cách cài | Tiêu chí nghiệm thu |
|---|---|---|---|
| **D1** | Heron từ chối nhiều thẻ JCB buổi tối | Từ **2026-05-01**, xác suất approve của attempt JCB qua Heron lúc 18–23h nhân với **0,65** (từ khoảng 0,8 xuống khoảng 0,52). Mã lỗi chủ yếu là "do not honor" (soft). Retry tự động sang Kestrel thành công theo tỷ lệ bình thường | PERF-01 của JCB × Heron × 18–23h sau 1/5 thấp hơn trước 1/5 từ 25 tới 32 điểm. Các khung giờ khác, network khác và connector khác không đổi (±2 điểm). PERF-03 tăng rõ ở nhóm này |
| **D2** | Merchant nhỏ bị dò thẻ | **2026-07-14 tới 16**, một merchant nhỏ nhận khoảng 6.000 attempt số tiền 10–20 nghìn đồng, từ khoảng 400 thẻ (15 attempt mỗi thẻ), phần lớn vào ban đêm. 90% bị từ chối với lỗi khách/thẻ. Từ trưa 15/7, các thẻ đó bị thêm vào blocklist, nên attempt sau đó thành `router_declined` | PERF-05 của merchant này trong 3 ngày trên 10 (bình thường dưới 1,3). PERF-04 có nhóm "PSP chặn" tăng vọt từ 15/7 |
| **D3** | Ibis quyết toán trễ | Từ **2026-03-01**, tỷ lệ dòng Ibis về muộn hơn T+3 tăng đều mỗi tháng, tới 25% ở tháng 9. Dòng trễ về ở T+5 tới T+7 | RECON-05 của Ibis: tỷ lệ trễ tháng 2 dưới 2%, tháng 9 trong khoảng 22–28%. p90 tháng 9 từ 5 ngày trở lên |
| **D4** | Tính phí hai lần | **2026-06-18 và 19**, 150 dòng `Settled` trong file Kestrel có phí gấp đôi (cả 3 thành phần) | RECON-04 "lệch phí" của Kestrel có 150 khoản trong 2 ngày đó. FEE-04 chỉ ra chênh lệch đúng bằng tổng phí của 150 dòng |
| **D5** | Merchant lớn lỗ | Merchant lớn thứ 2: 40% giao dịch là thẻ quốc tế, 70% đi qua Ibis. Từ **2026-01-01** được giảm MDR (§8) | FEE-03 của merchant này dương trước 1/1, **âm** từ 1/1 |
| **D6** | Chargeback tăng dần | Một merchant vừa (thời trang) có tỷ lệ chargeback theo tháng mở: 0,3% (tháng 5) → 0,5% (tháng 6) → 0,8% (tháng 7) → 1,0% (tháng 8) → 1,0% (tháng 9). Các dispute thêm vào có thời gian mở ngắn (15–30 ngày) để kịp hiện trong cửa sổ | DISP-02: merchant này ở mức "cảnh báo" ở tháng 7, "vượt" ở tháng 8 và 9 |
| **D6** **[bổ sung]** | (phần thêm) Fraud report | Tháng 8–9, merchant D6 có thêm fraud report bằng 0,6% số giao dịch, phần lớn không kèm dispute | Tỷ lệ kiểu VAMP (§7.4) của merchant này vượt 1,5% ở tháng 8 và 9, trong khi DISP-02 chỉ ở mức 1,0% |
| **D7** **[bổ sung]** | Dò thẻ rải qua nhiều merchant | **2026-04-10 tới 20**. Khoảng 3.000 thẻ thuộc 3 dải BIN giả được thử ở **20 merchant** (không gồm merchant D2), mỗi thẻ 1–3 attempt mỗi merchant, số tiền 10–20 nghìn đồng. Mỗi merchant không quá 15 attempt dò mỗi giờ, nên nhìn từng merchant gần như bình thường. 85% bị từ chối với lỗi khách/thẻ. **30% số thẻ được duyệt quay lại sau 30–90 ngày** với giao dịch gian lận số tiền lớn (tính vào tập §11.2) | Tỷ lệ từ chối của từng merchant trong 10 ngày tăng dưới 2 điểm. Ở cấp toàn hệ thống, 3 dải BIN xuất hiện ở ít nhất 15 merchant. Giao dịch quay lại có trong `fraud_labels` loại `enumeration_followon` |
| **D8** **[bổ sung]** | Merchant bust-out | Merchant mới bắt đầu **2026-02-01** (§3.1), đi qua Kestrel và Heron. Tuần 1–8 bình thường. Tuần 9–12 (**2026-03-29 tới 04-25**) khối lượng **× 10**, giá trị đơn **× 3**, 60% thẻ quốc tế, không có refund. **Ngừng hẳn** từ 2026-04-26. Sau đó 8% giao dịch của tuần 9–12 bị dispute gian lận, mở sau 30–120 ngày, và có fraud report (§7.4) | Tỷ lệ dispute theo tháng giao dịch của tháng 4 trên 5%. Từ tháng 6, tổng tiền Kestrel trả cho merchant này **âm** (chargeback lớn hơn tiền ký quỹ còn giữ, §7.1) |
| **D9** **[bổ sung]** | Transaction laundering | Merchant khai MCC 7392 (tư vấn). Từ **2026-06-01**, ngoài khách thật còn có khoảng 150 đơn/ngày giá trị 300 nghìn tới 1,2 triệu, 60% thẻ quốc tế, 35% vào 0–5h sáng; dispute nhóm "không nhận được hàng" 1,5% | Từ tháng 6, giá trị đơn trung vị và tỷ trọng đơn ban đêm của merchant này lệch hẳn so với trước tháng 6; tỷ trọng thẻ quốc tế từ dưới 5% lên trên 40% |
| **D10** **[bổ sung]** | Đáo hạn thẻ tín dụng | Merchant điện tử. Khoảng 40 thẻ **tín dụng nội địa**, mỗi thẻ mỗi tháng một giao dịch số tiền tròn ngay dưới hạn mức: 9.900.000, 19.900.000 hoặc 29.900.000đ, vào **ngày 20–25**. Luôn được duyệt, không refund, không dispute. Mô phỏng theo mô tả trên báo chí Việt Nam về quẹt thẻ khống; chưa có nguồn xác nhận hình thức này qua cổng online | 40 thẻ đó lặp lại ít nhất 6 tháng tại merchant này; trên 90% giao dịch của chúng rơi vào ngày 20–25 và có số tiền kết thúc bằng 900.000 |

Các câu chuyện không chồng lên nhau: khác merchant, khác connector hoặc khác thời gian. Riêng D1 và D3 cũng là sự cố cho DS-3 (§11). **[bổ sung]** D7 dùng chung merchant với các câu chuyện khác nhưng chỉ thêm attempt dò thẻ, không đổi hành vi gốc của merchant; khung 10–20/4 không trùng D2. Không cài lỗi đối soát §10.1 vào giao dịch của D8.

---

## 10. Lỗi cố ý cài để kiểm tra pipeline

### 10.1 Lỗi đối soát

Số sự kiện tiền cả năm khoảng 950 nghìn (§16). Cài khoảng **0,5%**, tức khoảng **4.700 khoản**, chia theo loại:

| Loại (`02` §6.1) | Tỷ trọng | Cách cài |
|---|---|---|
| `missing_in_file` | 25% | Sự kiện nội bộ có, nhưng không bao giờ có dòng trong file |
| `missing_internal` | 10% | File có dòng với `external_ref` không tồn tại trong OLTP |
| Lệch số tiền | 15% | Gross trong file lệch 1.000 tới 50.000đ (hoặc 1–500 cent) so với nội bộ |
| Lệch phí | 15% | Phí trong file khác phí kỳ vọng từ 5% tới 50%. Không tính D4 |
| Lệch tỷ giá | 10% | Chỉ ở dòng USD của Kestrel. `Exchange Rate` lệch vượt ngưỡng làm tròn |
| `duplicate` trong cùng file | 15% | Một dòng xuất hiện 2 lần trong một file |
| `duplicate` giữa hai file | 10% | Dòng đã quyết toán xuất hiện lại trong file của ngày khác |

- Mỗi loại chia đều cho 3 connector, trừ lệch tỷ giá (chỉ Kestrel), rải đều trong năm.
- Không cài lỗi vào các dòng thuộc câu chuyện D3, D4.
- Mục tiêu A10: pipeline bắt ≥99% số khoản trên (cộng 150 khoản của D4), và báo nhầm ≤1%.
- **[bổ sung]** Ba thứ sau **không** được tính là lỗi khi đo A10, nếu pipeline báo chúng là lệch thì là báo nhầm: tiền ký quỹ (§7.1), lệch ngày do cut-off UTC của Heron (§7.1), double charge (§4.7). Interchange downgrade (§7.2) phải được báo ở nhóm "lệch có giải thích", không ở nhóm "lệch phí".

### 10.2 Lỗi file

| Tình huống | Số lần trong năm | Pipeline phải làm (`decisions/006`) |
|---|---|---|
| File đến muộn 1–2 ngày | 6 (2 mỗi connector) | Nạp bình thường, chạy lại đối soát cho ngày đó |
| File gửi lại y hệt | 6 | Bỏ qua (trùng `file_hash`) |
| Bản sửa cho cùng batch | 3 (1 mỗi connector), mỗi bản sửa khoảng 10 dòng | Bản mới thay trọn batch |
| File bị cắt cụt | 2: Ibis 1 (footer không khớp số dòng/tổng tiền), Kestrel 1 (mất phần cuối, dòng `MerchantPayout` không khớp tổng các dòng) | Từ chối cả file. Hôm sau có bản đầy đủ gửi lại |
| Dòng hỏng (số tiền không đọc được, thiếu cột) | khoảng 50 dòng, rải trong năm | Cô lập dòng hỏng, nạp phần còn lại |
| File chia 2 phần | 3 ngày (1 mỗi connector) | Nạp đủ cả 2 phần |
| **[bổ sung]** Sai đơn vị tiền ×100 | 1 lần: file Ibis ngày **2026-08-07**, mọi dòng VND có số tiền nhân 100 (acquirer hiểu nhầm VND có 2 chữ số lẻ). Footer vẫn khớp với các dòng sai. Bản sửa cho cùng batch đến ngày hôm sau | Kiểm tra độ hợp lý của số tiền phát hiện được; bản sửa thay trọn batch |

### 10.3 Lỗi chất lượng dữ liệu OLTP

| Tình huống | Số lượng | Kiểm tra |
|---|---|---|
| Attempt mồ côi (không có intent) | khoảng 150 | Test quan hệ, mức warn |
| Refund trỏ tới attempt không tồn tại | khoảng 30 | Test quan hệ, mức warn |
| Attempt `integrity_failure` | khoảng 50 | Hiện trên báo cáo chất lượng dữ liệu (`02` §4.4) |
| Mã lỗi không có trong bảng ánh xạ | ≈ 0,5% số lần từ chối | Nhóm "Chưa phân loại" của PERF-04 |
| Attempt qua tài khoản `test_mode` và merchant test | §3.1, §3.2 | Bị loại khỏi mọi KPI |
| **[bổ sung]** Trạng thái bị lùi | khoảng 100 (§4.7) | Lịch sử CDC có bước lùi trạng thái; trạng thái hiện tại không khớp với file settlement |

Các kịch bản sự cố hạ tầng (kill Debezium, snapshot lại cả bảng, event cũ đến muộn) là **test của pipeline**, không phải dữ liệu, nên không nằm ở đây.

---

## 11. Quy luật cho DS

Chưa làm DS ở POC, nhưng dữ liệu phải có sẵn quy luật (`02` §10).

### 11.1 DS-1 Smart routing

Tín hiệu đã cài ở §4.4:
- tỷ lệ approve khác nhau theo connector × network × nội địa/quốc tế;
- mỗi issuer có connector hợp và không hợp (±4 điểm);
- câu chuyện D1.

Một model biết chọn connector theo BIN/issuer sẽ tăng được PERF-01 so với định tuyến theo tỷ trọng.

### 11.2 DS-2 Gian lận

| Tham số | Giao dịch gian lận | Giao dịch bình thường |
|---|---|---|
| Tỷ lệ | **0,2%** số đơn (khoảng 2.200 đơn/năm) | — |
| Thuộc 5 BIN "rủi ro" | 40% | 1% |
| Quốc gia thẻ khác quốc gia địa chỉ | 70% | 8% |
| Lúc 0–5h sáng | 45% | 6% |
| Khách mới hoặc vãng lai | 80% | 40% |
| Số tiền | Khoảng 3 lần trung vị của ngành | Như §4.2 |
| Tỷ lệ approve | Thấp hơn 0,25 (§4.4) | Như §4.4 |

- **Nhãn:** 60% giao dịch gian lận đã capture bị dispute với mã lý do "gian lận", mở sau 30–120 ngày.
- Các vụ này được cộng thêm vào dispute ở §6, và thẻ bị đưa vào blocklist (§3.6).
- Như vậy giao dịch gian lận của 2–3 tháng cuối phần lớn **chưa có nhãn**. Đây là đúng thực tế mà DS phải xử lý.
- Cờ "giao dịch này là gian lận" thật sự chỉ nằm trong file đáp án.
- Câu chuyện D2 là tấn công dò thẻ, không có dispute. Nó được ghi riêng trong đáp án.
- **[bổ sung]** Giao dịch gian lận còn có fraud report (§7.4), thường đến sớm hơn dispute. Nhãn từ fraud report là nhãn sớm nhưng thiếu: 30% vụ có report không bao giờ có dispute.
- **[bổ sung]** Tập gian lận được cộng thêm: giao dịch quay lại của D7 và giao dịch tuần 9–12 của D8. Đáp án ghi riêng loại của từng nhóm.

### 11.3 DS-3 Phát hiện bất thường

Các sự cố cần phát hiện, đều ghi trong đáp án:

| Sự cố | Thời gian | Biểu hiện |
|---|---|---|
| D1 | Từ 2026-05-01, 18–23h hằng ngày | Approve JCB qua Heron giảm |
| D3 | Từ 2026-03-01 | Ibis quyết toán trễ dần |
| S1 | 2025-12-12, 20:00–22:00 | Kestrel lỗi kỹ thuật: 40% attempt lỗi `processor_downtime`, rơi đúng ngày sale lớn |
| S2 | 2026-02-03, 09:00–13:00 | Ibis từ chối Mastercard: approve giảm còn 50% |
| S3 | 2026-08-20, 14:00–15:00 | Heron timeout: 30% attempt bị treo rồi được giải quyết sau 1 ngày |

---

## 12. Luật điền cột OLTP

Áp dụng cho 13 bảng ở `04`.

| Loại cột | Luật |
|---|---|
| Cột dùng cho KPI/luồng POC (khoảng 161 cột, `04` §5) | Điền theo quy luật ở §3–§8 |
| Cột còn lại, cho phép `NULL` | Để `NULL` |
| Cột còn lại, `NOT NULL` | Một giá trị hằng số hợp lệ cho mỗi bảng (đúng enum, đúng kiểu) |
| Cột mã hóa (BYTEA), gồm tên merchant, thông tin cá nhân của khách, địa chỉ | Nếu cho phép `NULL` thì để `NULL`. Nếu `NOT NULL` thì điền bytes ngẫu nhiên. Không bao giờ chứa dữ liệu đọc được. Các cột này bị loại ngay tại Debezium |
| `created_at`, `modified_at` | Theo **đồng hồ mô phỏng** (§13), không theo giờ máy. `modified_at` đổi ở mỗi lần update |
| `payment_method_data` (JSON) | Thông tin thẻ: BIN, 4 số cuối, network, issuer, loại thẻ, quốc gia phát hành, tháng/năm hết hạn. Theo cấu trúc thông tin thẻ bổ sung của Hyperswitch. Tên trường kiểm lại khi viết code (OQ-05-03). Không có tên chủ thẻ |
| `browser_info`, `client_source`, `payment_channel` | `NULL` (OQ-04-16, ngoài phạm vi) |
| ID | Dạng giống Hyperswitch: `pay_` + 20 ký tự cho đơn, `attempt_id` = `payment_id` + `_` + số thứ tự lần thử, `ref_…`, `dp_…`, `cus_…`, `mca_…`, `pro_…`. Định dạng kiểm lại khi viết code (OQ-05-04) |
| Tiền | Minor unit. VND không có phần lẻ, USD 2 chữ số |

---

## 13. Cơ chế sinh

### 13.1 Đồng hồ mô phỏng

- Generator có một **đồng hồ mô phỏng** và một hàng đợi sự kiện sắp theo thời gian. Mỗi sự kiện (tạo đơn, đổi trạng thái attempt, refund, dispute…) là một lần insert hoặc update.
- Các sự kiện được ghi vào Postgres **đúng thứ tự thời gian mô phỏng**, nên CDC thấy đúng thứ tự (`lsn` tăng theo thời gian nghiệp vụ).
- Thời gian nghiệp vụ nằm ở `created_at` / `modified_at`. Thời điểm ghi thật (`source_ts` của CDC) **khác** thời gian nghiệp vụ trong chế độ backfill. Pipeline phải dùng cột nghiệp vụ cho báo cáo và `lsn` cho thứ tự.
- Có thể gom nhiều sự kiện vào một giao dịch DB để chạy nhanh, nhưng mỗi thay đổi vẫn là một sự kiện CDC riêng.

### 13.2 Hai chế độ

| Chế độ | Đồng hồ | Dùng khi |
|---|---|---|
| **Backfill** | Chạy nhanh hết mức qua 12 tháng của cửa sổ | Dựng dữ liệu lịch sử. Mục tiêu dưới 2 giờ trên máy local |
| **Live** | Theo giờ thật (khoảng 2 đơn/phút), có thể tăng tốc N lần | Demo dữ liệu chảy vào gần real-time |
| **[bổ sung] Stress** | Chạy nhanh hết mức qua một khoảng ngắn (mặc định: một ngày 11/11) | Kiểm tra pipeline chịu tải. Ghi vào **Postgres và bucket riêng**, không trộn với dữ liệu backfill |

**[bổ sung] Tham số chế độ stress:**

| Tham số | Mặc định | Mục đích |
|---|---|---|
| Hệ số khối lượng | × 50 số đơn (khoảng 450 nghìn đơn trong ngày 11/11, đỉnh khoảng 40 nghìn đơn/giờ lúc 19–22h) | Đẩy Debezium, Kafka, sink và Trino tới giới hạn |
| Số merchant | × 10 (300 merchant), giữ tỷ trọng các nhóm của §3.1 | Nhiều merchant ghi cùng lúc |
| Cập nhật dồn dập | 1% số attempt có 20–50 update trong 1 giây (trạng thái và `modified_at` đổi liên tục) | CDC phải giữ đủ và đúng thứ tự từng thay đổi |
| File settlement | Một file Kestrel khoảng 2 triệu dòng; 3 connector giao file **cùng một phút** | Nạp file lớn và nhiều file đồng thời |

Luật hành vi (§4–§7) giữ nguyên, chỉ đổi quy mô. Chế độ stress không có câu chuyện demo và không có lỗi cài; đáp án chỉ có `run_info` và số dòng đã sinh mỗi bảng để đối chiếu.

### 13.3 File settlement

- File được sinh từ **sổ sự kiện của chính generator** (sự thật), không đọc lại từ OLTP. Nhờ vậy, lỗi cài vào file độc lập với OLTP.
- Mỗi file có "giờ giao" (§7.3, §10.2). File được thả vào `landing/` theo đúng thứ tự giờ giao:
  - backfill: thả dần theo đồng hồ mô phỏng;
  - live: thả đúng giờ.

### 13.4 Dừng và chạy tiếp

- Generator lưu điểm dừng: thời điểm mô phỏng, trạng thái bộ sinh số ngẫu nhiên, các thực thể đang dở dang.
- Chạy lại thì tiếp tục từ điểm dừng, không sinh trùng.
- Muốn sinh lại từ đầu thì xóa OLTP, `landing/` và đáp án rồi chạy với cùng seed. Kết quả giống hệt.

---

## 14. File đáp án

File đáp án nằm **ngoài lake**, trong một thư mục riêng của generator. Pipeline **không bao giờ đọc** thư mục này. Chỉ bước kiểm tra (so kết quả pipeline với đáp án) mới đọc. Định dạng CSV.

| File | Một dòng là | Nội dung chính |
|---|---|---|
| `run_info` | Một lần chạy | Seed, mã băm cấu hình, phiên bản generator, cửa sổ thời gian |
| `scenarios` | Một câu chuyện hoặc sự cố | Mã (D1–D6, S1–S3), phạm vi (merchant, connector, network, giờ), thời gian bắt đầu và kết thúc, tiêu chí nghiệm thu (§9) |
| `recon_breaks` | Một khoản lệch đã cài | Connector, `external_ref`, loại sự kiện, loại lệch, số tiền chênh, mã câu chuyện nếu có (D4) |
| `file_events` | Một tình huống file | Tên file, loại (muộn, gửi lại, bản sửa, cắt cụt, chia phần, dòng hỏng), số dòng bị ảnh hưởng |
| `dq_planted` | Một dòng lỗi OLTP đã cài | Bảng, khóa, loại lỗi |
| `fraud_labels` | Một đơn gian lận | `payment_id`, `merchant_id`, kiểu gian lận (§11.2, D2, **[bổ sung]** D7, D8), có bị dispute không, **[bổ sung]** có fraud report không |
| **[bổ sung]** `duplicate_charges` | Một cặp double charge | Hai `payment_id`, khoảng cách giây, hậu quả (refund, dispute, không ai phát hiện) |
| **[bổ sung]** `bank_breaks` | Một lỗi cài trong sao kê | Ngày, connector, mã batch, loại (trừ phí, không về, gộp batch, mô tả bị cắt), số tiền chênh |

**[bổ sung]** Các file sẵn có nhận thêm loại mới: `scenarios` có D7–D10 và zombie auth; `recon_breaks` có `fee_downgrade`; `file_events` có `unit_x100`; `dq_planted` có `status_regression`.

---

## 15. Kiểm tra chính generator

Trước khi đưa dữ liệu cho pipeline, generator tự kiểm tra rằng dữ liệu sinh ra **đúng như cấu hình**. Phần này tách riêng với test của pipeline.

| Kiểm tra | Ngưỡng chấp nhận |
|---|---|
| Số đơn trung bình mỗi ngày | 3.000 ± 5% |
| Tỷ trọng network, tiền tệ, connector | ± 2 điểm % so với cấu hình |
| Tỷ lệ approve theo connector | ± 1 điểm % |
| Tỷ lệ refund, dispute, gian lận | ± 10% (tương đối) |
| Mỗi câu chuyện D1–D6 | Đạt tiêu chí nghiệm thu ở §9 khi tính thẳng từ sổ sự kiện |
| Số lỗi đã cài | Đúng bằng số đã cấu hình |
| Không có dữ liệu thật | Không có cột nào chứa số thẻ đầy đủ; mọi BIN nằm trong bảng BIN giả |
| **[bổ sung]** Mỗi câu chuyện D7–D10 | Đạt tiêu chí nghiệm thu ở §9 khi tính thẳng từ sổ sự kiện |
| **[bổ sung]** Ký quỹ | Tổng giữ trừ tổng trả của mỗi merchant bằng số dư ký quỹ cuối cửa sổ |
| **[bổ sung]** Chế độ stress | Số đơn sinh ra đúng hệ số khối lượng ± 5% |

---

## 16. Ước lượng khối lượng

Ước lượng cho 12 tháng với tham số mặc định:

| Bảng / nguồn | Số dòng |
|---|---|
| `payment_intent` | khoảng 1,1 triệu |
| `payment_attempt` | khoảng 1,4 triệu |
| `captures` | khoảng 50 nghìn (chỉ `manual_multiple`) |
| `refund` | khoảng 30 nghìn |
| `dispute` | khoảng 4–5 nghìn |
| `customers` | khoảng 300 nghìn |
| `address` | khoảng 500 nghìn |
| `merchant_account`, `business_profile`, `merchant_connector_account` | dưới 100 mỗi bảng |
| `gateway_status_map` | khoảng 50 |
| `blocklist` | khoảng 2 nghìn |
| Sự kiện CDC (insert và update) | khoảng 6–8 triệu |
| Dòng settlement (3 connector) | khoảng 1 triệu, trong khoảng 750 file |
| **[bổ sung]** Fraud report | khoảng 2 nghìn dòng, 365 file |
| **[bổ sung]** Sao kê ngân hàng | khoảng 750 dòng, 250 file |
| **[bổ sung]** Chế độ stress (một lần chạy) | khoảng 450 nghìn đơn, 3–4 triệu sự kiện CDC, một file khoảng 2 triệu dòng |

Với khối lượng này, toàn bộ dữ liệu chiếm vài GB và chạy thoải mái trên máy local (`decisions/006`).

---

## 17. Chốt các câu hỏi mở của 04

| Câu hỏi | Quyết định |
|---|---|
| OQ-04-01 Merchant test | Dùng `merchant_profile.is_test` |
| OQ-04-02 Ngành hàng | Dùng `merchant_profile.mcc` |
| OQ-04-06 Mã lý do dispute | Bộ mã tự đặt có nhóm và cờ "là gian lận" (§6), nhãn giả lập |
| OQ-04-07 `NULL` ở `retry_type`, `test_mode`, attempt không có connector | `test_mode` luôn có giá trị. Attempt `router_declined` không có connector, đúng với thực tế. `retry_type` để `NULL` ở lần thử đầu |
| OQ-04-08 `expired`, `capture_review` | **Không sinh**, ngoài phạm vi POC |
| OQ-04-09 `dispute_reversal` | **Không sinh** ở `dispute_stage`. Lưu ý: dòng `dispute_reversal` trong file Heron là chuyện khác, nó là tiền hoàn lại khi thắng dispute (§7.1) |
| OQ-04-10 Lịch sử dispute bị ghi đè | Generator update `dispute_stage` theo từng bước; CDC giữ lại lịch sử |
| OQ-04-15 `partial_charged*` | **Không sinh** trong POC. Capture nhiều lần luôn đủ tổng (§4.6) |
| OQ-04-16 Thiết bị/kênh | Ngoài phạm vi POC; các cột để `NULL` |

Các câu hỏi về **cách tính KPI** (OQ-04-03, 04, 05, 11, 12, 13, 14) để cho tài liệu mô hình gold.

---

## 18. Câu hỏi còn mở của tài liệu này

| Mã | Câu hỏi | Đề xuất tạm |
|---|---|---|
| OQ-05-01 | Attempt 3DS bỏ dở dừng ở `authentication_pending` mãi mãi sẽ bị tính là "treo" theo A9. Có nên tách riêng không? | Tài liệu mô hình gold quyết định. Generator vẫn sinh như §4.6 |
| OQ-05-02 | Bảng ngày nghỉ lễ Việt Nam 2025–2026 lấy từ đâu | Nhập tay theo thông báo chính thức của Chính phủ, ghi nguồn khi viết code |
| OQ-05-03 | Tên trường chính xác trong JSON thông tin thẻ của Hyperswitch | **Đã chốt (2026-10-13):** theo `AdditionalCardInfo` trong `crates/api_models/src/payments.rs`, JSON dạng `{"card": {...}}`; chi tiết ở plan simulator lát 1, mục "Ghi chú đã xác minh" |
| OQ-05-04 | Định dạng chính xác của các loại ID Hyperswitch | **Đã chốt (2026-10-13):** `<tiền tố>_` + 20 ký tự `[0-9a-zA-Z]` (`crates/common_utils/src/consts.rs`); `attempt_id` = `payment_id` + `_` + số thứ tự |
| **[bổ sung]** OQ-05-05 | KPI cho fraud report (kiểu VAMP) và đối soát với sao kê chưa có ID trong `02` | Bổ sung vào `02` khi làm giai đoạn 2; hiện chỉ sinh dữ liệu |
| **[bổ sung]** OQ-05-06 | Ngưỡng VAMP và thời hạn auth của Visa/Mastercard có nhiều số liệu mâu thuẫn giữa các nguồn | Để là tham số; kiểm lại theo tài liệu chính thức của scheme trước khi demo |
| **[bổ sung]** OQ-05-07 | Số attempt/đơn đo được 1,08 (lát 1, seed 42) trong khi §2 ghi ≈ 1,25; tỷ lệ ở §4.6 chỉ cho ra ≈ 1,08; zombie đo được 5.243/năm so với ước lượng 3.500–4.000 ở §4.7 | Tạm giữ luật §4.6, sửa con số ước lượng ở §2/§4.7/§16 khi duyệt lại `05` |

---

## 19. Ngoài phạm vi

- QR / chuyển khoản, thanh toán tại quầy (`decisions/005`).
- Biểu phí IC++ chi tiết cho mọi connector (chỉ Kestrel tách phí, `03` §3.2).
- Bảng `fraud_check` (§3.7) và các trạng thái ở §17.
- Dữ liệu cho bài toán 5 (sức khỏe connector real-time), ngoài các sự cố S1–S3.
- **[bổ sung]** Các case cần IP hoặc thiết bị (chiếm tài khoản, triangulation, lạm dụng khuyến mãi), vì §17 đã chốt các cột này để `NULL` (OQ-04-16). Danh sách và nguồn ở `research/2026-10-10-mock-cases.md`.
- **[bổ sung]** Các trạng thái `partial_charged*`, `pre_arbitration`, `arbitration`, `expired` vẫn không sinh (§17), dù thực tế có.
