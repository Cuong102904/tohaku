# 05 — Luật sinh dữ liệu giả

- **Trạng thái:** bản đơn giản, chờ duyệt. Sau khi duyệt sẽ viết bản chi tiết (từng tham số, phân phối, định dạng đáp án).
- **Ngày:** 2026-10-09
- **Đọc trước:** `02` (bài toán, KPI, giả định A1–A10), `03` (nguồn dữ liệu), `04` (bảng OLTP), `decisions/006` (kiến trúc).

## 1. Tài liệu này để làm gì

Dữ liệu ngẫu nhiên thuần túy thì dashboard không phát hiện được gì, đối soát không có gì để bắt, DS không có gì để học. Tài liệu này là **kịch bản** cho bộ dữ liệu giả, trả lời 4 câu hỏi:

1. **Thế giới bình thường trông thế nào** (§2–§5).
2. **Cố ý cài gì vào để demo** (§6).
3. **Cố ý làm hỏng gì để kiểm tra pipeline** (§7).
4. **Sinh ra bằng cách nào để chạy lại được** (§9).

Nguyên tắc:

- **Không dùng dữ liệu thẻ hay dữ liệu cá nhân thật.** BIN, tên, email đều là giả.
- **Mọi con số dưới đây là tham số**, để trong file cấu hình, đổi được mà không sửa code. Giá trị ở đây là mặc định đề xuất, nhãn **giả lập** trừ khi ghi khác.
- **Có quy luật và có đáp án.** Mọi thứ cố ý cài vào đều được ghi lại trong file đáp án.
- **Tái lập được.** Cùng seed và cùng cấu hình thì ra cùng dữ liệu.

## 2. Quy mô

| Mục | Mặc định | Ghi chú |
|---|---|---|
| Khoảng thời gian | 12 tháng, kết thúc ở ngày chạy backfill | A3 |
| Merchant | 30 merchant thật + 2 merchant test | A4. Merchant test có giao dịch nhưng phải bị loại khỏi KPI (`02` §4.3) |
| Connector | 3: Kestrel, Heron, Ibis | A4, `03` §3.1 |
| Số đơn (intent) | Trung bình khoảng **3.000 đơn/ngày**, ngày cao điểm gấp 3 | Tổng khoảng 1,1 triệu đơn và 1,4 triệu attempt. Đủ cho DS, vẫn nhẹ cho máy local |
| Tiền tệ | 90% VND, 10% USD (merchant bán xuyên biên giới) | A1 |

## 3. Thực thể nền

| Thực thể | Quy luật chính |
|---|---|
| **Merchant** | 3 merchant lớn chiếm khoảng 50% số đơn, 10 merchant vừa, 17 merchant nhỏ. Mỗi merchant có MCC, segment, ngày bắt đầu hợp tác và biểu phí riêng. Vài merchant mới bắt đầu trong năm (để có luật T+7 với merchant mới) |
| **Connector** | Mỗi merchant có tỷ trọng định tuyến riêng. Tổng chung khoảng Kestrel 45%, Heron 35%, Ibis 20% |
| **Khách hàng** | Khách quay lại nhiều lần (có lịch sử), cộng một phần khách mới. Tên và email giả |
| **Thẻ** | BIN **giả** gắn với issuer và quốc gia giả. Tỷ trọng: Visa 45%, Mastercard 30%, NAPAS 15%, JCB 10%. Khoảng 80% thẻ nội địa, 20% quốc tế |
| **Biểu phí, tỷ giá** | Theo `03` §4: MDR 2,2–3,0% (nội địa) và 3,0–3,5% (quốc tế); chi phí connector theo `connector_cost`; tỷ giá Vietcombank thật |

## 4. Hành vi bình thường

| Chủ đề | Quy luật mặc định |
|---|---|
| **Mùa vụ** | Cao điểm 11–13h và 20–22h, thấp 1–6h. Cuối tuần cao hơn. Ngày lương (25 tới 5 tháng sau) cao hơn. Sale lớn (11/11, 12/12) gấp 3. Tết giảm mạnh rồi tăng lại |
| **Số tiền** | Phân phối lệch phải (log-normal) theo ngành: phần lớn đơn từ 100 nghìn tới 1 triệu đồng, một ít đơn trên 10 triệu |
| **Tỷ lệ approve** (trên attempt đã gửi connector) | Khoảng 85% chung. Kestrel cao nhất, Ibis thấp nhất. Thẻ quốc tế thấp hơn thẻ nội địa khoảng 10 điểm |
| **Lý do từ chối** | Không đủ tiền nhiều nhất, sau đó là "do not honor", xác thực thất bại, thẻ hết hạn/sai thông tin, nghi gian lận, lỗi kỹ thuật |
| **3DS** | Khoảng 70% attempt đi qua 3DS (NAPAS luôn có OTP). Khoảng 8% rớt ở bước này (`KPI-PERF-06`) |
| **Retry** | Khoảng 30% đơn bị từ chối được thử lại, tối đa 3 lần. Phần lớn retry chuyển sang connector khác |
| **Capture** | 90% capture tự động. 10% capture thủ công, trong đó một phần nhỏ capture nhiều lần (để có dòng `captures`). Khoảng 1% bị void |
| **Attempt treo** | Khoảng 0,2% attempt kẹt ở trạng thái "Đang xử lý" quá 24 giờ (A9) |
| **Refund** | Khoảng 3% đơn đã capture, phần lớn trong 7 ngày, kéo dài tới 30 ngày. Khoảng 30% là refund một phần, 2% refund thất bại |
| **Dispute** | Khoảng 0,3% đơn đã capture (dưới ngưỡng cảnh báo 0,65% của A7). Mở sau 15–120 ngày. Kết quả: chấp nhận 30%, thắng 35%, thua 25%, quá hạn 10%. Một phần có `pre_dispute` trước |

## 5. Settlement và phí

- Mỗi capture, refund, chargeback **thành công** sinh một dòng trong file settlement của connector tương ứng, vào ngày **T+n**:
  - Kestrel T+1;
  - Heron T+2;
  - Ibis T+3;
  - riêng merchant mới là T+7 trong 90 ngày đầu.
- n tính theo **ngày làm việc**.
- Phí trong file = phí kỳ vọng theo `connector_cost`. Khi có lệch thì đó là lệch được cài (§7).
- Giao dịch USD quy đổi theo tỷ giá Vietcombank ngày giao dịch, cộng chênh lệch tỷ giá của acquirer (giả lập).
- Bảng tham chiếu được sinh **trước**, file settlement được sinh **sau** (`03` §4.6).

## 6. Sáu câu chuyện demo (cài cố ý, có đáp án)

Theo `02` §9:

| # | Câu chuyện | Cách cài (mặc định) | KPI phải chỉ ra |
|---|---|---|---|
| D1 | Heron từ chối nhiều thẻ JCB buổi tối | Từ đầu tháng thứ 8, JCB qua Heron lúc 18–23h có tỷ lệ approve giảm từ ~85% xuống ~55%. Retry sang Kestrel cứu được khoảng một nửa | PERF-01 theo connector × network × giờ; PERF-03 |
| D2 | Một merchant nhỏ bị dò thẻ (card testing) | 3 ngày liên tiếp, hàng nghìn attempt dưới 20 nghìn đồng, ít thẻ nhưng nhiều lần thử, khoảng 90% bị từ chối | PERF-05, PERF-04 |
| D3 | Ibis quyết toán trễ | Từ tháng thứ 6, tỷ lệ dòng Ibis về sau T+3 tăng dần, tới khoảng 25% về ở T+5–T+7 | RECON-05 |
| D4 | Tính phí hai lần | Một nhóm khoảng 150 giao dịch trong file Kestrel của 2 ngày liên tiếp bị tính phí gấp đôi | RECON-04, FEE-04 |
| D5 | Merchant lớn lỗ | Một merchant lớn có MDR ưu đãi thấp, nhưng phần lớn giao dịch là thẻ quốc tế đi qua Ibis (đắt nhất), nên biên lợi nhuận âm | FEE-03 |
| D6 | Chargeback tăng dần | Một merchant có tỷ lệ chargeback 0,3% → 0,5% → 0,8% → 1,0% trong 4 tháng cuối: qua mức cảnh báo rồi vượt ngưỡng | DISP-02 |

## 7. Lỗi cố ý cài để kiểm tra pipeline (có đáp án)

| Nhóm | Loại | Mục đích |
|---|---|---|
| **Đối soát** (`02` §6.1) | `missing_in_file`, `missing_internal`, lệch số tiền, lệch phí, lệch tỷ giá, `duplicate` (trong cùng file và giữa hai file khác ngày) | Đo A10: bắt ≥99% số khoản đã cài, báo nhầm ≤1% |
| **File** | File đến muộn, file gửi lại y hệt, file bản sửa cho cùng batch, file bị cắt cụt (tổng kiểm soát ở footer không khớp), dòng hỏng (số tiền không đọc được) | Kiểm tra nạp file idempotent, quarantine, từ chối file (`decisions/006`) |
| **Chất lượng dữ liệu OLTP** | Một tỷ lệ nhỏ dòng "mồ côi": attempt không có intent, refund không có attempt; attempt ở trạng thái `integrity_failure` | Kiểm tra test quan hệ (mức warn) và dashboard "Data trust" |

Tổng số khoản lệch đối soát được cài: khoảng **0,5%** số sự kiện tiền, chia đều theo loại và connector để mỗi loại đủ mẫu.

Các kịch bản sự cố hạ tầng (kill Debezium, snapshot lại cả bảng, event cũ đến muộn) là **test của pipeline**, không phải dữ liệu, nên không nằm ở đây.

## 8. Quy luật cho DS (dữ liệu chuẩn bị sẵn, chưa làm DS)

Theo `02` §10:

| Bài toán | Quy luật cài vào |
|---|---|
| DS-1 Smart routing | Tỷ lệ approve thật sự khác nhau theo connector × network × BIN × giờ, nên chọn connector đúng sẽ tăng tỷ lệ thành công |
| DS-2 Gian lận | Khoảng 0,2% giao dịch là gian lận. Tập trung ở vài BIN giả, quốc gia thẻ khác quốc gia khách, 0–5h sáng, khách mới, số tiền cao. Khoảng 60% giao dịch gian lận bị dispute với lý do gian lận sau 30–120 ngày; đây là **nhãn đến muộn** |
| DS-3 Phát hiện bất thường | D1 và D3 đóng vai sự cố cần phát hiện, cộng thêm 2–3 sự cố ngắn (vài giờ) ở các connector khác |

Nhãn gian lận thật (giao dịch nào được sinh ra là gian lận) chỉ nằm trong file đáp án. Pipeline chỉ thấy những gì hệ thống thật thấy, tức là dispute.

## 9. Cách sinh

- **Sinh theo dòng thời gian, không insert thẳng trạng thái cuối.** Vì ta dùng CDC (`decisions/006`), mỗi thực thể phải đi qua đúng vòng đời. Ví dụ attempt: insert `started` → update `authorized` → update `charged`; vài ngày sau mới insert refund. Có vậy Debezium mới thấy lịch sử.
- **Hai chế độ:**
  - **backfill:** phát lại nhanh 12 tháng quá khứ theo thứ tự thời gian;
  - **live:** chạy liên tục để demo dữ liệu chảy vào gần real-time.
- **Generator đóng vai "thế giới bên ngoài"** (PSP và acquirer). Nó chỉ ghi vào Postgres OLTP và bucket `landing/`, không đụng vào lake (`decisions/006`).
- **File đáp án nằm ngoài lake**, để pipeline không "nhìn trộm". Bước kiểm tra so kết quả pipeline với đáp án.
- **Seed cố định**; mọi dòng có nhãn nguồn gốc theo `03` §1.1.

## 10. Chốt các câu hỏi mở liên quan tới việc sinh dữ liệu

| Câu hỏi | Đề xuất |
|---|---|
| OQ-04-01 Merchant test | Dùng `merchant_profile.is_test` (`03` §4.4) |
| OQ-04-02 Ngành hàng | Dùng `merchant_profile.mcc` |
| OQ-04-06 Mã lý do dispute | Generator dùng một bộ mã tự đặt có cột "là gian lận", ghi nhãn giả lập |
| OQ-04-07 `NULL` ở `retry_type`, `test_mode`, attempt không có connector | Generator luôn điền `test_mode`. Attempt `router_declined` (Blocked) không có connector, đúng với thực tế. `retry_type` để `NULL` ở lần thử đầu |
| OQ-04-08 `expired`, `capture_review` | **Không sinh**, ghi "ngoài phạm vi POC" |
| OQ-04-09 `dispute_reversal` | **Không sinh** |
| OQ-04-10 Lịch sử dispute bị ghi đè | Generator update `dispute_stage` theo thời gian; CDC giữ lại lịch sử |
| OQ-04-15 `partial_charged*` | **Không sinh** trong POC |
| OQ-04-16 Thiết bị/kênh | Ngoài phạm vi POC |

Các câu hỏi về **cách tính KPI** (OQ-04-03, 04, 05, 11, 12, 13, 14) để cho tài liệu mô hình gold.

## 11. Ngoài phạm vi

- QR / chuyển khoản, thanh toán tại quầy (`decisions/005`).
- Biểu phí IC++ chi tiết theo từng thành phần cho mọi connector (chỉ Kestrel tách phí, `03` §3.2).
