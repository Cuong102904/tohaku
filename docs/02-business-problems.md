# 02 — Các bài toán nghiệp vụ

> **Mục đích:** trả lời câu hỏi *"dữ liệu này dùng để làm gì?"*: ai trong PSP cần biết điều gì, và đo bằng con số nào.
> **Trạng thái:** **bản đơn giản, chờ duyệt.** Bản này chỉ nêu ý chính. Sau khi duyệt, bản chi tiết sẽ bổ sung công thức, luật tính cho từng KPI và các trường hợp biên.
> **Đọc trước:** [01-payment-basics.md](01-payment-basics.md).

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

| Người dùng | Điều họ lo | Họ cần dữ liệu trả lời |
|---|---|---|
| **Đội vận hành thanh toán** (Payment Ops) | Giao dịch thất bại nhiều làm merchant mất doanh thu | Connector nào đang kém? Lỗi chủ yếu do đâu? Retry có hiệu quả không? |
| **Đội tài chính / đối soát** | Tiền về không khớp sổ sách | Hôm nay khớp được bao nhiêu? Khoản nào lệch, lệch bao nhiêu, tồn bao lâu? |
| **Đội kinh doanh / định giá** | Có merchant hay connector đang làm PSP lỗ | PSP lãi bao nhiêu trên từng merchant, từng connector? Acquirer có tính phí đúng hợp đồng không? |
| **Đội rủi ro & khiếu nại** | Merchant bị card scheme phạt vì chargeback cao | Merchant nào sắp vượt ngưỡng? Dispute nào sắp quá hạn phản hồi? |
| **Ban lãnh đạo** | Bức tranh tổng thể | Tổng giá trị giao dịch, tỷ lệ thành công, doanh thu phí, xu hướng |

## 3. Bốn bài toán và các KPI

| Mức | Bài toán |
|---|---|
| **Lõi** | 1. Hiệu suất thanh toán · 2. Đối soát · 3. Phí & lợi nhuận |
| **Mở rộng** | 4. Refund & khiếu nại |

Bài toán 1 và 4 là những gì PSP nào cũng đo; bản thân Hyperswitch cũng đã có các chỉ số này. Bài toán 2 và 3 Hyperswitch **không có**, vì nó thiếu dữ liệu settlement và biểu phí. Đây là **phần giá trị thêm** của nền tảng.

### Bài toán 1: Hiệu suất thanh toán

**Vấn đề:** mỗi giao dịch thất bại là doanh thu merchant mất đi. Merchant chọn PSP phần lớn vì tỷ lệ thành công.

| ID | KPI | Nói đơn giản |
|---|---|---|
| KPI-PERF-01 | Tỷ lệ thành công theo **lần thử** | Trong 100 lần gửi sang connector, bao nhiêu lần thành công. Dùng để đo chất lượng connector |
| KPI-PERF-02 | Tỷ lệ thành công theo **đơn** | Trong 100 đơn khách muốn trả, cuối cùng bao nhiêu đơn trả được. Dùng để đo trải nghiệm khách và doanh thu thực |
| KPI-PERF-03 | Số tiền cứu được nhờ retry | Những đơn lần đầu thất bại nhưng retry thì thành công, tổng giá trị bao nhiêu |
| KPI-PERF-04 | Phân bố nguyên nhân thất bại | Thất bại do khách, do ngân hàng từ chối, hay do lỗi kỹ thuật |
| KPI-PERF-05 | Số lần thử trung bình mỗi đơn | Cao bất thường nghĩa là có vấn đề |
| KPI-PERF-06 | Tỷ lệ bỏ ngang ở bước 3DS/OTP | Bao nhiêu khách bỏ ngang khi bị yêu cầu xác thực thêm |

### Bài toán 2: Đối soát

**Vấn đề:** PSP ghi nhận một đằng, acquirer quyết toán một nẻo. Tiền lệch mà không phát hiện kịp thì thất thoát thật.

| ID | KPI | Nói đơn giản |
|---|---|---|
| KPI-RECON-01 | Tỷ lệ khớp | Bao nhiêu % giao dịch nội bộ khớp với file settlement |
| KPI-RECON-02 | Số tiền chưa khớp | Tổng tiền đang bị lệch hoặc chưa rõ |
| KPI-RECON-03 | Tuổi khoản chưa khớp | Các khoản lệch đã tồn bao nhiêu ngày. Càng lâu càng khó đòi |
| KPI-RECON-04 | Số khoản lệch theo loại | Thiếu, thừa, lệch tiền, lệch phí, trùng |
| KPI-RECON-05 | Thời gian quyết toán thực tế | Acquirer cam kết T+1 nhưng thực tế T+3? |

### Bài toán 3: Phí & lợi nhuận

**Vấn đề:** PSP thu phí từ merchant và trả phí cho acquirer. Không đo thì không biết mình lãi hay lỗ ở đâu.

| ID | KPI | Nói đơn giản |
|---|---|---|
| KPI-FEE-01 | Doanh thu phí (MDR) | PSP thu được bao nhiêu phí từ merchant |
| KPI-FEE-02 | Chi phí trả connector | PSP phải trả acquirer bao nhiêu (interchange + scheme fee + markup) |
| KPI-FEE-03 | Biên lợi nhuận | Thu trừ chi, xem theo từng merchant và từng connector |
| KPI-FEE-04 | Chênh lệch phí so với hợp đồng | Acquirer tính phí khác với biểu phí đã thỏa thuận |

### Bài toán 4: Refund & khiếu nại (mở rộng)

**Vấn đề:** chargeback cao thì merchant bị card scheme phạt hoặc cấm. Dispute quá hạn phản hồi là mất tiền oan.

| ID | KPI | Nói đơn giản |
|---|---|---|
| KPI-DISP-01 | Tỷ lệ refund | Bao nhiêu % giao dịch bị hoàn tiền |
| KPI-DISP-02 | Tỷ lệ chargeback so với ngưỡng | Merchant nào đang gần hoặc vượt ngưỡng cảnh báo của scheme |
| KPI-DISP-03 | Tỷ lệ thắng dispute | Phản bác thắng được bao nhiêu % |
| KPI-DISP-04 | Dispute sắp quá hạn | Bao nhiêu vụ sắp hết hạn phản hồi |
| KPI-DISP-05 | Số tiền mất do dispute | Tổng tiền đã thua |

## 4. Câu chuyện demo

Mỗi bài toán có ít nhất một "phát hiện" mà dashboard phải chỉ ra được. Các tình huống này sẽ được **cố ý cài vào dữ liệu giả** (tài liệu 05) để khi demo, dashboard bắt được thật.

| Bài toán | Ví dụ phát hiện |
|---|---|
| 1. Hiệu suất | Từ một ngày X, connector B từ chối nhiều thẻ JCB vào buổi tối. Retry sang connector A cứu được một phần doanh thu |
| 2. Đối soát | Connector C thường xuyên quyết toán trễ hơn cam kết. Có một nhóm giao dịch bị tính phí hai lần |
| 3. Phí | Một merchant lớn đang có biên lợi nhuận âm vì phần lớn giao dịch đi qua connector đắt nhất |
| 4. Khiếu nại | Một merchant có tỷ lệ chargeback tăng dần, sắp vượt ngưỡng |

## 5. Bài toán DS (giai đoạn sau)

KPI ở trên trả lời câu hỏi **"đã xảy ra gì"**. DS trả lời **"sẽ xảy ra gì, và nên làm gì"**. Giai đoạn này **chưa làm DS**, nhưng dữ liệu phải được chuẩn bị để sau này dùng được.

### 5.1 Ba bài toán ưu tiên

| ID | Bài toán | Dự đoán gì | Nhãn (đáp án để học) | Dùng kết quả thế nào |
|---|---|---|---|---|
| DS-1 | **Smart routing** | Giao dịch này gửi qua connector nào thì khả năng thành công cao nhất | Kết quả thành công/thất bại của các attempt trước đây | Chọn connector cho giao dịch. Đây là giá trị cốt lõi của orchestrator |
| DS-2 | **Phát hiện gian lận** | Giao dịch này có phải gian lận không | Dispute có lý do gian lận. **Đến sau 1–4 tháng** | Ghi điểm rủi ro vào OLTP (`fraud_check`), chặn (`blocklist`) hoặc bắt xác thực 3DS |
| DS-3 | **Phát hiện bất thường** | Connector nào đang gặp sự cố, tỷ lệ thành công tụt bất thường | Không cần nhãn | Cảnh báo cho Payment Ops |

Ba bài toán này đại diện cho ba kiểu: có nhãn ngay (DS-1), nhãn đến muộn (DS-2), không cần nhãn (DS-3).

**Để sau nữa:** tối ưu retry, dự báo rủi ro chargeback của merchant, dự báo dòng tiền settlement.

### 5.2 Phần dữ liệu cần chuẩn bị ngay từ bây giờ

| Yêu cầu | Vì sao |
|---|---|
| **Lưu lịch sử thay đổi**, không chỉ trạng thái cuối | Model phải học từ dữ liệu "như tại thời điểm ra quyết định". Nếu chỉ có trạng thái cuối, model sẽ "nhìn trộm tương lai" và cho kết quả ảo |
| **Giữ chi tiết từng attempt** | Smart routing và gian lận cần từng lần thử, không phải số tổng |
| **Gắn được nhãn đến muộn** | Nhãn gian lận đến sau vài tháng, phải nối ngược được về giao dịch gốc |
| **Dữ liệu giả có quy luật** | Dữ liệu ngẫu nhiên thì model không học được gì. Phải cài quy luật (ví dụ gian lận tập trung ở một số BIN, quốc gia, khung giờ) và ghi lại đáp án |
| **Có đường ghi ngược về OLTP** | Bảng `fraud_check` và `blocklist` đã có sẵn trong schema |

> **Lưu ý khi trình bày với khách:** model học trên dữ liệu giả chỉ chứng minh **quy trình và kiến trúc chạy đúng**, không chứng minh được độ chính xác trên dữ liệu thật của khách.

## 6. Ngoài phạm vi

- Sức khỏe connector theo thời gian thực (streaming). Để sau; DS-3 làm theo batch trước.
- Đối soát với sao kê ngân hàng (nguồn thứ ba của đối soát ba bên).
- Payout cho merchant, ví điện tử, chuyển khoản, QR.
- Dữ liệu PaySim (xem `decisions/004`).

## 7. Câu hỏi còn mở

| # | Câu hỏi | Đề xuất mặc định |
|---|---|---|
| Q1 | Tiền tệ | VND là chính, thêm một phần nhỏ giao dịch USD xuyên biên giới để có tình huống lệch tỷ giá |
| Q2 | Ngày giao dịch tính theo múi giờ nào | Giờ Việt Nam (UTC+7) cho báo cáo; lưu UTC trong dữ liệu |
| Q3 | Độ dài lịch sử dữ liệu giả | 12 tháng (đủ thấy xu hướng, và đủ để nhãn gian lận kịp "chín") |
| Q4 | Số merchant và số connector | Khoảng 20–50 merchant, 3 connector (mỗi connector một format settlement) |
| Q5 | Tần suất cập nhật dashboard | Hằng ngày cho đối soát và phí; hằng giờ cho hiệu suất |
