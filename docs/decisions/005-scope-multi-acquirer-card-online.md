# 005 — Phạm vi: PSP nhiều acquirer, chỉ thanh toán thẻ online

- **Trạng thái:** Đã chốt
- **Ngày:** 2026-10-09
- **Làm rõ cho:** `003-target-customer-psp.md` (không thay thế)

## Bối cảnh

Quyết định 003 ghi khách hàng mục tiêu là "PSP / payment gateway / orchestrator" nhưng chưa nói góc nhìn nào là chính và loại thanh toán nào được làm. Khi viết `03-data-sources.md` cần chốt hai điểm này, vì chúng quyết định nguồn dữ liệu nào cần có.

Ba góc nhìn đã cân nhắc:

| Góc nhìn | Ví dụ | Phân tích gì |
|---|---|---|
| A. PSP / gateway | Cổng thanh toán kiểu VNPAY | Giao dịch của nhiều merchant, ngân hàng, loại thẻ, doanh thu phí, tỷ lệ thành công, đối soát |
| B. Merchant | Sàn TMĐT | Khách hàng, đơn hàng, phễu checkout, thất bại, hoàn tiền |
| C. Orchestrator thuần | Hyperswitch SaaS | Routing, hiệu suất từng PSP, retry, tỷ lệ authorize |

## Quyết định

1. **Góc nhìn là A + C: một PSP nhiều acquirer (multi-acquirer PSP).**
   - **A là chính:** PSP cầm tiền, thu MDR và phải đối soát. Đây là điều kiện để bài toán 2 (đối soát) và 3 (phí & lợi nhuận) có nghĩa. Một orchestrator thuần thường không cầm tiền.
   - **C bổ sung:** PSP kết nối nhiều acquirer và tự định tuyến, nên có bài toán retry, routing (bài toán 1, DS-1).
   - **B nằm ngoài phạm vi:** không phân tích khách mua hàng, đơn hàng hay phễu checkout của merchant (khớp với `02` §11).
2. **Chỉ thanh toán thẻ online (card-not-present):** Visa, Mastercard, JCB, thẻ nội địa NAPAS, qua web/app.
   - **Thanh toán thẻ tại quầy (POS, card-present):** để giai đoạn sau.
   - **QR / chuyển khoản** (VietQR, VNPAY-QR, Napas 247): để giai đoạn 2. Phần đáng giá nhất khi thêm vào là đối soát QR tĩnh.
   - **Hóa đơn giá trị gia tăng (hóa đơn đỏ / hóa đơn điện tử):** ngoài phạm vi. Đây là chứng từ thuế do merchant phát hành, không thuộc dữ liệu của PSP.

## Lý do

- Thẻ online có đủ cả 4 bài toán của `02`: retry/routing, đối soát nhiều acquirer, phí IC++, chargeback. QR gần như không có chargeback và phí đơn giản.
- Hyperswitch và các format settlement tham khảo (Adyen, Stripe, PayPal) mạnh nhất ở thẻ online.
- DS-1 (smart routing) và DS-2 (gian lận) là đặc trưng của thẻ online.

## Hệ quả

- `03-data-sources.md` chỉ mô tả nguồn cho thẻ online.
- Khi thêm QR ở giai đoạn 2, cần một quyết định mới về nguồn (sao kê / thông báo giao dịch ngân hàng) và về luật ghép giao dịch theo nội dung chuyển khoản.
