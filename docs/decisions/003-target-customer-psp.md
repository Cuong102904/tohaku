# 003 — Khách hàng mục tiêu là PSP / payment gateway / orchestrator

- **Trạng thái:** Đã chốt
- **Ngày:** 2026-10-08

## Bối cảnh

POC dùng để làm đề xuất cho khách hàng. Bài toán chỉ "sát thực tế" khi biết rõ khách hàng là ai. Các lựa chọn đã cân nhắc gồm: PSP/gateway, merchant lớn dùng nhiều cổng thanh toán, ví điện tử, ngân hàng/acquirer, và POC chung chung.

## Quyết định

Khách hàng mục tiêu là **PSP / payment gateway / payment orchestrator**: đơn vị đứng giữa merchant và các acquirer, định tuyến giao dịch qua nhiều connector.

Phạm vi bài toán:

| Mức | Bài toán |
|---|---|
| Lõi | 1. Hiệu suất thanh toán · 2. Đối soát · 3. Phí & biên lợi nhuận |
| Mở rộng | 4. Refund & dispute/chargeback. Có trong dữ liệu ngay từ đầu, nhưng mart và dashboard làm sau |
| Để sau | 5. Sức khỏe connector (realtime) · 6. Gian lận (DS), kèm ghi kết quả ngược lại OLTP |

## Hệ quả

- Góc nhìn phân tích là của PSP, không phải của merchant. Ví dụ "doanh thu" là doanh thu phí của PSP, không phải GMV của merchant.
- Hyperswitch đúng loại hệ thống của khách hàng này, nên dùng làm tham khảo là hợp lý (xem `001`).
