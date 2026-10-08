# 002 — Ba nguồn dữ liệu

- **Trạng thái:** Đã chốt
- **Ngày:** 2026-10-08

## Bối cảnh

Đã khảo sát schema Hyperswitch v1:

- Bài toán **hiệu suất thanh toán** và **refund/dispute**: schema đáp ứng tốt.
- Bài toán **đối soát**: schema không có bảng settlement nào. Thực tế cũng vậy, vì dữ liệu settlement đến từ file do acquirer gửi.
- Bài toán **phí / biên lợi nhuận**: schema không có bảng biểu phí hay MDR. Thực tế phần này thường nằm trong hệ thống billing hoặc hợp đồng.

## Quyết định

| # | Nguồn | Nguồn gốc | Dạng |
|---|---|---|---|
| 1 | DB giao dịch (OLTP) | Schema Hyperswitch v1, dữ liệu giả lập | Postgres |
| 2 | File settlement của acquirer | Giả lập, **mô phỏng theo format công khai** của Adyen (Settlement Details Report), Stripe (payout reconciliation) và PayPal (Settlement Report – STL). Mỗi format gán cho một connector có tên hư cấu | File CSV theo ngày |
| 3 | Biểu phí | Giả lập: MDR thu từ merchant, phí connector theo mô hình interchange++, có thay đổi theo thời gian | Bảng cấu hình / file |

- Nguồn 2 được sinh **từ dữ liệu của nguồn 1**, sau đó cố ý cài các điểm lệch. Script sinh dữ liệu ghi kèm "đáp án" (danh sách điểm lệch) để đo độ chính xác của bước đối soát.
- Số connector giả lập (2 hay 3) sẽ chốt trong `docs/05-fake-data-rules.md`.

## Hệ quả

- Pipeline phải ingest được hai kiểu nguồn: DB (CDC) và file (batch, mỗi connector một format).
- Đối soát là bài toán ghép (matching) giữa nhiều nguồn, phải xử lý được dữ liệu đến muộn.
- Biểu phí thay đổi theo thời gian, cần lưu lịch sử thay đổi (SCD type 2).
- Sao kê ngân hàng (nguồn thứ tư trong đối soát ba bên) chưa làm, để mở rộng sau.
