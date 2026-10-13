# tohaku — Digital Payments Data Platform

Nền tảng dữ liệu cho một **PSP / payment gateway / payment orchestrator**.

- **Đầu vào:** DB giao dịch (OLTP) dùng schema của [Juspay Hyperswitch](https://github.com/juspay/hyperswitch), file settlement của acquirer và bảng biểu phí. Hiện chưa có dữ liệu thật nên cả ba nguồn đều là dữ liệu giả lập.
- **Trọng tâm:** luồng ETL/ELT đầy đủ từ OLTP sang OLAP, phục vụ các bài toán nghiệp vụ thực tế của PSP.
- **Mở rộng:** phân tích (DA), mô hình dự đoán như cảnh báo gian lận (DS), và ghi kết quả ngược lại OLTP.

## Lộ trình

| Giai đoạn | Nội dung |
|---|---|
| **0. Nghiệp vụ** | Tìm hiểu nghiệp vụ, chốt bài toán và dữ liệu (`docs/01`–`05`) |
| **1. POC** | Dựng nguồn dữ liệu giả lập và luồng OLAP cho các bài toán lõi, đủ để demo và làm đề xuất cho khách hàng |
| **2. Hoàn thiện** | Mở rộng các bài toán, tăng độ tin cậy và vận hành của pipeline |
| **3. DA / DS** | Phân tích, mô hình gian lận, ghi kết quả ngược lại OLTP |

## Trạng thái

Đang ở **giai đoạn 1: POC**, xây từng lát cắt theo [decisions/006](docs/decisions/006-tech-stack-lakehouse.md). Đã có generator dữ liệu giả cho lát 1 ([simulator/](simulator/README.md)): `payment_intent` và `payment_attempt` của 12 tháng.

## Đọc gì trước

Đọc theo thứ tự số:

| # | Tài liệu | Nội dung | Trạng thái |
|---|---|---|---|
| 01 | [docs/01-payment-basics.md](docs/01-payment-basics.md) | Thanh toán online hoạt động thế nào: các bên, dòng tiền, vòng đời giao dịch, phí, thuật ngữ | Bản nháp |
| 02 | [docs/02-business-problems.md](docs/02-business-problems.md) | Các bài toán PSP cần giải, KPI, bài toán DS về sau | Đã duyệt |
| 03 | [docs/03-data-sources.md](docs/03-data-sources.md) | Dữ liệu lấy từ đâu: OLTP, file settlement 3 connector, tỷ giá, biểu phí, danh mục merchant, MCC | Đã duyệt |
| 04 | [docs/04-oltp-schema-reference.md](docs/04-oltp-schema-reference.md) | Tham chiếu các bảng và cột OLTP của Hyperswitch (13 bảng, từ điển cột, ánh xạ KPI) | Bản nháp, chờ duyệt |
| 05 | [docs/05-fake-data-rules.md](docs/05-fake-data-rules.md) | Luật sinh dữ liệu giả: quy mô, hành vi, vòng đời, settlement, câu chuyện demo, lỗi cài sẵn, đáp án | Đã duyệt (cả phần bổ sung 2026-10-12) |

Các quyết định quan trọng (chọn gì, vì sao) nằm trong [docs/decisions/](docs/decisions/).

## Phạm vi bài toán

| Mức | Bài toán |
|---|---|
| **Lõi** | 1. Hiệu suất thanh toán · 2. Đối soát · 3. Phí & biên lợi nhuận |
| **Mở rộng** | 4. Refund & dispute/chargeback |
| **Để sau** | 5. Sức khỏe connector (realtime) · 6. Gian lận (DS) |
