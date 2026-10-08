# 001 — Dùng schema Hyperswitch v1 làm DB giao dịch (OLTP)

- **Trạng thái:** Đã chốt
- **Ngày:** 2026-10-08

## Bối cảnh

POC tập trung vào OLAP. Ta cần một DB giao dịch (OLTP) có sẵn, đúng kiểu của một PSP thật, và không tốn công xây. Không có dữ liệu thật, nên dữ liệu sẽ được giả lập.

## Các phương án đã cân nhắc

| Phương án | Vì sao không chọn / chọn |
|---|---|
| Tự thiết kế OLTP 3NF nhỏ | Sạch và dễ sinh dữ liệu, nhưng là mô hình "tưởng tượng", kém thuyết phục với khách PSP. Tốn công vào phần không phải trọng tâm |
| Chạy nguyên app Hyperswitch và tạo giao dịch qua API | Dữ liệu đúng nhất, nhưng không tạo được lịch sử (mọi timestamp là "bây giờ"), sinh khối lượng lớn rất chậm, connector giả lập không tạo được dispute, hạ tầng nặng |
| **Dùng schema v1 của Hyperswitch, dựng trên Postgres trống, insert trực tiếp bằng script** | **Chọn.** Schema thật của một orchestrator production, tạo được lịch sử tùy ý, không cần chạy app |

## Quyết định

- Dựng schema từ thư mục `migrations/` (v1) của Hyperswitch, commit `1592793`, lên một Postgres riêng.
- Chỉ sinh dữ liệu cho khoảng 12 bảng lõi (danh sách chi tiết ở `docs/04-oltp-tables.md`).
- Script Python insert trực tiếp vào DB, mô phỏng theo vòng đời giao dịch.

## Hệ quả

- Script sinh dữ liệu phải **tự giữ các bất biến** mà app Hyperswitch vốn đảm bảo, vì schema **không có khóa ngoại nào**. Ví dụ: `active_attempt_id` phải trỏ đúng attempt, `amount_captured` phải khớp với bảng `captures`.
- Các bất biến này cũng là luật kiểm tra chất lượng dữ liệu ở phía OLAP.
- Schema có nhiều cột JSONB, nhiều cột được mã hóa (Bytea) và một số cột "bẩn". Đó là đặc điểm thật của nguồn production, OLAP phải xử lý được.
- Bảng chỉ lưu trạng thái hiện tại, không có bảng lịch sử. Muốn có lịch sử trạng thái thì phải dùng CDC.
- Không tự tay sửa schema của Hyperswitch.
