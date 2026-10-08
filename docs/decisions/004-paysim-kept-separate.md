# 004 — PaySim là nguồn riêng, không ép vào schema giao dịch

- **Trạng thái:** Đã chốt
- **Ngày:** 2026-10-08

## Bối cảnh

PaySim là bộ dữ liệu mô phỏng giao dịch mobile money (chuyển tiền, rút tiền, thanh toán qua ví) có nhãn gian lận. Nghiệp vụ của nó khác với giao dịch thẻ qua payment gateway: không có intent/attempt, không có connector, không có capture hay settlement.

## Quyết định

- **Không** map PaySim vào schema Hyperswitch và không join PaySim với dữ liệu gateway như thể chúng cùng một nghiệp vụ.
- Nếu dùng, PaySim là một **nguồn batch riêng** cho phân tích gian lận mobile money (giai đoạn DS), có lineage và nhãn nguồn gốc riêng.
- Hiện **chưa nằm trong phạm vi** giai đoạn DE.

## Hệ quả

- Dữ liệu huấn luyện cho bài toán gian lận trên gateway sẽ lấy từ chính dữ liệu giả lập của nguồn 1, với nhãn suy ra từ dispute có lý do gian lận.
