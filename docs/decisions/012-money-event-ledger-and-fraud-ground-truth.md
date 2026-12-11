# 012 — Sổ sự kiện tiền là nguồn đáp án; fraud ground truth tối thiểu

- **Trạng thái:** Đã chấp nhận (2026-12-10); đang cài đặt (Lát A)
- **Ngày:** 2026-12-10
- **Bổ sung cho:** `docs/05-fake-data-rules.md` §7.2, §7.4, §13.3, §14 (đoạn [bổ sung] trỏ về file này).
- **Spec:** `docs/superpowers/specs/2026-12-10-money-event-recon-ibis-fraud-design.md` §3. **Phương án:** `docs/research/2026-12-10-input-flows-completion-options.md` (P6, P7).

## Bối cảnh

`tohaku-sim settle` của S6 đọc `payment_attempt` có `status = 'charged'` từ OLTP. Cách này trái `05` §13.3 (đáp án phải độc lập với thứ được kiểm): trạng thái hiện tại của OLTP đã mất lịch sử (attempt bị lùi trạng thái `charged → authorized` biến mất khỏi file), và lỗi ghi OLTP sẽ lan sang cả file lẫn đáp án mà không ai thấy.

## Quyết định

1. **Sổ sự kiện tiền.** `backfill` ghi thêm `answers/money_events/<ngày VN>.csv.gz` từ callback `on_event` của engine: một dòng khi một thực thể **lần đầu** đạt trạng thái tiền (bảng ở spec §3.1). Lệnh `tohaku-sim money-log` dựng lại sổ mà không đụng OLTP (chạy engine với sink rỗng, kiểm `run_identity.json`). `settle` chỉ đọc sổ, không mở kết nối Postgres.
2. **Phiên bản đáp án.** `run_info.csv`, sổ và đáp án của `settle` có cột `schema_version` (lát này: `2`). Hàm đọc dừng với thông báo rõ khi gặp phiên bản khác.
3. **Bố cục thư mục đáp án.** `answers/money_events/`, `answers/settle/<connector>/`, `answers/fraud/`, `answers/duplicate_charges.csv`. `settle --truncate` chỉ xoá thư mục của connector được chọn.
4. **Phí.** Phí refund bằng 0 (GIẢ ĐỊNH, chưa có nguồn từ acquirer thật). Phí chargeback lấy từ cột `chargeback_fee_minor` của `connector_cost` v2. Payout Ibis tách theo tiền tệ.
5. **Fraud ground truth tối thiểu** (`05` §7.4, §11.2 rút gọn): tập F_d là dispute có lý do gian lận; tập F_nd lấy mẫu từ giao dịch không dispute với xác suất `p_nd`, khoá RNG theo `sha256(payment_id)` để đổi cửa sổ chạy không đổi nhãn. 70% F_d có report. Report đến 5–60 ngày sau capture và trước ngày mở dispute. Cột `amount` của file fraud report ở **minor unit** (lệch có chủ đích với cách acquirer thật thường gửi đơn vị lớn; ghi trong hợp đồng file).
6. Bộ sinh gian lận đầy đủ cho DS (`05` §11.2, D7, D8) không thuộc lát này.

## Phương án bị loại

- Giữ `settle` đọc OLTP và lọc theo lịch sử CDC: vẫn dùng chính dữ liệu được kiểm làm đáp án.
- Simulator gọi lại logic lifecycle trong `settle` để tự tính: hai đường code cho cùng luật, dễ lệch.
- Hoãn toàn bộ fraud sang lát sau: Lát A và B khi đó không phủ hết nguồn đầu vào như yêu cầu.

## Hệ quả

- `.data` sinh trước lát này phải chạy `money-log` một lần trước `settle`.
- Đáp án cũ (`schema_version` thiếu hoặc bằng 1) không đọc được bằng test mới; đó là chủ đích.
