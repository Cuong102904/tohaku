# 011 — Khoá đối soát đa sự kiện `(connector, event_type, external_ref)`

- **Trạng thái:** Đã chấp nhận (2026-12-10); đang cài đặt (Lát A)
- **Ngày:** 2026-12-10
- **Thay thế một phần:** `010` mục 1, ở phần khoá: khoá của `recon_internal` không còn là `(connector, connector_transaction_id)` của riêng dòng capture. Phần còn lại của `010` (incremental theo khoá, `as_of`, lịch sử trạng thái, lưới an toàn) giữ nguyên.
- **Spec:** `docs/superpowers/specs/2026-12-10-money-event-recon-ibis-fraud-design.md` §5. **Phương án:** `docs/research/2026-12-10-input-flows-completion-options.md` (Q1, Q2).

## Bối cảnh

S6 chỉ đối soát dòng capture Ibis, khoá theo `connector_transaction_id` của attempt. Khi thêm refund, chargeback, phí chargeback, hoàn chargeback và capture nhiều lần (`manual_multiple`), một giao dịch có nhiều dòng tiền cùng `connector_transaction_id`. `recon_file_line.sql` đánh dấu trùng theo `(connector, external_ref)`, nên ba dòng chargeback, phí và hoàn của cùng một `connector_dispute_id` sẽ bị coi là trùng.

## Quyết định

1. Khoá đối soát là `(connector, event_type, external_ref)`, với `event_type` thuộc `settled`, `refund`, `chargeback`, `chargeback_fee`, `chargeback_reversal`. `external_ref` là mã phía connector của chính sự kiện: `connector_transaction_id` (capture thường), `connector_capture_id` (`manual_multiple`), `connector_refund_id`, `connector_dispute_id`. Cột `parent_ref` mang `connector_transaction_id` của attempt gốc để truy vết, không vào khoá.
2. Cấp capture quyết định từ `capture_method` của attempt, không từ việc có dòng `captures` hay không: `manual_multiple` thì khoá theo từng `captures`, còn lại theo attempt. Nhờ vậy khoá không bao giờ phải rút lại khi CDC của hai bảng đến lệch thứ tự.
3. Phạm vi connector của `core.money_event` là các connector có dòng trong `core.connector_cost`. Thêm connector mới là thêm biểu phí rồi dựng lại (Lát A §6), không sửa model.
4. Dòng `payout`, `reserve_adjustment` và `fee_other` không có khoá sự kiện, trạng thái `not_applicable`, không sinh `missing_internal`.
5. Chuyển đổi trước go-live: dựng lại toàn bộ (đổi tên bảng cũ sang `_v1`, chuỗi `as_of` hằng tháng), không ánh xạ lịch sử khoá cũ sang khoá mới. Sau go-live, đổi khoá phải kèm bảng ánh xạ và test so lịch sử.

## Phương án bị loại

- Giữ khoá cũ và thêm bảng đối soát riêng cho từng loại sự kiện: lặp logic ghép và lịch sử năm lần.
- Khoá theo `(connector, external_ref)` và đánh số thứ tự sự kiện: thứ tự đến của file và CDC không ổn định, số thứ tự trượt giữa các run.
- Quyết định cấp capture theo việc có dòng `captures`: phụ thuộc thứ tự CDC giữa hai bảng; một capture có thể bị khoá theo attempt rồi phải rút lại.
