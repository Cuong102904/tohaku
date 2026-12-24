# 015 — Chi phí Ibis không phụ thuộc vùng thẻ (nợ kỹ thuật)

- **Trạng thái:** Đề xuất (2026-12-08), chờ chủ repo xác nhận cuối cùng
- **Ngày:** 2026-12-08
- **Ghi chú đánh số lại:** Đổi số từ `012` sang `015` do trùng số thứ tự trên đĩa với `012-money-event-ledger-and-fraud-ground-truth.md`. Nội dung quyết định bên dưới giữ nguyên.

## Bối cảnh

`docs/03` §4.3 và `docs/05` (mục biểu phí connector) mô tả chi phí Ibis cho thẻ quốc tế cao hơn thẻ nội địa (khoảng 2,8–3,0%, gồm phí chéo biên giới). `simulator/src/tohaku_sim/world/connector_cost.py` thì chỉ có một mức cho mỗi card scheme và không có `region_type`: Napas 1,55%, Visa 2,10%, Mastercard 2,20%, JCB 2,45% (tăng lên 1,65/2,25/2,35/2,60% từ 2026-04-01).

## Quyết định

Giữ simulator như hiện tại. `docs/05` được sửa để nói chi phí Ibis chưa phụ thuộc vùng.

Lý do:
- Sửa simulator đụng vào S6 (đối soát), vốn còn `UNVERIFIED`: đáp án settlement, `connector_cost.csv`, điều kiện `region_type IS NULL` trong `recon_capture_event` và các test recon đều phải làm lại.
- Chi phí phụ thuộc vùng khiến `fee_cost` cũng cần vùng thẻ (SMT), kéo lát chi phí vào đường găng của lát doanh thu.

## Hệ quả

- **Kém sát thực tế:** chi phí thẻ quốc tế ngoài đời thường cao hơn. Biên của merchant có nhiều thẻ quốc tế bị phóng đại so với thực tế.
- **D5:** câu chuyện lỗ đổi thành "lỗ ở nhánh nội địa Visa, Mastercard, JCB; lời ở quốc tế và Napas", và phụ thuộc tỷ trọng thẻ. Kết luận phải kèm `margin_coverage_pct`.
- **Nợ kỹ thuật:** làm lại ở lát IC++ (`interchange_rate`), hoặc một lát sửa simulator riêng nếu ưu tiên tính thực tế hơn.
