# 06 — Quy ước tính phí và biên lợi nhuận

Văn bản quy ước cho lát S9 (KPI-FEE-01..04). Simulator (đáp án `fee_expected.csv`) và mart `marts.fee_*` cùng làm theo văn bản này; không bên nào được sao chép logic của bên kia. Định nghĩa KPI nằm ở `02` §7, thiết kế ở `docs/superpowers/specs/2026-12-08-fee-margin-design.md` (S9a) và `docs/superpowers/specs/2026-12-17-s9b-fee-margin-design.md` (S9b).

## 1. Hạt tính toán

- Với `capture_method` là `automatic` hoặc `manual`, hạt là **attempt**: một dòng cho mỗi `payment_attempt` đã capture thành công (`status = 'charged'`, khoá `(connector, connector_transaction_id)`).
- Với `capture_method = 'manual_multiple'`, hạt là **từng capture** trong bảng `captures` (`status = 'charged'`, khoá `(connector, connector_capture_id)` — khớp với `core.money_event` và bước `settle` của simulator).
- Phí cố định (`fixed_fee_minor`, `expected_fixed_fee_minor`) thu **một lần cho mỗi dòng capture hợp lệ** theo hạt trên.
- Ngày quy về là ngày **giờ Việt Nam** (UTC+7) của thời điểm capture.

## 2. Công thức

Với số tiền gốc `g` (minor unit), tỷ lệ `p` (phần trăm) và phí cố định `f` (minor unit):

```
phi = g * p / 100 + f        (Decimal, chưa làm tròn)
```

- **Doanh thu MDR** dùng `p = blended_pct`, `f = fixed_fee_minor` của biểu phí merchant có hiệu lực tại ngày capture (`effective_from <= ngày < effective_to`, khoá nối gồm cả `currency`).
- **Phụ phí FX:** `g * fx_surcharge_pct / 100` được cộng vào doanh thu **chỉ khi `currency <> 'VND'`**. Phụ phí gắn với việc đổi tiền, không gắn với thẻ quốc tế; phần phí thẻ quốc tế đã nằm trong `blended_pct`.
- **Chi phí connector** dùng `p = expected_fee_pct`, `f = expected_fixed_fee_minor` (cộng thêm `fx_fee_pct` cho Kestrel USD) của `connector_cost` có hiệu lực. Chi phí Ibis hiện **không phụ thuộc vùng thẻ** (xem `decisions/012`); Kestrel và Heron khớp theo `region_type` và `card_funding` (wildcard `NULL`).
- Khi attempt đã có trong file settlement, chi phí là `fee_total_minor` của file (`cost_basis = actual`); chưa có thì dùng chi phí kỳ vọng (`cost_basis = estimated`).
- Refund không hoàn MDR (A6) trừ khi `refund_mdr_returned = true`; lát này chưa xử lý trường hợp `true`.

## 3. Làm tròn

- **Chi phí connector** là số nguyên ở từng attempt: file acquirer ghi phí bằng minor unit, nên chi phí kỳ vọng được làm tròn half-up về minor unit **mỗi attempt** (`round_half_up(g * p / 100) + f`) trước khi so với `fee_total_minor` và trước khi cộng dồn.
- **Doanh thu MDR và phụ phí FX** giữ dạng `Decimal` ở từng attempt, cộng dồn theo dòng ngày (ngày × merchant × connector × network × currency) rồi làm tròn half-up **một lần** cho mỗi dòng ngày.
- Biên của dòng ngày = doanh thu đã làm tròn − tổng chi phí số nguyên.
- Quy đổi sang VND (nếu có) làm sau cùng, trên số tiền gốc của dòng ngày, rồi mới làm tròn. Riêng `fee_margin_daily.cost_vnd`, khi một dòng ngày gộp nhiều ngày quyết toán (`settlement_date`) hoặc nhiều tiền tệ chi phí (`cost_currency`, ví dụ trộn `actual` và `estimated_*` hoặc Kestrel `USD` có `cost_currency = 'VND'`), gom chi phí theo từng sub-bucket `(cost_currency, cost_fx_date)` rồi quy đổi và làm tròn half-up theo từng sub-bucket trước khi cộng thành `cost_vnd` của dòng ngày (`cost_currency = 'VND'` thì giữ nguyên không nhân tỷ giá).

## 4. Quy đổi FX

- Dùng `core.fx_rate` với `base_currency = USD`, `quote_currency = VND`. Số tiền USD lưu bằng cent: `usd = minor / 100`.
- Doanh thu quy đổi theo tỷ giá **ngày capture**. Chi phí đã có file quy đổi theo **ngày quyết toán** của file; chưa có file thì theo ngày capture.
- Ngày thiếu tỷ giá thì lấy ngày gần nhất trước đó, tối đa **7 ngày**. Quá 7 ngày thì giá trị VND để trống và `fx_status = 'stale'`.

## 5. Trạng thái chi phí (`cost_status`)

Mốc thời gian luôn là `as_of` của lần chạy, không phải đồng hồ hệ thống.

| Giá trị | Điều kiện |
|---|---|
| `actual` | có dòng `settled` trong file |
| `estimated_pending` | chưa có file và `as_of <= due_date` |
| `estimated_missing_in_file` | chưa có file và `as_of > due_date` |
| `estimated_missing_tariff` | không có dòng `connector_cost` hiệu lực |
| `no_cost_source` | connector chưa có biểu phí trong `connector_cost` |

Lưu ý: chi phí thực tế (`actual`) của Kestrel trên cả giao dịch `VND` lẫn `USD` đều được quyết toán và xuất hoá đơn bằng `VND` (`fee_currency = 'VND'`).

## 6. Loại trừ

- Bỏ attempt qua connector `test_mode = true` và merchant `is_test` (SCD2, so khớp bằng ngày VN).
- Chỉ tính dòng capture có `status = 'charged'` (`payment_attempt` cho `automatic`/`manual`, `captures` cho `manual_multiple`). `partial_charged` bị loại; trên luồng CDC, attempt từng đạt `charged` rồi bị rollback về `authorized` vẫn giữ phiên bản `charged` đầu tiên trong `fee_cost` và `fee_revenue` (nhất quán với `core.recon_capture_event` / `core.money_event`).

## 7. Chênh lệch phí (KPI-FEE-04)

- Chỉ ghi các dòng `actual` có `|file_fee − expected_fee|` vượt ngưỡng cấu hình (mặc định **1 minor unit**), để làm tròn không tạo dòng giả. Phép so sánh thực hiện trong **`fee_currency`** (tiền tệ phí của file settlement; với Kestrel `USD` là `VND` quy đổi bằng `fx_rate` của chính dòng file đó).
- Dòng có chênh `gross` kèm theo (`diff_type = both`) được đánh cờ `gross_mismatch` và không cộng vào tổng chính (`include_in_total = false`).
- Phân loại `variance_reason` theo thứ tự ưu tiên:
  - `downgrade`: khi `recon_internal.diff_type = 'fee_downgrade'` (chênh phí, capture muộn hơn 48 giờ sau authorize, và interchange thực tế bằng `1.5 × expected_interchange`).
  - `double_fee`: khi không có sai lệch `gross` (`diff_type NOT IN ('amount', 'both')`), `expected_fee > 0`, và `file_fee = 2 × expected_fee` (kịch bản D4).
  - `other`: các chênh lệch phí còn lại vượt ngưỡng.
