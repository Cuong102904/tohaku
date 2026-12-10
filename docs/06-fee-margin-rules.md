# 06 — Quy ước tính phí và biên lợi nhuận

Văn bản quy ước cho lát S9 (KPI-FEE-01..04). Simulator (đáp án `fee_expected.csv`) và mart `marts.fee_*` cùng làm theo văn bản này; không bên nào được sao chép logic của bên kia. Định nghĩa KPI nằm ở `02` §7, thiết kế ở `docs/superpowers/specs/2026-12-08-fee-margin-design.md`.

## 1. Hạt tính toán

- Hạt là **attempt**: một dòng cho mỗi `payment_attempt` đã capture thành công (khoá `connector, connector_transaction_id`).
- Phí cố định (`fixed_fee_minor`) thu **một lần cho mỗi attempt**. Bảng `captures` chưa dùng. Đây là giả định; nếu file acquirer thật tách theo từng capture thì hạt và `fee_variance` phải đổi sang `captures`.
- Ngày quy về là ngày **giờ Việt Nam** (UTC+7) của thời điểm capture.

## 2. Công thức

Với số tiền gốc `g` (minor unit), tỷ lệ `p` (phần trăm) và phí cố định `f` (minor unit):

```
phi = g * p / 100 + f        (Decimal, chưa làm tròn)
```

- **Doanh thu MDR** dùng `p = blended_pct`, `f = fixed_fee_minor` của biểu phí merchant có hiệu lực tại ngày capture (`effective_from <= ngày < effective_to`, khoá nối gồm cả `currency`).
- **Phụ phí FX:** `g * fx_surcharge_pct / 100` được cộng vào doanh thu **chỉ khi `currency <> 'VND'`**. Phụ phí gắn với việc đổi tiền, không gắn với thẻ quốc tế; phần phí thẻ quốc tế đã nằm trong `blended_pct`.
- **Chi phí connector** dùng `p = expected_fee_pct`, `f = expected_fixed_fee_minor` của `connector_cost` có hiệu lực. Chi phí Ibis hiện **không phụ thuộc vùng thẻ** (xem `decisions/011`).
- Khi attempt đã có trong file settlement, chi phí là `fee_total_minor` của file (`cost_basis = actual`); chưa có thì dùng chi phí kỳ vọng (`cost_basis = estimated`).
- Refund không hoàn MDR (A6) trừ khi `refund_mdr_returned = true`; lát này chưa xử lý trường hợp `true`.

## 3. Làm tròn

- **Chi phí connector** là số nguyên ở từng attempt: file acquirer ghi phí bằng minor unit, nên chi phí kỳ vọng được làm tròn half-up về minor unit **mỗi attempt** (`round_half_up(g * p / 100) + f`) trước khi so với `fee_total_minor` và trước khi cộng dồn.
- **Doanh thu MDR và phụ phí FX** giữ dạng `Decimal` ở từng attempt, cộng dồn theo dòng ngày (ngày × merchant × connector × network × currency) rồi làm tròn half-up **một lần** cho mỗi dòng ngày.
- Biên của dòng ngày = doanh thu đã làm tròn − tổng chi phí số nguyên.
- Quy đổi sang VND (nếu có) làm sau cùng, trên số tiền gốc của dòng ngày, rồi mới làm tròn.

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
| `no_cost_source` | connector chưa có nguồn chi phí (hiện mọi connector ngoài Ibis) |

## 6. Loại trừ

- Bỏ attempt qua connector `test_mode = true` và merchant `is_test` (SCD2, so khớp bằng ngày VN).
- Chỉ tính attempt `status = 'charged'`. `partial_charged` và attempt bị rollback về `authorized` chưa được tính; số bị loại được đếm riêng.

## 7. Chênh lệch phí (KPI-FEE-04)

- Chỉ ghi các dòng có `|file_fee − expected_fee|` vượt ngưỡng cấu hình (mặc định **1 minor unit**), để làm tròn không tạo dòng giả.
- Dòng có chênh `gross` kèm theo (`diff_type = both`) được đánh cờ `gross_mismatch` và không cộng vào tổng chính.
- Ibis chỉ có `fee_total_minor`, nên chưa tách được loại phí; mọi dòng ở giai đoạn này có lý do `other`.
