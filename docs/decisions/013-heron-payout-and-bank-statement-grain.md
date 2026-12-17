# 013 — Heron một payout mỗi ngày mỗi tiền tệ; sao kê một dòng mỗi (connector, batch, tiền tệ)

- **Trạng thái:** Đã chấp nhận (2026-12-10); chưa cài đặt (Lát B)
- **Ngày:** 2026-12-10
- **Bổ sung cho:** `docs/05-fake-data-rules.md` §7.3, §7.4, §16 (đoạn [bổ sung] trỏ về file này).
- **Spec:** `docs/superpowers/specs/2026-12-10-kestrel-heron-bank-statement-design.md` §2, §5.2, §5.3, §7.4. **Phương án:** `docs/research/2026-12-10-input-flows-completion-options.md` (P7, mục 6).

## Bối cảnh

`05` mâu thuẫn nội bộ: §7.3 nói Heron có "một `automatic_payout_id` cho mỗi merchant mỗi ngày", nhưng §7.4 nói mỗi dòng sao kê ứng với **một batch** và §16 nói khoảng 750 dòng sao kê mỗi năm. Nếu payout theo merchant thì số dòng sao kê nhân lên theo số merchant, và chỉ đúng khi acquirer trả thẳng cho merchant, khi đó tiền không về tài khoản ngân hàng của PSP, trái chính định nghĩa sao kê. Ngoài ra §7.4 ghi `amount (VND)`, không chứa được payout USD.

## Quyết định

1. **Heron:** một `automatic_payout_id` cho mỗi ngày quyết toán và mỗi tiền tệ, trả về tài khoản PSP. `merchant_id` không nằm trong batch, lấy qua khoá giao dịch. Thay §7.3.
2. **Cột `source_id`** thêm vào file Heron (có thật trong báo cáo itemized của Stripe): `source_id` = `external_ref`, `charge_id` = `parent_ref`.
3. **Phí chargeback của Heron** là dòng `reporting_category = fee` riêng (gross 0, fee dương, net âm, `source_id` = mã dispute). GIẢ ĐỊNH: lệch có chủ đích nếu Stripe thật ghi khác; kiểm khi có mẫu thật.
4. **Sao kê:** một dòng cho mỗi `(connector, batch_id, tiền tệ)` có `payout_amount > 0`, kể cả USD. `amount` theo đơn vị lớn ISO 4217 (cách ngân hàng ghi; pipeline đổi về minor). Khoảng 750–900 dòng mỗi năm thay cho 750 ở §16.
5. **Payout không dương** (Kestrel khi chargeback lớn hơn tiền về) không có dòng sao kê; đáp án ghi `not_expected`.
6. **Phí IC++ ngoại tệ** quy đổi theo `Exchange Rate` của chính dòng.

## Phương án bị loại

- Giữ Heron payout theo merchant: trái định nghĩa sao kê, số dòng sao kê không còn khoảng 750.
- Sao kê một dòng mỗi ngày mỗi connector (so tổng ngày): che mất lệch từng batch, đúng điều spec coi là thất bại ("khớp" vì so tổng ngày).
- Quy mọi payout về VND trong sao kê: ngân hàng thật ghi theo tiền tệ tài khoản, và mất khả năng kiểm tỷ giá.

## Hệ quả

- `05` §7.3, §7.4 giữ nguyên văn bản đã duyệt, chỉ thêm đoạn [bổ sung].
- Đáp án `bank_breaks` và số dòng sao kê phải sinh lại từ sổ của cả ba connector, độc lập với `--connectors`.
