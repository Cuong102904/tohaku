# Các case dữ liệu thực tế để mock (khảo sát, 2026-10-10)

Ký hiệu: **[V]** đã kiểm từ nguồn; **[G]** kiến thức chung, chưa kiểm. Các case được chọn đưa vào `05` có ghi mục tương ứng; còn lại là danh sách tham khảo cho giai đoạn sau.

## 1. Hyperswitch có dữ liệu gì (commit `1592793`)

Không có bộ dữ liệu giao dịch nào: migration không seed, script ClickHouse chỉ có DDL, file response của Postman rỗng. Thứ dùng được là **định dạng và bộ giá trị**:

| Đường dẫn | Nội dung | Dùng cho |
|---|---|---|
| `.github/data/gateway_status_map.csv` | 27 dòng ánh xạ mã lỗi connector → `decision`, `unified_code`, `error_category`, `standardised_code` (chỉ dùng trong CI) | Mẫu cho `05` §3.5 |
| `.github/data/cards_info.csv` | 20 BIN, 40 cột (12 cột có dữ liệu); dữ liệu có lỗi thật (BIN Mastercard ghi Visa, tên nước hai kiểu) | Mẫu bảng BIN |
| `crates/api_models/src/payments.rs` (`AdditionalCardInfo`) | Cấu trúc JSON thẻ trong `payment_method_data` | OQ-05-03 |
| `crates/diesel_models/src/payment_attempt.rs` (`error_details`) | Ba lớp lỗi: unified, issuer, connector | `05` §4.5 |
| `crates/common_enums/src/transformers.rs` | Ánh xạ trạng thái attempt → intent | Giữ attempt và intent nhất quán |
| `crates/common_enums/src/enums.rs` | `StandardisedCode` (45), `ErrorCategory` (7), `UnifiedCode`, `is_zero_decimal_currency` (có VND) | Bộ mã lỗi |
| `crates/hyperswitch_connectors/src/connectors/adyen/transformers.rs` | 35 loại webhook, chuỗi dispute đủ bước (RFI → Chargeback → ChargebackReversed → SecondChargeback → Prearbitration → Arbitration) | Vòng đời dispute |
| `crates/hyperswitch_connectors/src/connectors/worldpayvantiv/transformers.rs` | Khoảng 370 mã phản hồi số | Bộ mã từ chối thật nhất trong repo |
| `crates/router/src/utils/user/sample_data.rs` | Bộ sinh dữ liệu mẫu của Hyperswitch: 10% lỗi, 20% refund, 1–2 dispute | Mức cơ sở (rất đơn giản) |
| `cypress-tests/cypress/e2e/configs/Payment/*.js`, `postman/collection-dir/` | Thẻ test theo kịch bản, danh sách kịch bản (capture nhiều lần, void, 3DS, refund vượt tiền…) | Danh mục kịch bản |

Lưu ý: `fingerprint_id` là dấu vân tay **thẻ**, không phải thiết bị. Không có bảng cho fraud report (TC40) hay nhật ký thao tác.

## 2. Bất thường vận hành và nghiệp vụ

| Case | Thực tế | Trong `05` | Nguồn |
|---|---|---|---|
| Double charge do retry sau timeout | Response mất sau khi đã trừ tiền, client gửi lại không dùng idempotency key [V] | §4.7 | https://www.infoworld.com/article/4191741/why-an-idempotency-key-isnt-an-idempotency-guarantee.html |
| Webhook trùng / lệch thứ tự làm trạng thái lùi | Stripe không đảm bảo thứ tự event [V] | §4.7, §10.3 | https://www.stigg.io/blog-posts/best-practices-i-wish-we-knew-when-integrating-stripe-webhooks |
| Zombie auth, capture sau khi auth hết hạn | Thời hạn auth khác nhau theo network và loại giao dịch; các nguồn mâu thuẫn [V] | §4.6 (zombie) | https://docs.stripe.com/payments/capture-later |
| Interchange downgrade | Quyết toán muộn hoặc số tiền auth ≠ settle làm phí cao hơn [V] | §7.2 | https://swipesum.com/insights/interchange-downgrade |
| Rolling reserve, payout âm | Giữ % mỗi giao dịch trong N ngày [V] | §7.1 | https://docs.stripe.com/connect/connected-account-reserves |
| Cut-off theo UTC | Batch chốt theo giờ UTC hoặc giờ của acquirer [V] | §7.1 | https://hackmd.io/@dmytro-nasyrov/ledger-reconciliation-snapshot-cutoff-late-events |
| Sai minor unit | VND 0 chữ số lẻ; nhiều hệ thống xử lý sai [V] | §10.2 | https://docs.stripe.com/currencies |
| Refund thất bại sau khi đã thành công, `RefundedReversed` | [V] | Chưa | https://docs.stripe.com/refunds, https://docs.adyen.com/reporting/settlement-reconciliation/batch-level/aggregate-settlement-details-report |
| Refund rồi vẫn thua chargeback | [V] | Chưa | https://edge-docs.stripe.com/disputes/how-disputes-work |
| Chuỗi dispute nhiều giai đoạn | [V] | Không sinh (§17) | https://docs.adyen.com/risk-management/chargeback-guidelines/mastercard-chargebacks |
| Soft decline 1A → retry 3DS; STIP | [V] | Chưa | https://help.adyen.com/knowledge/3d-secure/3ds-response-codes/why-do-i-get-an-authentication-required-response |
| Mã tham chiếu bị cắt / đổi hoa thường / dùng lại | [G] | Một phần (sao kê, §7.4) | — |
| Xác thực sinh trắc học thẻ online từ 2025-01-01 (Thông tư 18/2024/TT-NHNN) | [V] | Chưa (trước cửa sổ) | https://luatvietnam.vn/bai-viet-lien-quan/18-2024-tt-nhnn-358546.html |
| Thời hạn tra soát thẻ nội địa (Thông tư 30/2016) | [V] | Chưa | https://luatvietnam.vn/tai-chinh/thong-tu-30-2016-tt-nhnn-ngan-hang-nha-nuoc-viet-nam-110072-d1.html |

## 3. Gian lận và rủi ro merchant

| Case | Dấu hiệu trong dữ liệu | Trong `05` | Nguồn |
|---|---|---|---|
| Dò thẻ rải qua nhiều merchant (enumeration) | Ít attempt mỗi merchant, cùng dải BIN ở nhiều merchant [V] | D7 | https://corporate.visa.com/content/dam/VCOM/corporate/visa-perspectives/security-and-trust/documents/biannual-fall-2025-public-final.pdf |
| Merchant bust-out | Tăng vọt khối lượng rồi biến mất, chargeback về sau [V] | D8 | https://www.fraudio.com/blog/merchant-fraud-protection-a-guide-for-merchant-acquirers |
| Transaction laundering | MCC không khớp phân phối giá trị đơn [V] | D9 | https://www.infosys.com/industries/financial-services/documents/transaction-laundering.pdf |
| Đáo hạn / quẹt thẻ khống | Ít thẻ, số tiền tròn, lặp lại theo kỳ sao kê [V, trên POS] | D10 | https://baovanhoa.vn/phap-luat/quet-the-khong-de-rut-tien-mat-mot-ho-kinh-doanh-bi-phat-hon-137-trieu-dong-233492.html |
| Visa VAMP, Mastercard ECM/EFM | Tỷ lệ (fraud report + dispute) / giao dịch quyết toán; số liệu ngưỡng mâu thuẫn giữa các nguồn [V, nguồn thứ cấp] | §7.4, D6 | https://www.chargeflow.io/blog/vamp-visa-acquirer-monitoring-program |
| Friendly fraud (CE3.0) | Dispute "gian lận" nhưng khách, thiết bị, địa chỉ khớp lịch sử [V] | Chưa (cần thiết bị) | https://usa.review.visa.com/content/dam/VCOM/regional/na/us/support-legal/documents/compelling-evidence-3.0-merchant-readiness-mar2023.pdf |
| Chiếm tài khoản (ATO), triangulation, lạm dụng khuyến mãi | Cần IP/thiết bị [V] | Ngoài phạm vi (OQ-04-16) | https://sift.com/blog/new-q2-2025-data-available-in-sifts-fraud-industry-benchmarking-resource/ |
| Gian lận qua ví/token (Việt Nam 2025) | Token mới, giao dịch lớn liên tiếp [V] | Chưa | https://thitruongtaichinhtiente.vn/an-toan-the-ngan-hang-quan-tri-rui-ro-trong-ky-nguyen-so-huong-toi-he-sinh-thai-thanh-toan-an-toan-va-ben-vung-70732.html |
| Merchant hoàn tiền về thẻ khác | Dòng refund trong file không có `refund_id` [V] | Chưa | https://www.takefive-stopfraud.org.uk/protect-your-business/refund-scams-business/ |

## 4. Bộ dữ liệu công khai

Không có bộ dữ liệu thật nào cùng dạng nhiều bảng như OLTP. IEEE-CIS Fraud Detection (Kaggle, thật, ẩn danh) và Olist (Kaggle, CC BY-NC-SA 4.0) có thể dùng để hiệu chỉnh phân phối, gắn nhãn **theo mẫu tham khảo**; không ghép vào schema Hyperswitch (`decisions/004`).
