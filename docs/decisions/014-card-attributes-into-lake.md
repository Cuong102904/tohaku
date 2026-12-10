# 014 — Thuộc tính thẻ vào lake qua Debezium custom converter

- **Trạng thái:** Đã chấp nhận (2026-12-10); chưa cài đặt (Lát B)
- **Ngày:** 2026-12-10
- **Liên quan:** `docs/03` §2, §4.3 (điểm cắt PII ở cấu hình CDC; phí theo region), `decisions/008`.
- **Spec:** `docs/superpowers/specs/2026-12-10-kestrel-heron-bank-statement-design.md` §3. **Phương án:** T1–T4 ở §3.1 của spec.

## Bối cảnh

Biểu phí Kestrel và Heron phụ thuộc `region_type` (trong nước hay quốc tế). Quốc gia phát hành thẻ chỉ nằm trong `payment_attempt.payment_method_data` (JSONB, cùng `last4`, `card_isin`, hạn thẻ), cột bị loại toàn bộ ở `column-policy.yaml`. Không có `region_type`, phí kỳ vọng của thẻ quốc tế sai và A10 báo nhầm hàng loạt.

## Quyết định

1. **Phương án T2:** Debezium `CustomConverter` cho cột `payment_method_data`, xuất **một chuỗi vô hướng** `card_issuing_country_code` (ISO 3166-1 alpha-2 hoặc NULL) từ đường dẫn `card.card_issuing_country_code`. Mọi đường dẫn khác bị bỏ trong worker Connect. JSON hỏng hoặc thiếu ⇒ NULL kèm metric JMX; `__debezium_unavailable_value` (TOAST) được trả nguyên để bước flatten dừng run.
2. **Cổng privacy thiết kế lại, không nới:** cột `jsonb` chỉ được `include: true` khi khai `converter: <tên>` có trong danh sách converter đăng ký trong `policy.py` và kiểu xuất là vô hướng. Test âm: `include: true` không converter thì đỏ. Privacy canary bơm `last4`, `card_isin`, `card_exp_*` và khẳng định không lọt vào topic, `raw`, `events`.
3. **`region_type`** = `DOMESTIC` nếu mã là `VN`, ngược lại `INTERNATIONAL`; NULL nếu thiếu mã (khớp dòng wildcard theo luật Lát A §3.3).
4. **Điền ngược** dữ liệu cũ bằng incremental snapshot `payment_attempt` qua kênh signal Kafka chế độ `read.only`, rồi dựng lại `money_event` và `recon_internal`. Test: `money_event` trước và sau chỉ khác cột `region_type`.
5. **Build và CI:** project Maven `pipelines/ingestion/debezium/converters/` (pin `debezium-api` 3.3.2, JUnit), image Connect multi-stage, job `mvn -B verify` trong CI. `check-gates.sh` không chạy Java.
6. **Rủi ro nâng cấp:** custom converter của Debezium ở trạng thái incubating; mỗi lần nâng Debezium chạy lại JUnit, privacy canary và test incremental snapshot.

## Phương án bị loại

- **T1 giữ nguyên:** `region_type` luôn NULL, phí thẻ quốc tế sai.
- **T3 SMT viết riêng:** chạy sau khi cả JSON đã thành bản ghi trong bộ nhớ, phải tự xử lý schema Avro; chỉ chọn lại nếu SPI converter không áp được cho `jsonb` của `pgoutput` (kiểm ở Task 2 của plan).
- **T4 suy từ tiền tệ:** sai, thẻ quốc tế vẫn trả VND được; không có nguồn.

## Hệ quả

- Cần xác minh (spec §13): converter nhận `jsonb` qua `RelationalColumn.typeName()`; nguồn thật có `card_issuing_country_code` hay chỉ tên quốc gia (khi đó ánh xạ bằng bảng ISO đóng gói cùng jar).
- Nghiệm thu với Postgres nguồn thật vẫn `BLOCKED` cùng S2.
