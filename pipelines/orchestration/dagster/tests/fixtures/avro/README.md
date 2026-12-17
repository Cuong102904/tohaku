# Fixture Avro (export từ registry)

Tám file `.avsc` là schema do **Debezium 3.3.2.Final** thật đăng ký vào Apicurio Registry, export nguyên văn qua API Confluent-compatible. Không file nào viết tay hay suy từ `column-policy.yaml`.

| File | Subject trong registry (prefix lúc export `tohaku.oltp.fxexport`) |
|---|---|
| `payment_intent.Value.avsc`, `payment_attempt.Value.avsc` | `<topic>.Value` (record dòng của bảng) |
| `payment_intent-value.avsc`, `payment_attempt-value.avsc` | `<topic>-value` (envelope Debezium, tham chiếu `Value`, `Source`, `event.block`) |
| `payment_intent-key.avsc`, `payment_attempt-key.avsc` | `<topic>-key` |
| `Source.avsc` | `io.debezium.connector.postgresql.Source` |
| `event.block.avsc` | `event.block` |

- Ngày export: **2026-11-06**. Debezium **3.3.2.Final**, Apicurio Registry như `docker-compose.yml`, `schema.name.adjustment.mode=avro`, `time.precision.mode=adaptive`, `decimal.handling.mode=precise` (số tiền là `long` minor unit, thời gian là `io.debezium.time.MicroTimestamp`).
- Tên type trong envelope mang prefix lúc export (`tohaku.oltp.fxexport.public.payment_intent.…`). Producer test đăng ký cùng nội dung dưới subject theo `run_id` của lần chạy; tên type bên trong không đổi và không ảnh hưởng wire format.
- Dữ liệu nguồn lúc export là `oltp_test` của simulator (dữ liệu giả lập), nên cột có trong schema đúng với policy cột đã duyệt.

## Ngoại lệ tạm: `payment_method_data` trong `payment_attempt.Value.avsc`

Trường `payment_method_data` (`["null","string"]`, ngay sau `payment_method_type`) được **thêm tay** ngày 2026-12-15 theo hợp đồng của converter `card_issuing_country` (`SchemaBuilder.string().optional()`, `decisions/014`). Lý do: export lại từ Debezium thật cần Connect chạy converter và nguồn bàn giao, hiện `BLOCKED` (Lát B Task 4). Môi trường thật phải export lại theo mục dưới và thay trường này bằng bản export, rồi xem `git diff`.

## Tạo lại

Khi nâng Debezium hoặc đổi policy cột, export lại và xem `git diff`. Test `tests/integration/test_fixture_registry.py` **không** phát hiện trôi so với schema Debezium đang chạy: nó đăng ký chính các fixture dưới subject theo `run_id` rồi đọc lại, kiểm rằng registry trả về đúng nội dung đã đăng ký (round trip, kể cả reference), và kiểm `diff_schema` nhận ra một cột nullable được thêm vào. Chỉ `git diff` sau khi export lại mới cho thấy fixture đã lệch hay chưa.

So fixture với subject production (`tohaku.oltp.public.<bảng>-value`, …) do Debezium thật đăng ký là việc tiếp theo, làm khi stack lõi có connector nguồn thật.

1. `simulator/scripts/fetch_hyperswitch_migrations.sh`, `docker compose -f simulator/compose.yml up -d --wait oltp`, `... exec oltp bash /apply_migrations.sh oltp_test`.
2. Cho Connect của stack chính thấy Postgres nguồn (ví dụ `docker network connect tohaku-cdc_default tohaku-psp-oltp-1`, dùng IP của container trên network đó làm `TOHAKU_SOURCE_HOST`).
3. Đặt `TOHAKU_SOURCE_DATABASE=oltp_test`, `TOHAKU_TEST_RUN_ID=fxexport`, `TOHAKU_CONNECTOR_NAME=tohaku-payments-cdc-fxexport`, `TOHAKU_SLOT_NAME=tohaku_payments_cdc_fxexport`, `TOHAKU_PUBLICATION_NAME=tohaku_payments_pub_fxexport`, `TOHAKU_TOPIC_PREFIX=tohaku.oltp.fxexport` cùng các biến admin/password (xem `pipelines/ingestion/debezium/README.md`), rồi `uv run --project pipelines/ingestion/debezium tohaku-cdc bootstrap`.
4. `tohaku-cdc render` ra cấu hình connector; tạo trước các topic đầu ra (broker không tự tạo topic) rồi `PUT /connectors/<name>/config`. Connect của stack chính không mount `cdc.properties` nên dùng password thử nghiệm trực tiếp thay cho tham chiếu file.
5. Chờ subject của cả hai bảng xuất hiện, rồi chạy `scripts/export-avro-fixtures.sh tohaku.oltp.fxexport`.
6. Dọn: xoá connector, slot, publication, schema `cdc`, role CDC, topic và các subject của lần export; tắt Postgres nguồn.
