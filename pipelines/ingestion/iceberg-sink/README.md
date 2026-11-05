# iceberg-sink: Kafka -> Iceberg bronze `_raw`

## Mục đích

Đưa envelope CDC của Debezium từ Kafka vào bảng Iceberg `bronze.cdc_<bảng>_raw` (append-only, nguyên văn) bằng **Apache Iceberg Kafka Connect sink 1.9.2**, chạy chung cụm Connect với Debezium. Bảng sạch `bronze.cdc_<bảng>` do dbt dựng từ `_raw` (xem spec `docs/superpowers/specs/2026-11-06-bronze-iceberg-ingest-design.md`, mục 4 và 5). Module này chỉ chứa cấu hình connector và script vòng đời; không có `pyproject.toml`, test nằm trong `pipelines/orchestration/dagster/tests/`.

## Đầu vào và đầu ra

- Vào: hai topic bảng `tohaku.oltp.public.payment_intent`, `tohaku.oltp.public.payment_attempt` (Avro, Apicurio, `as-confluent`). Heartbeat, `transaction` và topic nội bộ **không** nằm trong `topics`.
- Ra: bảng `bronze.cdc_payment_intent_raw` và `bronze.cdc_payment_attempt_raw` trong Lakekeeper (warehouse `tohaku`, data trên RustFS). Sink tự tạo bảng; namespace `bronze` do `infra/services/lakekeeper/bootstrap.sh` tạo.
- Cột: `before`, `after`, `source`, `transaction`, `op`, `ts_ms`, `ts_us`, `ts_ns` (sink suy từ Avro) cộng `_kafka {topic, partition, offset, timestamp}` (SMT `KafkaMetadataTransform`) và `received_at` (SMT `InsertField$Value` với `timestamp.field`, `timestamp(6) with time zone`). **`received_at` là timestamp của record Kafka** (với Debezium: lúc connector nguồn ghi vào Kafka), không phải lúc sink xử lý hay commit: test `test_late_commit_not_dropped` ghi record với timestamp 2 giờ trước và đọc lại đúng giá trị đó. Hệ quả: record nạp lại từ Kafka (runbook replay) giữ nguyên `received_at` và ngày partition cũ.
- Partition `days(received_at)`; thuộc tính bảng (Parquet, zstd, file 128 MB, giữ snapshot 3 ngày, `delete-after-commit`, `previous-versions-max=20`) đặt trong cấu hình connector (`iceberg.tables.auto-create-props.*`), không dựa mặc định của sink.
- Secret: `.secrets/iceberg-sink.properties` (hai dòng `access-key=`, `secret-key=`, cùng khóa với `rustfs-root`), mount vào `connect` bằng overlay `infra/services/kafka-connect/lake.compose.yml` và đọc qua `${file:/run/secrets/iceberg-sink.properties:...}`. Không có literal nào trong repo (test `test_no_secret_literal.py`).
- Cấu hình giữ: `consumer.override.isolation.level=read_committed` (topic nguồn do producer transactional ghi), `errors.tolerance=none`, không `upsert`/`cdc`, không `DebeziumTransform`.

## Chạy

Dựng stack với overlay (Connect cần mount secret của sink), rồi đăng ký:

```bash
docker compose -f docker-compose.yml -f infra/services/kafka-connect/lake.compose.yml --profile lake up -d --build
# warehouse tohaku và namespace bronze do dịch vụ lakekeeper-init tạo khi stack lên
bash pipelines/ingestion/iceberg-sink/scripts/register.sh          # connector tohaku-iceberg-cdc
bash pipelines/ingestion/iceberg-sink/scripts/status.sh tohaku-iceberg-cdc
```

- `scripts/render.sh [topic-prefix] [namespace] [suffix] [control-topic]`: in JSON đã thay placeholder (mặc định `tohaku.oltp bronze cdc tohaku-iceberg-control`). `COMMIT_MS` (env) đổi chu kỳ commit, mặc định 300000 (5 phút); test dùng 60000.
- `scripts/register.sh [cùng tham số]`: `PUT /connectors/tohaku-iceberg-<suffix>/config`, idempotent. `CONNECT_URL` mặc định `http://127.0.0.1:18083`.
- `scripts/status.sh <tên>`: trạng thái connector/task và lag của group `connect-<tên>`.
- `scripts/replay.sh <connector> <topic> <partition> <offset>`: runbook nạp lại từ Kafka (dừng connector, `PATCH /connectors/<c>/offsets`, resume). Xem `pipelines/orchestration/dagster/README.md` mục Runbook; kiểm ở IC-14.
- Control topic `tohaku-iceberg-control` do `infra/services/kafka/init-topics.sh` tạo (broker tắt auto-create), policy `delete`. Đổi script này phải build lại image Kafka (`docker compose build kafka`) rồi chạy lại `kafka-init`.

Test (cần stack chạy):

```bash
uv run --project pipelines/orchestration/dagster pytest tests/unit -q          # không cần stack
uv run --project pipelines/orchestration/dagster pytest tests/integration/test_sink.py -v   # ~8 phút, commit 60 s mỗi test
```

## Trạng thái và phát hiện

- Đã chạy xanh: IC-01 (kiểu và partition), IC-02 (Trino đọc file), IC-03 (chỉ topic bảng), IC-05 (tombstone bị bỏ, task vẫn `RUNNING`), IC-15 (`read_committed` loại record của transaction bị abort).
- **`iceberg.tables.default-partition-by=days(received_at)` được sink nhận** khi auto-create: `$partitions` có `received_at_day`. Không cần `ALTER TABLE` bù trong `register.sh`. `auto-create-props.*` cũng được áp dụng (kiểm qua REST catalog).
- Image Connect `tohaku-cdc-connect:4.1.1-3.3.2-iceberg1.9.2`; zip sink tải bằng `ADD --checksum` (sha256 trong `infra/services/versions.lock.json`). Debezium vẫn chạy chung worker; chưa có connector nguồn đăng ký trên stack lõi nên sink sản xuất `tohaku-iceberg-cdc` ở trạng thái `RUNNING` nhưng rỗng.
- `tests/support/sink.py`: `kill_connect_task` SIGKILL cả worker Connect rồi `up -d` và chờ connector chạy lại (crash thật, dùng cho IC-07); `restart_connector` restart mềm qua REST; `restart_connect` restart mềm cả container.
- **Overlay bắt buộc**: mọi lệnh compose tạo lại `connect` phải có `infra/services/kafka-connect/lake.compose.yml` (khuyến nghị `COMPOSE_FILE=docker-compose.yml:infra/services/kafka-connect/lake.compose.yml` trong `.env`). `register.sh` dừng ngay nếu `connect` không có `/run/secrets/iceberg-sink.properties`. Chi tiết và cách tạo file secret hai dòng: `infra/services/kafka-connect/README.md`.
- **File lớn hơn 5 MB (multipart) đã kiểm (IC-09, `test_dagster_lake.py`)**: connector test đặt `iceberg.catalog.s3.multipart.part-size-bytes=5242880` và `iceberg.catalog.s3.multipart.threshold=1.0` (mặc định Iceberg là part 32 MB, ngưỡng 1,5 lần), 60.000 event -> một file Parquet 13 MB, ETag trên RustFS có hậu tố `-3` (upload 3 part), Trino đọc đủ 60.000 dòng.
- **Replay qua `PATCH /offsets` có tác dụng với sink Iceberg 1.9.2** (IC-14): Connect trả lời "framework-managed offsets ... altered successfully" kèm cảnh báo connector có thể tự quản offset; thực tế sink đọc lại từ offset 0 và `_raw` nhận lại đủ số record.
- SIGKILL worker giữa batch (IC-07) và restart Lakekeeper (IC-12) không làm mất hay trùng offset trong `_raw`.
- Chưa kiểm: nhiều task/partition, kill đúng lúc coordinator commit.
