# kafka-connect

Image `tohaku-cdc-connect:4.1.1-3.3.2-iceberg1.9.2`: Kafka 4.1.1, Debezium Postgres 3.3.2, Apicurio converter 3.3.3 và Iceberg sink 1.9.2 (một worker, hai loại connector).

JMX agent (`:9404`) dùng `jmx.yml`, được **copy vào image**: sửa file này phải build lại (`docker compose build connect`) rồi tạo lại `connect` kèm overlay bên dưới. Ngoài metric Debezium và JVM, file xuất metric sink task (`tohaku_sink_*`, `tohaku_connect_task_record_errors_total`); ý nghĩa và giới hạn xem `pipelines/ingestion/iceberg-sink/README.md` mục Monitoring.

## Overlay compose

| File | Dùng khi | Mount vào `connect` |
|---|---|---|
| `source-network.compose.yml` | nối nguồn Postgres thật | `cdc.properties` (mật khẩu nguồn) |
| `lake.compose.yml` | chạy sink Iceberg | `.secrets/iceberg-sink.properties` -> `/run/secrets/iceberg-sink.properties` |

**Mọi lệnh `docker compose` làm tạo lại `connect` phải có overlay `lake.compose.yml`.** Thiếu overlay thì container mới không có secret và sink lỗi ở `${file:...}` (task `FAILED` khi khởi động). Khuyến nghị đặt trong `.env`:

```
COMPOSE_FILE=docker-compose.yml:infra/services/kafka-connect/lake.compose.yml
```

Stack test của Debezium (`pipelines/ingestion/debezium/scripts/test-stack.sh`) dùng project riêng `tohaku-cdc-test-*` và không đăng ký sink, nên không cần overlay này; không dùng nó cho project sản xuất.

## Tạo secret trên máy mới

`.secrets/iceberg-sink.properties` (mode 600, không commit) có đúng hai dòng, cùng khóa với `.secrets/rustfs-root`:

```
access-key=<access key của RustFS>
secret-key=<secret key của RustFS>
```

Nếu file thiếu lúc `up`, Docker tạo một **thư mục** tại đường dẫn đó; xoá thư mục, tạo file rồi tạo lại `connect`. `register.sh` kiểm tra điều này và dừng ngay với thông báo rõ.
