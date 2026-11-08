# Hạ tầng local (một máy)

| Thư mục | Nội dung |
|---|---|
| `services/kafka/` | Broker KRaft 4.1.1, JMX agent, script tạo topic với topology cố định (1 partition, RF 1, retention 7 ngày) |
| `services/kafka-connect/` | Worker Connect + plugin Debezium 3.3.2, Apicurio converter, Iceberg sink 1.9.2, FileConfigProvider; overlay `source-network.compose.yml` để nối network nguồn, overlay `lake.compose.yml` mount secret của sink (bắt buộc khi tạo lại `connect`, xem README thư mục) |
| `services/cdc-tools/` | Image tooling Python (CLI `tohaku-cdc`, test, benchmark) |
| `services/postgres/` | **Chỉ** hợp đồng yêu cầu với nguồn (WAL, role, quyền monitor); không deploy PostgreSQL |
| `services/rustfs/`, `services/lakekeeper/`, `services/trino/` | Profile `lake`: object storage S3, Iceberg REST catalog (+ bootstrap warehouse `tohaku`, namespace `raw`, `events`, `core`), engine truy vấn. Bật bằng `docker compose --profile lake up -d`; kiểm tra bằng `services/lake/smoke.sh` |
| `services/versions.lock.json` | Checksum artifact (JMX agent, Debezium, Apicurio converter, Iceberg sink), digest image gốc và id image tự build trên máy dựng |
| `monitoring/` | Prometheus (scrape, alert rules `tohaku-cdc` và `tohaku-lake`, test promtool, query slot), Grafana provisioning, dashboard `Tohaku CDC` và `Tohaku Lake` |

Dagster (service `dagster`, profile `lake`, UI `127.0.0.1:13001`) build từ `pipelines/orchestration/dagster/Dockerfile`.

Lệnh đầy đủ cho stack lake kèm monitoring (overlay bắt buộc vì `connect` mount secret của sink):

```bash
docker compose -f docker-compose.yml -f infra/services/kafka-connect/lake.compose.yml \
  --profile lake --profile monitoring up -d
```

### Chạy monitoring mà không bật lake

`prometheus.yml` scrape cố định cả target của lake, nên với `--profile monitoring` mà không có `--profile lake`, các
alert sau **luôn bắn** và đó là điều đã biết, không phải sự cố:

| Alert | Vì sao |
|---|---|
| `CdcTargetDown` (`up == 0`, 60 s), với `job` = `connect-status-lake`, `lakekeeper`, `trino` | Ba target này thuộc profile `lake` nên không tồn tại. (`job="postgres"` cũng bắn khi chưa có overlay nối network nguồn, không liên quan tới lake.) |
| `LakekeeperDown` (2 phút) | `up{job="lakekeeper"} == 0` |
| `TrinoDown` (2 phút) | `up{job="trino"} == 0` |

`LakeSinkTaskNotRunning` và `LakeSinkNoCommit` **không** bắn: exporter `connect-status-exporter-lake` nằm trong
profile `lake` (không phải `monitoring`), nên khi lake tắt không có series `tohaku_lake_sink_*` nào; JMX của Connect
cũng không có series của connector `tohaku-iceberg-cdc`. Compose không biểu diễn được "lake VÀ monitoring", nên
exporter này chạy cả khi chỉ bật `lake` (không ai scrape, 128 MB). Stack chưa có Alertmanager nên chưa có cách
silence; muốn không thấy các alert này thì bật cả hai profile.

Secret cục bộ cần có trong `.secrets/` trước khi `up` (thiếu file thì Docker tạo thư mục tại đường dẫn đó):
`registry-db-password`, `registry.properties` (stack lõi), `rustfs-root`, `lakekeeper-db-password`,
`lakekeeper.properties`, `trino-iceberg.properties`, `iceberg-sink.properties` (lake), `grafana-admin-password`
(monitoring). Grafana chạy uid 472 nên file password của nó phải đọc được bởi uid đó (máy dựng đặt mode 644; các
file khác giữ 600). Cách tạo từng file: README của service tương ứng.

Nợ đã biết của profile `lake`: RustFS chạy root (`user: "0"`); secret Lakekeeper vào qua `env_file` nên thấy được
bằng `docker inspect`; không dùng credential vending (sink, Trino giữ key S3 tĩnh); một instance cho mỗi thành phần.

Compose project mặc định là `tohaku-cdc`. Stack test phải dùng project `tohaku-cdc-test-*` qua
`pipelines/ingestion/debezium/scripts/test-stack.sh`. `docker compose down` không kèm `-v` thì giữ
volume Kafka/Prometheus/Grafana; chỉ xóa volume của project test.

Khi bên nguồn bàn giao deployment, chỉ ghép network/DNS có sẵn qua overlay; không thêm hoặc ghi đè
service PostgreSQL của nguồn trong Compose này.
