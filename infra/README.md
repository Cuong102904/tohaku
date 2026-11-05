# Hạ tầng local (một máy)

| Thư mục | Nội dung |
|---|---|
| `services/kafka/` | Broker KRaft 4.1.1, JMX agent, script tạo topic với topology cố định (1 partition, RF 1, retention 7 ngày) |
| `services/kafka-connect/` | Worker Connect + plugin Debezium 3.3.2, FileConfigProvider; overlay `source-network.compose.yml` để nối network nguồn |
| `services/cdc-tools/` | Image tooling Python (CLI `tohaku-cdc`, test, benchmark) |
| `services/postgres/` | **Chỉ** hợp đồng yêu cầu với nguồn (WAL, role, quyền monitor); không deploy PostgreSQL |
| `services/rustfs/`, `services/lakekeeper/`, `services/trino/` | Profile `lake`: object storage S3, Iceberg REST catalog (+ bootstrap warehouse `tohaku`, namespace `bronze`), engine truy vấn. Bật bằng `docker compose --profile lake up -d`; kiểm tra bằng `services/lake/smoke.sh` |
| `services/versions.lock.json` | Checksum artifact và digest image đã pin |
| `monitoring/` | Prometheus (scrape, alert rules, test promtool, query slot), Grafana provisioning và dashboard |

Compose project mặc định là `tohaku-cdc`. Stack test phải dùng project `tohaku-cdc-test-*` qua
`pipelines/ingestion/debezium/scripts/test-stack.sh`. `docker compose down` không kèm `-v` thì giữ
volume Kafka/Prometheus/Grafana; chỉ xóa volume của project test.

Khi bên nguồn bàn giao deployment, chỉ ghép network/DNS có sẵn qua overlay; không thêm hoặc ghi đè
service PostgreSQL của nguồn trong Compose này.
