# infra/

Cấu hình vận hành và triển khai, tách khỏi logic dữ liệu (decision `007`). `docker-compose.yml` ở gốc ghép các
dịch vụ này cho môi trường local trên một máy.

| Thư mục | Nội dung |
|---|---|
| `services/kafka/` | Image broker KRaft, JMX agent, script tạo topic (`init-topics.sh`) |
| `services/kafka-connect/` | Image worker + plugin Debezium, `worker.properties`, `jmx.yml`, overlay nối mạng nguồn |
| `services/cdc-tools/` | Image chứa `tohaku-cdc` và test |
| `services/postgres/` | **Không dựng PostgreSQL.** Yêu cầu cấu hình và quyền cho nguồn do bên khác quản lý |
| `services/versions.lock.json` | Ảnh chụp digest image và checksum artifact (đầu vào thật là Dockerfile) |
| `monitoring/` | Prometheus (scrape, luật cảnh báo, test `promtool`), Grafana (provisioning, dashboard) |

Chưa có thư mục triển khai Kubernetes; chỉ thêm khi cần (`007`).
