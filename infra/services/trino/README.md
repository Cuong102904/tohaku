# Trino (truy vấn Iceberg)

Một node Trino 484 (coordinator kiêm worker) đọc/ghi bảng Iceberg qua Lakekeeper và RustFS. Profile `lake`,
image `trinodb/trino:484` (digest ghim trong `docker-compose.yml`). dbt và Dagster dùng Trino làm engine.

| Mục | Giá trị |
|---|---|
| Endpoint trong mạng compose | `http://trino:8080` |
| Cổng host (chỉ `127.0.0.1`) | `TOHAKU_TRINO_PORT` = 18080 |
| Catalog | `iceberg` (REST `http://lakekeeper:8181/catalog`, warehouse `tohaku`) |
| Bộ nhớ | container 2g, heap 1536M (`jvm.config`) |

`catalog/iceberg.properties` dùng tên property của Trino 484 (`fs.s3.enabled`, `s3.aws-access-key`...);
không có `GCLockerRetryAllocationCount` trong `jvm.config`. Không dùng credential vending: Trino có key S3 tĩnh.

## Secret

`.secrets/trino-iceberg.properties` (mode 600, không commit; `TOHAKU_TRINO_SECRET_FILE`), các dòng
`KEY=VALUE`, cùng giá trị với `rustfs-root`. `entrypoint.sh` đọc file bằng builtin của shell (image Trino không có `sed`; không `source`), nên giá trị được lấy nguyên văn kể cả khi có `$`, dấu backtick hay `;`; thiếu một trong hai dòng thì container dừng với lỗi:

```
TRINO_S3_ACCESS_KEY=<access key>
TRINO_S3_SECRET_KEY=<secret key>
```

`entrypoint.sh` nạp file này vào môi trường rồi chạy launcher, để `iceberg.properties` tham chiếu
`${ENV:TRINO_S3_ACCESS_KEY}`/`${ENV:TRINO_S3_SECRET_KEY}` thay vì ghi literal. Container chạy user `trino`
(uid 1000), nên file phải đọc được bởi uid 1000 (trùng uid host thường dùng).

## Kiểm tra

```bash
infra/services/lake/smoke.sh   # thoát 0 khi SHOW SCHEMAS FROM iceberg có đủ `raw`, `events`, `core`
docker compose exec trino trino --execute "SHOW SCHEMAS FROM iceberg"
```

Trino chờ `lakekeeper-init` xong (warehouse và ba namespace đã có) rồi mới start; healthcheck là
`GET /v1/info` có `"starting":false`.

## Điểm lỗi duy nhất

Một node, không HA: Trino chết thì dbt và truy vấn dừng, nhưng việc nạp vào Iceberg (sink) không phụ thuộc Trino.

Monitoring: Prometheus scrape `trino:8080/metrics` với header `X-Trino-User` (không có xác thực, thiếu header thì
401) và chỉ giữ `RunningQueries`/`QueuedQueries` (endpoint có khoảng 8.500 dòng metric); alert `TrinoDown` khi
target down 2 phút.
