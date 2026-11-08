# Lakekeeper (Iceberg REST catalog)

Catalog Iceberg cho lakehouse; metadata lưu trong Postgres riêng `lakekeeper-db`, dữ liệu nằm trên RustFS.
Profile `lake`, image `quay.io/lakekeeper/catalog:v0.14.2` (digest ghim trong `docker-compose.yml`).

| Mục | Giá trị |
|---|---|
| Catalog endpoint trong mạng compose | `http://lakekeeper:8181/catalog` |
| Management API | `http://lakekeeper:8181/management/v1` |
| Cổng host (chỉ `127.0.0.1`) | `TOHAKU_LAKEKEEPER_PORT` = 18181 |
| Warehouse | `tohaku` (bucket `tohaku-lake`, key-prefix `warehouse`) |
| Namespace | `raw`, `events`, `core` (luôn được tạo) |
| Volume | `lakekeeper-db-data` |

Credential vending không dùng: warehouse giữ key S3 tĩnh (`access-key`, `flavor=s3-compat`,
`path-style-access=true`, `sts-enabled=false`, `region=us-east-1`). Sink và Trino tự cầm key riêng.

## Secret (mode 600, không commit)

- `.secrets/lakekeeper-db-password`: mật khẩu Postgres, một dòng (`TOHAKU_LAKEKEEPER_DB_PASSWORD_FILE`).
- `.secrets/lakekeeper.properties`: các dòng `KEY=VALUE`, nạp thành biến môi trường qua `env_file`
  (image không có shell nên không mount được thành file; `TOHAKU_LAKEKEEPER_SECRET_FILE`):

```
LAKEKEEPER__PG_ENCRYPTION_KEY=<chuỗi ngẫu nhiên dài>
LAKEKEEPER__PG_DATABASE_URL_READ=postgresql://lakekeeper:<mật khẩu>@lakekeeper-db:5432/lakekeeper
LAKEKEEPER__PG_DATABASE_URL_WRITE=postgresql://lakekeeper:<mật khẩu>@lakekeeper-db:5432/lakekeeper
```

- `.secrets/rustfs-root`: xem `../rustfs/README.md`; `bootstrap.sh` đọc `access-key`/`secret-key` để đưa vào
  warehouse.

**Lộ secret qua `docker inspect`:** Lakekeeper v0.14.2 chỉ đọc cấu hình từ biến môi trường (không có biến
`*_FILE`, image không có shell để bọc), nên encryption key và mật khẩu DB trong URL nằm trong env của container
`lakekeeper`/`lakekeeper-migrate`; ai có quyền Docker trên máy đều đọc được bằng `docker inspect`. Chấp nhận cho
POC một máy; production cần secret manager hoặc image có hỗ trợ file. Thêm nữa, mật khẩu Postgres được giữ ở
**hai nơi** (`lakekeeper-db-password` và hai URL trong `lakekeeper.properties`), phải đổi đồng bộ; ký tự đặc biệt
trong mật khẩu phải URL-encode trong URL (nên dùng hex/alphanumeric).

Mất `LAKEKEEPER__PG_ENCRYPTION_KEY` thì credential đã lưu trong warehouse không giải mã được.

## Bootstrap

`lakekeeper-init` (one-shot) chạy `bootstrap.sh` sau khi `lakekeeper` healthy: bootstrap server, tạo warehouse
`tohaku`, tạo ba namespace `raw`, `events`, `core`. Script idempotent (kiểm tra `bootstrapped` và tên warehouse trước khi tạo,
409 ở namespace coi là đã có). Chạy lại hoặc thêm namespace (ví dụ cho test):

```bash
docker compose --profile lake run --rm lakekeeper-init
docker compose --profile lake run --rm lakekeeper-init --namespace test_<run_id>
```

Tên namespace chỉ nhận `[a-z0-9_]`. Script chạy trong image `curlimages/curl` (sh, curl, không có jq).

## Điểm lỗi duy nhất

`lakekeeper` và `lakekeeper-db` là một instance duy nhất: catalog chết thì sink và Trino không ghi/đọc được bảng
(dữ liệu trên RustFS vẫn còn). Mất `lakekeeper-db-data` là mất con trỏ metadata của mọi bảng. Backup Postgres này
thuộc giai đoạn production.

**Việc còn lại (chưa có script):** backup `lakekeeper-db` hằng ngày bằng `pg_dump`, theo cùng mẫu
`pipelines/ingestion/debezium/scripts/registry-backup.sh` của `registry-db` (file mode 600 trong `.data/`, gitignored):

```bash
docker compose exec -T lakekeeper-db pg_dump -U lakekeeper -d lakekeeper --clean --if-exists --no-owner > <file>.sql
```

Bản dump chỉ dùng được cùng `LAKEKEEPER__PG_ENCRYPTION_KEY` lúc dump (credential warehouse được mã hoá bằng key đó).
Khôi phục chưa được thử: catalog sau khôi phục không biết các commit sau thời điểm dump, và metadata cũ mà nó trỏ
tới có thể đã bị xoá (`delete-after-commit`, `previous-versions-max=20`), nên cần thử trước khi coi đây là phương án.

Monitoring: Prometheus scrape `lakekeeper:9000/metrics` (cổng metrics riêng của Lakekeeper, không publish ra host);
alert `LakekeeperDown` khi target down 2 phút.
