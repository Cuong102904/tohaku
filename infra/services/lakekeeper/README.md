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
| Đường dẫn bảng | `s3://tohaku-lake/warehouse/<namespace>/<bảng>/` với `data/` và `metadata/` bên trong, không có uuid (`storage-layout: full-hierarchy`, `{name}`/`{name}`) |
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
409 ở namespace coi là đã có).

**Đường dẫn bảng.** Mỗi bảng có một thư mục cố định, tạo một lần khi bảng được tạo; các lần ghi sau chỉ thêm file Parquet vào `data/` và file snapshot vào `metadata/`, như `_delta_log` của Delta. Layout chỉ áp dụng cho namespace và bảng tạo **sau** khi đặt, và vị trí namespace bị đóng băng lúc tạo, nên đổi layout cho warehouse đã có phải dựng lại (xem runbook trong `pipelines/ingestion/iceberg-sink/README.md`). Không có uuid trong đường dẫn nên: dùng xóa cứng (`delete-profile: hard`, đã đặt sẵn); nếu sau này bật xóa mềm thì tạo lại bảng cùng tên sẽ bị Lakekeeper từ chối vì đường dẫn còn bị giữ; đổi tên bảng hoặc namespace bị từ chối. **Xóa rồi tạo lại cùng tên:** Lakekeeper dọn file của bảng/view đã drop từ một hàng đợi nền (vài giây). Trong lúc đó tạo lại đối tượng cùng tên bị từ chối với `Unexpected files in location, tabular locations have to be empty`. Quy trình thường ngày không gặp (dbt thay view bằng `CREATE OR REPLACE`, `events` dùng `on_table_exists: replace` nên `--full-refresh` thay tại chỗ, không drop). Khi dựng lại thủ công thì chờ vài giây sau lệnh drop, hoặc thử lại; test `execute_when_location_free` làm đúng việc đó. Không dùng cấu hình `rename` mặc định của dbt-trino cho `events`: nó tạo `<bảng>__dbt_tmp` rồi đổi tên, và Lakekeeper không đổi đường dẫn khi đổi tên nên bảng sẽ nằm vĩnh viễn trong thư mục `__dbt_tmp`.

Trino phải đặt `iceberg.unique-table-location=false` (đã có trong `infra/services/trino/catalog/iceberg.properties`), nếu không nó thêm hậu tố ngẫu nhiên vào thư mục bảng. Chạy lại hoặc thêm namespace (ví dụ cho test):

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
