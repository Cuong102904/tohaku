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
`lakekeeper`/`lakekeeper-migrate`; ai có quyền Docker trên máy đều đọc được bằng `docker inspect`. Chỉ dùng ở
local một máy; môi trường thật cần secret manager hoặc image có hỗ trợ file (`infra/README.md`, "Yêu cầu môi trường thật"). Thêm nữa, mật khẩu Postgres được giữ ở
**hai nơi** (`lakekeeper-db-password` và hai URL trong `lakekeeper.properties`), phải đổi đồng bộ; ký tự đặc biệt
trong mật khẩu phải URL-encode trong URL (nên dùng hex/alphanumeric).

Mất `LAKEKEEPER__PG_ENCRYPTION_KEY` thì credential đã lưu trong warehouse không giải mã được.

## Bootstrap

`lakekeeper-init` (one-shot) chạy `bootstrap.sh` sau khi `lakekeeper` healthy: bootstrap server, tạo warehouse
`tohaku`, tạo bốn namespace `raw`, `events`, `core`, `marts`. Script idempotent (kiểm tra `bootstrapped` và tên warehouse trước khi tạo,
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
(dữ liệu trên RustFS vẫn còn). Mất `lakekeeper-db-data` là mất con trỏ metadata của mọi bảng. HA không thuộc lát
này; yêu cầu cho môi trường thật ở `infra/README.md`, mục "Yêu cầu môi trường thật".

## Backup và khôi phục

Lakekeeper giữ toàn bộ metadata bảng (snapshot, ref, `metadata_location`) trong Postgres, nên backup là `pg_dump`
của `lakekeeper-db` (spec 2026-11-12 §5.1 mục 2):

```bash
mkdir -p .data/lake/catalog-backup                  # trước lần `up` đầu tiên của exporter
infra/services/lakekeeper/scripts/backup.sh         # -> .data/lake/catalog-backup/<UTC>.dump + .meta.json
infra/services/lakekeeper/scripts/restore.sh <dump> lakekeeper_restore   # vào DB mới, cùng server
```

- Lịch: hằng ngày, và ngay trước mọi thay đổi catalog (bootstrap, dựng lại, nâng cấp Lakekeeper).
- `.meta.json` (`created_at`, số bảng) chỉ được ghi sau khi dump xong. `dagster-status-exporter` đọc thư mục này
  (mount chỉ đọc) và phơi `tohaku_lake_catalog_backup_age_seconds`. `LakeCatalogBackupStale` (warning) bắn khi bản
  mới nhất cũ hơn 26 giờ, hoặc khi chưa có bản nào trong 26 giờ.
- `restore.sh` tạo DB rỗng rồi `pg_restore`; từ chối ghi đè DB `lakekeeper` đang chạy nếu thiếu `--force`. Khôi
  phục thật vào `lakekeeper`: `docker compose stop lakekeeper`, `restore.sh <dump> lakekeeper --force`, rồi bật lại.
- Đã thử (IC-26, `tests/integration/test_sink.py`): sau backup, sink commit thêm; DB khôi phục trỏ đúng
  `metadata_location` lúc backup và file đó còn trên RustFS.
- Catalog sau khôi phục không biết các commit sau thời điểm dump. File metadata cũ còn trên RustFS trong
  `previous-versions-max=2016` lần commit (khoảng 7 ngày với commit 5 phút; xem README sink). Các snapshot bị
  expire sau thời điểm dump thì không còn dữ liệu.
- Bản dump chỉ dùng được cùng `LAKEKEEPER__PG_ENCRYPTION_KEY` lúc dump (credential warehouse được mã hoá bằng key đó):
  backup key này cùng bản dump, ở nơi khác.
- Chỉ ở local: bản backup nằm cùng máy với catalog. Môi trường thật lưu ngoài máy (`infra/README.md`).

Monitoring: Prometheus scrape `lakekeeper:9000/metrics` (cổng metrics riêng của Lakekeeper, không publish ra host);
alert `LakekeeperDown` khi target down 2 phút.
