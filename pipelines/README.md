# pipelines/

Logic nạp, biến đổi và điều phối dữ liệu, nhóm theo chức năng rồi theo công nghệ (decision `007`).

| Thư mục | Nội dung | Trạng thái |
|---|---|---|
| `ingestion/debezium/` | Tooling `tohaku-cdc`, mẫu connector, manifest cột, test và benchmark của lát CDC | Có code |

Mỗi module Python có `pyproject.toml`, `uv.lock` và môi trường riêng; không có project Python ở gốc repo hay ở đây.
Các module Iceberg sink, nạp file, dbt và Dagster chỉ được tạo khi làm đến lát tương ứng.
