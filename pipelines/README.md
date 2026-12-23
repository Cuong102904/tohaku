# Pipelines

| Thư mục | Nội dung | Trạng thái |
|---|---|---|
| [ingestion/debezium/](ingestion/debezium/README.md) | CDC PostgreSQL → Kafka cho toàn bộ 13 bảng OLTP | Code xong; nghiệm thu nguồn thật và benchmark BLOCKED |
| [ingestion/iceberg-sink/](ingestion/iceberg-sink/README.md) | Kafka → Iceberg `raw.<bảng>` (Iceberg Kafka Connect sink, cấu hình connector và script vòng đời) | Test xanh trên stack local bằng fixture Avro; chưa nghiệm thu với nguồn thật |
| [transform/dbt/](transform/dbt/README.md) | dbt dựng `events`, `core` (staging, đối soát, tiền tệ/tranh chấp) và `marts` (hiệu suất, đối soát, phí/biên, refund/dispute) | Test xanh trên stack local; xem `docs/STATUS.md` |
| [orchestration/dagster/](orchestration/dagster/README.md) | Dagster điều phối dbt, nạp file landing, bảo trì Iceberg; package `tohaku_lake` | Unit test xanh; xem `docs/STATUS.md` |

Trạng thái chính thức và bằng chứng của từng lát nằm ở [docs/STATUS.md](../docs/STATUS.md); cột Trạng thái ở trên chỉ là tóm tắt.

Mỗi pipeline là một module Python độc lập (`pyproject.toml` + `uv.lock` riêng), không dùng uv
workspace ở gốc repo. Riêng `iceberg-sink` và `dbt` không có Python riêng: test và dependency của
chúng nằm trong project Dagster. Code và comment viết tiếng Anh; tài liệu viết tiếng Việt.
