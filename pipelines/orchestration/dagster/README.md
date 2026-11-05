# Điều phối lake (Dagster, dbt, test hỗ trợ)

Module Python duy nhất của lát bronze (decision 007: một `pyproject.toml`, `uv.lock`, `.python-version` cho mỗi runtime). Package `tohaku_lake` chứa cấu hình endpoint, client registry và Trino dùng chung; Dagster và dbt sẽ được thêm vào đây ở các task sau. `pipelines/ingestion/iceberg-sink/` không có Python riêng.

```bash
uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit -q        # không cần stack
uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration -q # cần stack lake đang chạy
```

Marker: `runtime` (cần Kafka và registry), `lake` (cần RustFS, Lakekeeper, Trino). Test unit chạy không cần stack.

## Phiên bản ghim (lấy lúc dựng, 2026-11-06)

| Gói | Phiên bản |
|---|---|
| `dagster`, `dagster-webserver` | 1.13.28 |
| `dagster-dbt` | 0.29.28 |
| `dbt-core` | 1.12.6 |
| `dbt-trino` | 1.11.0 |
| `trino` (client Python) | 0.340.0 |
| `confluent-kafka[avro,schemaregistry]` | 2.11.1 |
| `httpx`, `PyYAML`, `pytest`, `ruff` | 0.28.1, 6.0.2, 8.4.2, 0.14.0 |

## Biến môi trường (mặc định chạy từ host)

| Biến | Mặc định |
|---|---|
| `TOHAKU_KAFKA_BOOTSTRAP` | `127.0.0.1:19092` |
| `TOHAKU_REGISTRY_URL` | `http://127.0.0.1:18081` |
| `TOHAKU_CONNECT_URL` | `http://127.0.0.1:18083` |
| `TOHAKU_TRINO_URL` | `http://127.0.0.1:18080` |
| `TOHAKU_LAKEKEEPER_URL` | `http://127.0.0.1:18181` |
| `TOHAKU_TOPIC_PREFIX` | `tohaku.oltp` |

## Test hỗ trợ (`tests/support/`)

Cô lập theo `run_id` (`^[a-z0-9]{6,16}$`, `new_run_id()` / `require_run_id()`): topic `tohaku.oltp.<run_id>.public.<bảng>`, namespace Iceberg `test_<run_id>`, prefix S3 `test/<run_id>/`.

- `DebeziumFixtureProducer` ghi event đúng hình dạng envelope Debezium (Avro, wire format `0x00` + contentId 4 byte) từ các `.avsc` fixture. Đăng ký schema dưới subject mang `run_id` rồi mới ghi. `emit_in_aborted_transaction` dùng producer transactional (`transactional.id=fixture-<run_id>`) rồi abort, cho IC-15. Broker không tự tạo topic nên producer tự tạo topic của run (`ensure_topics`) và có `delete_topics` để dọn.
- `LakeFixture` tạo và xoá namespace qua Lakekeeper REST; `drop_namespace` xoá từng bảng (purge) trước khi xoá namespace.
- Code Avro tham khảo `pipelines/ingestion/debezium/src/tohaku_cdc/avro.py` bằng cách viết lại phần cần, không import chéo module (007 mục 8).

Fixture `.avsc` lấy từ registry do Debezium thật đăng ký: xem `tests/fixtures/avro/README.md` (nguồn, ngày export, cách tạo lại).
