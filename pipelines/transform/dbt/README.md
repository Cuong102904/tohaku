# dbt: bronze `cdc_<bảng>`

Project dbt biến `bronze.cdc_<bảng>_raw` (sink Iceberg ghi, lồng nhau, kiểu thô của Avro) thành `bronze.cdc_<bảng>`: mỗi thay đổi một dòng, kiểu dữ liệu đúng nghĩa, ghi vĩnh viễn. Hợp đồng cột nằm ở `docs/superpowers/specs/2026-11-06-bronze-iceberg-ingest-design.md` §4.2. dbt không có virtualenv riêng: `dbt-core` và `dbt-trino` là dependency của project Dagster (`pipelines/orchestration/dagster/`).

## Chạy

```bash
cp pipelines/transform/dbt/profiles.yml.example "$HOME/.dbt/profiles.yml"   # hoặc đặt DBT_PROFILES_DIR
uv run --project pipelines/orchestration/dagster dbt build \
  --project-dir pipelines/transform/dbt --select bronze
```

Profile mẫu trỏ `127.0.0.1:${TOHAKU_TRINO_PORT:-18080}`, catalog `iceberg`, schema `bronze`, không xác thực. Khi chạy trong Dagster, profile thật do project Dagster cấp qua `DBT_PROFILES_DIR`.

| Biến | Tác dụng |
|---|---|
| `--vars '{schema: test_<run>}'` | Đổi namespace của cả nguồn `_raw` lẫn bảng đích (test tích hợp dùng một namespace cho mỗi lần chạy). Không đặt: dùng schema của profile. |
| `received_window_start`, `received_window_end` | Cửa sổ ISO-8601 trên `_raw.received_at`, để chạy lại một khoảng. |
| `received_window_overlap_hours` | Lùi bao nhiêu giờ so với `max(received_at)` của bảng đích khi không có `received_window_start` (mặc định 1). |

## Cách hoạt động

- **Type map là nguồn duy nhất cho kiểu cột.** `type_maps/<bảng>.yml` do `pipelines/orchestration/dagster/scripts/gen-type-map.py <Value.avsc>` sinh từ schema Avro (`uv run --project pipelines/orchestration/dagster python pipelines/orchestration/dagster/scripts/gen-type-map.py pipelines/orchestration/dagster/tests/fixtures/avro/payment_attempt.Value.avsc > pipelines/transform/dbt/type_maps/payment_attempt.yml`), commit vào repo, không sửa tay; test đơn vị so file đã commit với đầu ra của script. File là property file của dbt: khai báo `_raw` như một source (`bronze_raw.cdc_<bảng>_raw`) với `meta.type_map = [{name, raw_type, target_type, cast}]`. Macro `cdc_type_map()` đọc nó qua `graph.sources` lúc compile (dbt không đọc được file tuỳ ý trong Jinja). Source, không phải model, mang type map vì dbt chỉ cho một mục property cho mỗi model và mục đó chứa test.
- **Quy tắc kiểu:** `MicroTimestamp` (long) → `timestamp(6)`; `ZonedTimestamp` (string) → `timestamp(6) with time zone`; `Date` (int) → `date`; `MicroTime` (long) → `time(6)`; decimal giữ `decimal(38,s)`; còn lại giữ nguyên. Timestamp luôn đặt về UTC (`at_timezone(..., 'UTC')`) trước khi bỏ múi giờ, nên kết quả không phụ thuộc time zone của session Trino. `MicroTime` chưa có cột nào dùng nên chưa được kiểm trên dữ liệu thật.
- **`cdc_flatten(raw_relation, type_map, pk_columns)`** (`macros/cdc_flatten.sql`): với `op = 'd'` lấy cột từ `before`, còn lại từ `after`; thêm `op`, `is_deleted`, `source_lsn`, `source_ts_ms` (cast `timestamp(6)`), `source_txid`, `source_snapshot`, `kafka_offset`, `received_at`, `loaded_at = current_timestamp`. Trong một lô, bản trùng `(pk, source_lsn)` được loại bằng `row_number()` (giữ bản đến sớm nhất). Thêm bảng mới: thêm file `.avsc` → sinh type map → một file model vài dòng.
- **Insert-only** (`macros/insert_only.sql`, `materialized='incremental'`, `incremental_strategy='append'`): chỉ chèn dòng chưa có `(pk kép, source_lsn)` trong bảng đích, dòng đã có không bao giờ bị ghi đè. Khóa là cặp cột (`payment_id, merchant_id` và `attempt_id, merchant_id`): mọi dòng snapshot dùng chung một `source.lsn`, nên khóa một cột sẽ làm mất dòng cùng id khác merchant. Nguồn lọc `received_at >= cửa sổ`; kiểm tra tồn tại cũng chỉ quét đích trong cùng cửa sổ.
- **Partition:** `day(source_ts_ms)`, đặt qua `properties.partitioning` (dbt-trino không có config `partitioned_by` cho Iceberg). Thuộc tính khác: Parquet, zstd, file đích 256 MB. Hết hạn snapshot 7 ngày (spec §4.2) chưa đặt ở đây: Trino chỉ có procedure `expire_snapshots`, thuộc job bảo trì (lát sau).
- **Full refresh** cho cùng kết quả với incremental (IC-08), trừ `loaded_at`.

## Giới hạn đã biết

- Bản phát lại (replay) của một event đến muộn hơn cửa sổ (mặc định 1 giờ sau `max(received_at)` của đích tại thời điểm chạy) so với bản gốc thì không bị phát hiện, vì phép kiểm tra tồn tại chỉ quét đích trong cửa sổ. Đây là đánh đổi theo thiết kế: chi phí quét không tăng theo kích thước bảng. Khi cần, `received_window_start` rộng hơn mở rộng cả lọc nguồn lẫn kiểm tra tồn tại cùng lúc. Kiểm tra tồn tại không có cửa sổ là việc của lát sau nếu replay muộn thật sự xảy ra.
- Không dùng `seeds/` (thư mục giữ chỗ).

## Test

- Đơn vị (không cần stack): `tests/unit/test_type_map.py`, `tests/unit/test_cdc_flatten_render.py` trong project Dagster.
- Tích hợp (cần stack profile `lake`): `tests/integration/test_dbt_bronze.py`, IC-04, IC-06, IC-08, IC-10. Mỗi lần chạy dùng namespace `test_<run_id>` và connector sink riêng, dọn khi xong.
