# dbt: bronze `cdc_<bảng>`

Project dbt biến `bronze.cdc_<bảng>_raw` (sink Iceberg ghi, lồng nhau, kiểu thô của Avro) thành `bronze.cdc_<bảng>`: mỗi thay đổi một dòng, kiểu dữ liệu đúng nghĩa, ghi vĩnh viễn. Hợp đồng cột nằm ở `docs/superpowers/specs/2026-11-06-bronze-iceberg-ingest-design.md` §4.2. dbt không có virtualenv riêng: `dbt-core` và `dbt-trino` là dependency của project Dagster (`pipelines/orchestration/dagster/`).

**Phụ thuộc:** Trino (profile `lake`) đọc/ghi catalog `iceberg` qua Lakekeeper. **Đầu vào:** `bronze.cdc_<bảng>_raw` (sink Iceberg ghi). **Đầu ra:** `bronze.cdc_<bảng>` và kết quả 8 data test. Lịch chạy và backfill do Dagster lo (`pipelines/orchestration/dagster/README.md`).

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
| `allow_full_refresh` | `true` mới cho `--full-refresh` dựng lại bảng (chỉ test). Mặc định `false`: `--full-refresh` bị bỏ qua, xem "Full refresh bị khoá". |

## Cách hoạt động

- **Type map là nguồn duy nhất cho kiểu cột.** `type_maps/<bảng>.yml` do `pipelines/orchestration/dagster/scripts/gen-type-map.py <Value.avsc>` sinh từ schema Avro (`uv run --project pipelines/orchestration/dagster python pipelines/orchestration/dagster/scripts/gen-type-map.py pipelines/orchestration/dagster/tests/fixtures/avro/payment_attempt.Value.avsc > pipelines/transform/dbt/type_maps/payment_attempt.yml`), commit vào repo, không sửa tay; test đơn vị so file đã commit với đầu ra của script. File là property file của dbt: khai báo `_raw` như một source (`bronze_raw.cdc_<bảng>_raw`) với `meta.type_map = [{name, raw_type, target_type, cast}]`. Macro `cdc_type_map()` đọc nó qua `graph.sources` lúc compile (dbt không đọc được file tuỳ ý trong Jinja). Source, không phải model, mang type map vì dbt chỉ cho một mục property cho mỗi model và mục đó chứa test.
- **Quy tắc kiểu:** `MicroTimestamp` (long) → `timestamp(6)`; `ZonedTimestamp` (string) → `timestamp(6) with time zone`; `Date` (int) → `date`; `MicroTime` (long) → `time(6)`; decimal giữ `decimal(38,s)`; còn lại giữ nguyên. Timestamp luôn đặt về UTC (`at_timezone(..., 'UTC')`) trước khi bỏ múi giờ, nên kết quả không phụ thuộc time zone của session Trino. `MicroTime` chưa có cột nào dùng nên chưa được kiểm trên dữ liệu thật.
- **`cdc_flatten(raw_relation, type_map, pk_columns)`** (`macros/cdc_flatten.sql`): với `op = 'd'` lấy cột từ `before`, còn lại từ `after`; thêm `op`, `is_deleted`, `source_lsn`, `source_ts_ms` (cast `timestamp(6)`), `source_txid`, `source_snapshot`, `kafka_offset`, `received_at`, `loaded_at = current_timestamp`. Trong một lô, bản trùng `(pk, source_lsn)` được loại bằng `row_number()` (giữ bản đến sớm nhất). Thêm bảng mới: thêm file `.avsc` → sinh type map → một file model vài dòng.
- **Insert-only** (`macros/insert_only.sql`, `materialized='incremental'`, `incremental_strategy='append'`): chỉ chèn dòng chưa có `(pk kép, source_lsn)` trong bảng đích, dòng đã có không bao giờ bị ghi đè. Khóa là cặp cột (`payment_id, merchant_id` và `attempt_id, merchant_id`): mọi dòng snapshot dùng chung một `source.lsn`, nên khóa một cột sẽ làm mất dòng cùng id khác merchant. Nguồn lọc `received_at >= cửa sổ`. Kiểm tra tồn tại **không** cắt theo `received_at`. `received_at` là timestamp của record Kafka: nạp lại từ Kafka giữ nguyên `received_at` cũ, còn Debezium phát lại (snapshot lại) thì có `received_at` mới; cả hai giữ nguyên `source_ts_ms`, nên đích chỉ bị giới hạn theo khoảng ngày nghiệp vụ của lô đang xử lý (`source_ts_ms` từ min đến max + 1 ngày, Iceberg cắt theo partition ngày). Bản gốc cũ bao nhiêu cũng vẫn bị so khớp, nên khử trùng đúng bất kể cửa sổ nào nạp dòng đó.
- **Dòng tới trễ:** watermark mặc định (`max(received_at)` của đích trừ 1 giờ) **không** bảo đảm nhặt dòng sink commit muộn, vì `received_at` là lúc ghi vào Kafka chứ không phải lúc commit. Dagster luôn truyền cửa sổ tường minh (lịch: 3 ngày gần nhất, bằng retention của `_raw`), nên dòng muộn trong phạm vi đó vẫn vào; cũ hơn thì backfill partition ngày đó, check `raw_unloaded` báo khi còn dòng như vậy (xem `pipelines/orchestration/dagster/README.md`). Chạy dbt tay không có `received_window_start` thì chỉ dựa vào watermark 1 giờ.
- **Partition:** `day(source_ts_ms)`, đặt qua `properties.partitioning` (dbt-trino không có config `partitioned_by` cho Iceberg). Thuộc tính khác: Parquet, zstd, file đích 256 MB. Hết hạn snapshot 7 ngày (spec §4.2) do job `expire` của Dagster (Task 5, bảo trì hằng ngày, giữ 7 ngày cho `cdc_<bảng>`) đảm nhiệm, không phải dbt. dbt không đặt được thuộc tính bảng `history.expire.max-snapshot-age-ms`: Trino 484 từ chối khoá đó trong `extra_properties` ("Illegal keys in extra_properties"), và `ALTER TABLE ... SET PROPERTIES` dùng cùng kiểm tra. Cố ý không dùng `post_hook`: nó thêm một commit catalog mỗi lần chạy và gắn bảo trì vào nạp dữ liệu.
- **Full refresh bị khoá.** `cdc_<bảng>` là lịch sử vĩnh viễn, còn `_raw` chỉ giữ 3 ngày. Dựng lại từ `_raw` chỉ cho cùng kết quả với incremental (IC-08, trừ `loaded_at`) **khi `_raw` còn đủ toàn bộ lịch sử**, tức là trong 3 ngày đầu đời của bảng; sau đó full refresh xoá mất mọi thay đổi cũ hơn 3 ngày mà không báo lỗi. Vì vậy model đặt `full_refresh: false` (qua `var('allow_full_refresh', false)`): `dbt ... --full-refresh` vẫn chạy như incremental, không đụng dòng cũ. Chỉ test IC-08 (namespace riêng) truyền `--vars '{allow_full_refresh: true}'`. Muốn dựng lại thật ở production thì phải nạp lại từ Kafka trước (retention 7 ngày, runbook trong README Dagster), và vẫn mất phần cũ hơn đó.
- **Đổi schema** (`on_schema_change: append_new_columns`): cột mới ở nguồn (sink tự thêm vào `_raw`, sinh lại type map) được `ALTER TABLE ... ADD COLUMN` vào `cdc_<bảng>`, dòng cũ đọc `NULL`. Cột bị bỏ khỏi type map vẫn nằm trong bảng (dòng mới `NULL`), không bao giờ bị xoá. Đã thử trên Trino 484/Iceberg với dbt-trino 1.11.0 (thêm một cột vào model incremental append, lần chạy sau thêm cột và chèn tiếp).

## Giới hạn đã biết

- Khóa khử trùng là `(pk, source_lsn)`; một replay có `source_ts_ms` khác bản gốc (không xảy ra với Debezium thật) sẽ nằm ngoài khoảng ngày được so khớp.
- Không dùng `seeds/` (thư mục giữ chỗ).

## Test

- Đơn vị (không cần stack): `tests/unit/test_type_map.py`, `tests/unit/test_cdc_flatten_render.py` trong project Dagster.
- `dbt parse` không mở kết nối tới Trino, nên chạy được offline với profile mẫu (CI `.github/workflows/lake.yml` làm vậy, đặt `TOHAKU_TRINO_PORT=1` để mọi lần thử kết nối đều lỗi):

```bash
mkdir -p /tmp/dbt-profiles && cp pipelines/transform/dbt/profiles.yml.example /tmp/dbt-profiles/profiles.yml
TOHAKU_TRINO_PORT=1 uv run --project pipelines/orchestration/dagster dbt parse \
  --project-dir pipelines/transform/dbt --profiles-dir /tmp/dbt-profiles --no-partial-parse
```

- Tích hợp (cần stack profile `lake`): `tests/integration/test_dbt_bronze.py`, IC-04, IC-06, IC-08, IC-10. Mỗi lần chạy dùng namespace `test_<run_id>` và connector sink riêng, dọn khi xong.
