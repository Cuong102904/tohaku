# Điều phối lake (Dagster, dbt, test hỗ trợ)

Module Python duy nhất của lát bronze (decision 007: một `pyproject.toml`, `uv.lock`, `.python-version` cho mỗi runtime). Package `tohaku_lake` chứa cấu hình endpoint, client registry và Trino dùng chung, và code location Dagster điều phối dbt (`pipelines/transform/dbt/`) cùng bảo trì Iceberg. `pipelines/ingestion/iceberg-sink/` không có Python riêng.

```bash
uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit -q        # không cần stack
uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration -q # cần stack lake đang chạy
```

Marker: `runtime` (cần Kafka và registry), `lake` (cần RustFS, Lakekeeper, Trino). Test unit chạy không cần stack. CI (`.github/workflows/lake.yml`) chạy ruff, test unit và `dbt parse` với profile mẫu (không mở kết nối tới Trino); test tích hợp chạy tay (~12 phút cho `test_dagster_lake.py`, ~7 phút cho `test_sink.py`).

**Phụ thuộc:** đọc/ghi qua Trino (profile `lake`), đọc offset Kafka (admin API) và trạng thái sink qua Connect REST. Không ghi vào Kafka hay Connect ở production; test tích hợp thì tạo topic, connector và namespace riêng theo `run_id`. **Đầu vào:** `bronze.cdc_<bảng>_raw` (do sink ghi). **Đầu ra:** `bronze.cdc_<bảng>`, kết quả asset check, bảng đã optimize/expire.

## Dagster

### Chạy

Trong compose (profile `lake`, image `tohaku-lake-dagster:0.1.0` build từ `Dockerfile` của module này):

```bash
docker compose -f docker-compose.yml -f infra/services/kafka-connect/lake.compose.yml --profile lake up -d --build dagster
# UI: http://127.0.0.1:13001 (TOHAKU_DAGSTER_PORT)
```

Container chạy `dagster dev -m tohaku_lake.definitions`, mount `pipelines/transform/dbt` (đọc ghi: dbt viết manifest và artefact vào `target/`, đã gitignore) volume `dagster-home` (`DAGSTER_HOME`, lịch sử run) và `dagster.yaml` của module (chỉ đọc, đè lên `$DAGSTER_HOME/dagster.yaml`: run coordinator có hàng đợi, giới hạn đồng thời, tắt telemetry). Chạy với uid của chủ repo (`TOHAKU_SECRET_UID`, mặc định 1000). Không mount secret nào: Trino không có xác thực, Kafka cũng vậy. Profile dbt nằm ở `dbt_profiles/profiles.yml` (`DBT_PROFILES_DIR`), đọc host/port Trino từ `TOHAKU_TRINO_HOST`/`TOHAKU_TRINO_PORT` (container: `trino:8080`; host: `127.0.0.1:18080`).

Trên host (không cần container): `uv run --project pipelines/orchestration/dagster dagster dev -m tohaku_lake.definitions`.

Cổng mặc định là 13001 vì Grafana (profile `monitoring`) giữ 13000.

### Asset và partition

- `bronze/cdc_payment_intent`, `bronze/cdc_payment_attempt`: hai model dbt (`@dbt_assets` từ manifest, `dbt build`, nên test dbt cũng chạy và làm run thất bại nếu đỏ). Source `_raw` hiện như asset ngoài (`bronze/cdc_<bảng>_raw`), không materialize được.
- Partition theo **ngày của `received_at`** (UTC), `DailyPartitionsDefinition(start_date="2026-01-01", end_offset=1)`; `end_offset=1` để ngày hôm nay (chưa hết) cũng là một partition. Một run partition truyền `--vars '{schema, received_window_start: <ngày> 00:00 UTC, received_window_end: <ngày+1> 00:00 UTC}'`. Backfill một ngày là chạy lại insert-only cho đúng các dòng nhận trong ngày đó, idempotent. Chạy nhiều ngày một lúc là một lệnh dbt (`BackfillPolicy.single_run`).
- Resource `lake` (`LakeResource`): endpoint Trino/Kafka, prefix topic, tên connector sink, và `schema_name` (namespace Iceberg: `bronze` ở production, `test_<run_id>` trong test).

### Lịch (giờ UTC)

| Lịch | Cron | Job | Việc |
|---|---|---|---|
| `bronze_dbt_schedule` | `*/10 * * * *` | `bronze_dbt_job` | mỗi tick một run gộp ba partition **hôm nay, hôm qua và hôm kia** (bằng 3 ngày retention của `_raw`; insert-only nên ngày đã nạp rẻ); bỏ qua tick (`SkipReason`) khi một run của job còn `QUEUED`/`STARTING`/`STARTED`/`CANCELING` |
| `optimize_raw_schedule` | `0 * * * *` | `optimize_raw` | `ALTER TABLE ... EXECUTE optimize WHERE received_at < TIMESTAMP '<hôm nay> 00:00:00 UTC'` trên hai bảng `_raw`, không đụng partition sink đang ghi |
| `optimize_bronze_schedule` | `0 2 * * *` | `optimize_bronze` | optimize `cdc_<bảng>` với `source_ts_ms < TIMESTAMP '<hôm nay> 00:00:00'` |
| `expire_schedule` | `0 3 * * *` | `expire` | `expire_snapshots` rồi `remove_orphan_files` cho cả bốn bảng (`_raw` 3 ngày, `cdc_` 7 ngày), sau đó xoá dòng `_raw` nhận trước nửa đêm UTC của 3 ngày trước, có chốt chặn (dưới) |

Các lịch mặc định **STOPPED**; bật trong UI, hoặc đặt `TOHAKU_DAGSTER_SCHEDULES=running`. Lý do: bảng `bronze.cdc_<bảng>_raw` chỉ có sau khi sink nhận event đầu tiên, và dbt build lỗi khi source chưa có. Job bảo trì bỏ qua bảng chưa tồn tại.

**Phạm vi nạp tự động: 3 ngày.** Dòng có `received_at` (timestamp record Kafka) thuộc hôm nay, hôm qua hoặc hôm kia (UTC) được lịch nạp, kể cả khi sink commit muộn (sink dừng qua cuối tuần, nạp lại offset gần). Dòng cũ hơn (sink dừng lâu hơn, nạp lại từ Kafka xa hơn, một ngày từng chạy lỗi) **không** được lịch nạp: phải backfill partition của ngày đó bằng tay (UI: asset -> Materialize -> chọn partition) trước khi job `expire` xoá chúng khỏi `_raw`; nếu đã bị xoá thì theo runbook nạp lại từ Kafka. Tín hiệu là check `raw_unloaded` (dưới): đỏ khi còn dòng `_raw` nhận hơn 1 giờ trước mà chưa có trong `cdc_`, kèm số dòng và `received_at` cũ nhất. Job `expire` cũng từ chối xoá các dòng đó (chốt chặn dưới), nên không mất dữ liệu, chỉ là `_raw` không được dọn cho tới khi backfill.

**Chạy đồng thời.** Hai lần nạp insert-only chồng nhau trên cùng bảng sẽ cùng qua kiểm tra `NOT EXISTS` và cùng append, sinh dòng trùng trong `cdc_`. Ba lớp chặn: (1) lịch bỏ qua tick khi run trước chưa xong; (2) mọi run của `bronze_dbt_job` mang tag `tohaku/dbt-bronze`, `dagster.yaml` giới hạn tag đó còn 1 run (run coordinator có hàng đợi), nên run tay hay backfill của job xếp hàng thay vì chạy song song; (3) asset dbt nằm trong pool `dbt_bronze` (giới hạn 1, `concurrency.pools.default_limit`), bao cả backfill khởi từ trang asset (không mang tag của job). Giữa các thành phần khác: sink chỉ append vào `_raw`, dbt chỉ append vào `cdc_`, `optimize` là rewrite. Iceberg cho append và rewrite commit song song (rewrite chỉ xung đột khi file nó viết lại bị xoá), commit thua thì thử lại trên metadata mới. `optimize_raw` không đụng partition hôm nay nơi sink đang ghi. `DELETE` của `expire` là thao tác row-level trên partition cũ; nếu đụng commit khác thì Trino/Iceberg thử lại hoặc job đỏ, chạy lại an toàn. `remove_orphan_files` chỉ xoá file cũ hơn retention (3 hoặc 7 ngày), nên không xoá file sink hay dbt đang viết dở.

**Chốt chặn xoá `_raw`** (`check_raw_retention`): job `expire` từ chối xoá (raise `RawRetentionBlocked`, run đỏ, không xoá dòng nào của bảng đó) khi (1) chưa từng có lần materialize thành công của cả hai asset dbt, hoặc lần gần nhất không muộn hơn `received_at` lớn nhất trong phần sẽ xoá (đọc từ Dagster instance; config `last_dbt_success` chỉ để test hoặc ghi đè có chủ ý), hoặc (2) còn dòng sẽ xoá mà `(pk, source_lsn)` chưa có trong `cdc_<bảng>` (anti-join). Điều (2) cần vì asset được partition: một lần chạy thành công của hôm nay không chứng minh ngày bị xoá đã từng được nạp. Cách gỡ: backfill partition của các ngày đó rồi chạy lại `expire`. Ngoài ra chính câu `DELETE` chỉ xoá dòng mà `(pk, source_lsn)` đã có trong `cdc_<bảng>` (`(...) IN (SELECT pk..., source_lsn FROM cdc_<bảng>)`), nên một commit của sink chen vào giữa lúc kiểm tra và lúc xoá cũng không làm mất dòng chưa nạp.

### Asset check

Năm check, mỗi check gắn vào cả hai asset (UI: 5 check, 10 kết quả):

| Check | Đạt khi |
|---|---|
| `no_duplicate_key` | `count(*) = count(distinct (pk, merchant_id, source_lsn))` trên `cdc_<bảng>` |
| `delete_has_payload` | không có dòng `is_deleted` mà cột khoá null |
| `raw_to_bronze_lag` | `max(received_at)` của `_raw` trừ của `cdc_<bảng>` < 20 phút |
| `raw_unloaded` | không có dòng `_raw` nào nhận (`received_at`) hơn 1 giờ trước mà `(pk, source_lsn)` chưa có trong `cdc_<bảng>` (anti-join, mọi ngày còn trong `_raw`, không chỉ 3 ngày của lịch). Đỏ thì mô tả ghi số dòng và `received_at` cũ nhất: backfill partition các ngày đó |
| `sink_lag` | (0) topic tồn tại khi bảng `_raw` đã có (topic bị xoá thì đỏ, không coi là "không lag"); (1) lag của consumer group `connect-<connector>` (admin API, `read_committed`) ≤ 1.000 message mỗi partition; (2) chỉ khi group còn lag (> 0): offset mới nhất sink đã ghi ≥ end offset − 1 − 1.000 (so offset, không đếm, vì marker transaction để lại khoảng trống). "Offset đã ghi" là max của `_raw._kafka.offset` (3 ngày) và `cdc_<bảng>.kafka_offset` (vĩnh viễn; chỉ dùng khi topic có 1 partition, vì `cdc_` không có cột partition), nên bảng nhàn rỗi mà retention đã làm rỗng `_raw` không bị báo đỏ oan |

Bảng chưa tồn tại thì check đạt kèm ghi chú.

Prometheus không scrape Dagster. `sink_lag` là chỗ duy nhất đo lag theo offset **đã commit** của group sink; alert `LakeSinkNoCommit` chỉ thấy lag fetch của consumer (xem `pipelines/ingestion/iceberg-sink/README.md` mục Monitoring). Check chỉ chạy khi asset được materialize hoặc khi chạy check tay, nên lịch phải bật thì mới có tín hiệu đều.

### Runbook: nạp lại từ Kafka

Backfill từ `_raw` được tối đa 3 ngày (retention `_raw`). Xa hơn, tới 7 ngày retention Kafka:

```bash
bash pipelines/ingestion/iceberg-sink/scripts/replay.sh tohaku-iceberg-cdc tohaku.oltp.public.payment_attempt 0 <offset>
```

Script dừng connector (`PUT /connectors/<c>/stop`), chờ `STOPPED`, `PATCH /connectors/<c>/offsets` về offset cần, `PUT /resume`, chờ `RUNNING` (KIP-875, Kafka Connect 4.1). `_raw` nhận lại các record; record giữ timestamp Kafka nên `received_at` giữ ngày cũ: backfill các partition ngày đó trong Dagster, insert-only chặn trùng nên `cdc_` không đổi số dòng (IC-14). Tìm offset theo thời điểm: `kafka-get-offsets.sh --time <ms>` trong container `kafka`.

### Test tích hợp (`tests/integration/test_dagster_lake.py`, ~12 phút)

> **Cảnh báo: chạy trên stack dùng chung, có test gây gián đoạn.** Test dùng namespace, topic và connector riêng theo `run_id`, nhưng chung worker Connect, Lakekeeper, Trino với sink production và Debezium. IC-07 SIGKILL cả worker Connect (mọi connector dừng tới khi worker lên lại), IC-12 restart Lakekeeper (mọi commit Iceberg của sink production lỗi trong lúc đó). Hai test này **bị skip** trừ khi `TOHAKU_ALLOW_DISRUPTIVE_TESTS=1`; helper trong `tests/support/sink.py` cũng tự từ chối. Chỉ bật khi chấp nhận ngắt Connect/Lakekeeper (không có nguồn thật đang chạy, không có demo):
>
> ```bash
> TOHAKU_ALLOW_DISRUPTIVE_TESTS=1 uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dagster_lake.py -v
> ```
>
> Sau SIGKILL, worker được bật lại bằng `docker compose ... start connect` (không `up`), nên container không bị tạo lại từ bộ file compose khác (ví dụ thiếu overlay nối network nguồn).

Chạy asset, check và job ngay trong tiến trình (`materialize`, `execute_in_process`), resource trỏ `127.0.0.1` và namespace `test_<run_id>`; không cần container dagster. IC-07 (SIGKILL worker Connect giữa batch 1.000 event, `_raw` = 1.000 offset khác nhau, `cdc_` = 1.000), IC-11 (tự ghi dòng riêng; 10 kết quả check đạt; chèn tay một dòng trùng thì `no_duplicate_key` đỏ; xoá và chạy lại partition thì xanh lại), `test_late_commit_not_dropped` (dòng nhận 2 ngày trước, commit bây giờ: `raw_unloaded` đỏ, run của lịch nạp nó, check xanh lại), IC-09 (3 commit, optimize còn 1 file, expire còn 1 snapshot, số dòng không đổi; ca multipart), IC-12 (restart Lakekeeper), IC-14 (`replay.sh` về offset 0), `test_raw_retention_blocked_when_dbt_stale`. `TOHAKU_EVIDENCE_DIR` giữ transcript replay và danh sách file của ca multipart.

### Phát hiện khi dựng

- **Trino 484, `optimize WHERE`**: chỉ nhận vị từ mà partition thực thi trọn. Trên `day(received_at)` phải là `received_at < TIMESTAMP '<ngày> 00:00:00 UTC'`; `received_at < DATE '<ngày>'` hay một mốc giữa ngày đều lỗi `Unexpected FilterNode found in plan`.
- **Trino 484, anti-join**: `NOT EXISTS` tương quan trên biểu thức `CASE` lỗi `Given correlated subquery is not supported`; chốt chặn retention dùng `LEFT JOIN ... WHERE c.source_lsn IS NULL`.
- `expire_snapshots`/`remove_orphan_files` với ngưỡng dưới mức tối thiểu của catalog cần `SET SESSION iceberg.expire_snapshots_min_retention`/`remove_orphan_files_min_retention` trên **cùng kết nối** (`trino.execute_all`).
- `received_at` là timestamp record Kafka (xem README `iceberg-sink`), nên watermark/partition của dbt theo ngày ghi vào Kafka. Một record tới sink trễ hơn `max(received_at) - 1 h` vẫn vào `cdc_` vì run của lịch dùng cửa sổ 3 ngày gần nhất, không dùng watermark mặc định; cũ hơn thì cần backfill (check `raw_unloaded` báo).
- Giờ: session Trino theo múi giờ máy khách (ở đây `Asia/Ho_Chi_Minh`); mọi mốc trong code là UTC tường minh.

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
| `TOHAKU_SINK_CONNECTOR` | `tohaku-iceberg-cdc` (group của `sink_lag`: `connect-<tên>`) |
| `TOHAKU_TRINO_HOST`, `TOHAKU_TRINO_PORT` | `127.0.0.1`, `18080` (profile dbt) |
| `TOHAKU_DBT_PROJECT_DIR` | `pipelines/transform/dbt` của checkout (container: `/opt/tohaku/dbt`) |
| `TOHAKU_DAGSTER_SCHEDULES` | `stopped` (`running` để bật sẵn bốn lịch) |

## Test hỗ trợ (`tests/support/`)

Cô lập theo `run_id` (`^[a-z0-9]{6,16}$`, `new_run_id()` / `require_run_id()`): topic `tohaku.oltp.<run_id>.public.<bảng>`, namespace Iceberg `test_<run_id>`, prefix S3 `test/<run_id>/`.

- `DebeziumFixtureProducer` ghi event đúng hình dạng envelope Debezium (Avro, wire format `0x00` + contentId 4 byte) từ các `.avsc` fixture. Đăng ký schema dưới subject mang `run_id` rồi mới ghi. `emit_in_aborted_transaction` dùng producer transactional (`transactional.id=fixture-<run_id>`) rồi abort, cho IC-15. Broker không tự tạo topic nên producer tự tạo topic của run (`ensure_topics`) và có `delete_topics` để dọn.
- `LakeFixture` tạo và xoá namespace qua Lakekeeper REST; `drop_namespace` xoá từng bảng (purge) trước khi xoá namespace.
- Code Avro tham khảo `pipelines/ingestion/debezium/src/tohaku_cdc/avro.py` bằng cách viết lại phần cần, không import chéo module (007 mục 8).

Fixture `.avsc` lấy từ registry do Debezium thật đăng ký: xem `tests/fixtures/avro/README.md` (nguồn, ngày export, cách tạo lại).
