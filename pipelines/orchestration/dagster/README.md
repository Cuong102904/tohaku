# Điều phối lake (Dagster, dbt, test hỗ trợ)

Module Python duy nhất của lát lake (`raw` → `events` → `core`) (decision 007: một `pyproject.toml`, `uv.lock`, `.python-version` cho mỗi runtime). Package `tohaku_lake` chứa cấu hình endpoint, client registry và Trino dùng chung, và code location Dagster điều phối dbt (`pipelines/transform/dbt/`) cùng bảo trì Iceberg. `pipelines/ingestion/iceberg-sink/` không có Python riêng.

```bash
uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit -q        # không cần stack
uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration -q # cần stack lake đang chạy
```

Marker: `runtime` (cần Kafka và registry), `lake` (cần RustFS, Lakekeeper, Trino). Test unit chạy không cần stack. CI (`.github/workflows/lake.yml`) chạy ruff, test unit và `dbt parse` với profile mẫu (không mở kết nối tới Trino); test tích hợp chạy tay (~12 phút cho `test_dagster_lake.py`, ~9 phút cho `test_dbt_events.py`, ~7 phút cho `test_sink.py`).

**Phụ thuộc:** đọc/ghi qua Trino (profile `lake`), đọc offset Kafka (admin API) và trạng thái sink qua Connect REST. Không ghi vào Kafka hay Connect ở production; test tích hợp thì tạo topic, connector và namespace riêng theo `run_id`. **Đầu vào:** `raw.<bảng>` (do sink ghi). **Đầu ra:** `events.<bảng>`, `core.stg_<bảng>`, kết quả asset check, bảng đã optimize/expire.

## Dagster

### Chạy

Trong compose (profile `lake`, image `tohaku-lake-dagster:0.1.0` build từ `Dockerfile` của module này):

```bash
docker compose -f docker-compose.yml -f infra/services/kafka-connect/lake.compose.yml --profile lake up -d --build \
  dagster-db dagster-code dagster-webserver dagster-daemon
# UI: http://127.0.0.1:13001 (TOHAKU_DAGSTER_PORT)
```

Bốn service, cùng một image và cùng `dagster.yaml` (spec 2026-11-12 §4.1):

| Service | Lệnh | Vai trò |
|---|---|---|
| `dagster-db` | Postgres 17 | lưu run, event log, schedule (`storage.postgres`) |
| `dagster-code` | `dagster code-server start -m tohaku_lake.definitions` (cổng 4000) | code location; run (dbt, bảo trì) chạy trong tiến trình con của nó |
| `dagster-webserver` | `dagster-webserver -w workspace.yaml` | UI và GraphQL |
| `dagster-daemon` | `dagster-daemon run -w workspace.yaml` | lịch, sensor, hàng đợi run, `run_monitoring` |

- Secret: `.secrets/dagster-db-password` (một dòng, mode 600; `TOHAKU_DAGSTER_DB_PASSWORD_FILE`). `infra/services/dagster/entrypoint.sh` đưa nó vào biến `DAGSTER_PG_PASSWORD` mà `dagster.yaml` đọc; Dagster không đọc secret từ file.
- `dagster.yaml` ghi rõ `scheme: postgresql+psycopg2`: SQLAlchemy 2.1 mặc định dùng psycopg 3, còn `dagster-postgres` cài psycopg2.
- `run_monitoring`: run mất worker (OOM, restart container) bị đánh FAILURE sau 180 giây thay vì giữ tag và pool mãi; launcher mặc định không resume, `run_retries` khởi một run mới (commit Iceberg là tất cả hoặc không).
- `run_retries`: bật để tag `dagster/max_retries` có hiệu lực. Mọi run dbt (do sensor hay chạy tay qua `lake_dbt_job`) mang `DBT_RUN_TAGS`: tag `tohaku/dbt-lake`, `dagster/max_runtime` 1800 giây và tối đa 3 lần retry. Cần retry vì `eager` chỉ yêu cầu run khi `raw` có snapshot mới: không retry thì một lần nạp lỗi phải chờ commit kế tiếp của sink, có thể rất lâu khi nguồn im.
- Volume `dagster-home` của bản cũ (`dagster dev`, SQLite) không được migrate: chưa chạy production, lịch sử run không cần giữ. Có thể xoá bằng `docker volume rm tohaku-cdc_dagster-home` khi không còn service nào dùng.
- Mount `pipelines/transform/dbt` (đọc ghi: dbt viết artefact vào `target/`, đã gitignore). Chạy với uid của chủ repo (`TOHAKU_SECRET_UID`, mặc định 1000). Profile dbt ở `dbt_profiles/profiles.yml` (`DBT_PROFILES_DIR`), đọc host/port Trino từ `TOHAKU_TRINO_HOST`/`TOHAKU_TRINO_PORT` (container: `trino:8080`; host: `127.0.0.1:18080`).

Trên host (không cần container): `uv run --project pipelines/orchestration/dagster dagster dev -m tohaku_lake.definitions`.

Cổng mặc định là 13001 vì Grafana (profile `monitoring`) giữ 13000.

### Asset

- Một asset `lake_dbt` (không partition, `@dbt_assets` từ manifest, `select="events core"`, `exclude="tag:recon"`, `dbt build`, nên test dbt cũng chạy và làm run thất bại nếu đỏ). Khóa asset: `events/<bảng>` và `core/stg_<bảng>`; source `raw/<bảng>` hiện như asset ngoài, không materialize được.
- Multi-asset `landing_ingest` (pool `landing_ingest`, tag `tohaku/landing`): nạp các file mới/đổi ở thư mục landing (`ibis/`, `reference/*/`) bằng PyIceberg vào `raw.landing_file`, `raw.ibis_stl_line`, `raw.ref_connector_cost`, `raw.ref_business_calendar` (trùng khoá `source` dbt). Sensor `landing_sensor` (chu kỳ tối thiểu 60 giây) giữ cursor JSON cho các file đã xác nhận trong `raw.landing_file`; khi đĩa khớp cursor thì bỏ qua tick ngay không băm lại file hay gọi catalog.
- Asset `recon_dbt` (`@dbt_assets`, `select="tag:recon"`, pool `dbt_recon`, tag `tohaku/recon-dbt`): tách riêng khỏi `lake_dbt` để lỗi hoặc bảng landing chưa có không chặn luồng CDC `events`. Kích hoạt bởi `recon_automation_sensor` (`AutomationCondition.eager()` bỏ qua thay đổi của `core.stg_payment_attempt`) khi `landing_ingest` nạp xong và bởi lịch hằng ngày `recon_dbt_daily` sau 06:00 giờ VN, truyền `--vars` gồm `schema_prefix` và `as_of` theo ngày VN (`Asia/Ho_Chi_Minh`).
- Không có partition theo ngày: `events` nạp theo snapshot Iceberg của `raw` (watermark nằm trong `events`, xem `pipelines/transform/dbt/README.md`), nên mỗi run chỉ đọc phần `raw` mới commit và không cần cửa sổ ngày. Dựng lại toàn bộ là `dbt run --select events --full-refresh` (không có nút trong Dagster: hiếm khi cần, và là thao tác có chủ ý).
- Resource `lake` (`LakeResource`): endpoint Trino/Kafka, prefix topic, tên connector sink, thư mục landing, Lakekeeper/warehouse và `schema_prefix` (rỗng ở production; `test_<run_id>_` trong test). `lake.namespace("raw" | "events" | "core")` ghép tiền tố với tên lớp.

### Lịch (giờ UTC)

| Lịch | Cron | Job | Việc |
|---|---|---|---|
| `maintenance_schedule` | `0 3 * * *` | `maintenance` | một op: `optimize` partition **trước hôm nay** của `raw` (`kafka_ts < TIMESTAMP '<hôm nay> 00:00:00 UTC'`) và `events` (`source_ts < TIMESTAMP '<hôm nay> 00:00:00'`), rồi `expire_snapshots` và `remove_orphan_files` với ngưỡng 7 ngày. **Không bao giờ xoá dòng của `raw`.** |
| `recon_dbt_daily` | `15 6 * * *` (`Asia/Ho_Chi_Minh`) | `recon_dbt_job` | chạy `dbt build --select tag:recon` hằng ngày sau cửa sổ giao file 06:00 VN để nhặt capture mới và chuyển các khoản quá hạn sang `missing_in_file`. |

Các lịch mặc định **STOPPED**; bật trong UI, hoặc đặt `TOHAKU_DAGSTER_SCHEDULES=running`. Lý do: bảng `raw.<bảng>` chỉ có sau khi sink nhận event đầu tiên, và dbt build lỗi khi source chưa có. Job bảo trì bỏ qua bảng chưa tồn tại.

**Ngưỡng 7 ngày không có đường tắt.** Đó cũng là mức tối thiểu của catalog Trino 484, nên job không cần `SET SESSION`; một retention ngắn hơn bị Trino từ chối (IC-09 kiểm). Hệ quả: nếu dbt không chạy thành công hơn 7 ngày thì snapshot mốc của `events` bị expire và lần chạy sau lỗi có hướng dẫn `dbt run --full-refresh`; check `events_watermark_valid` đỏ từ trước đó.

**Chạy đồng thời.** Hai lần nạp chồng nhau sẽ cùng đọc một khoảng snapshot của `raw` và cùng append, sinh dòng trùng trong `events` (stg_ vẫn gộp được, nhưng không nên). Ba lớp chặn: (1) `eager` không yêu cầu run mới khi một run của asset đang chạy; (2) mọi run dbt (sensor `lake_automation_sensor` và `lake_dbt_job`) mang tag `tohaku/dbt-lake`, `dagster.yaml` giới hạn tag đó còn 1 run (run coordinator có hàng đợi); (3) asset dbt nằm trong pool `dbt_lake` (giới hạn 1, `concurrency.pools.default_limit`), bao cả lần khởi từ trang asset (không mang tag của job). Giữa các thành phần khác: sink chỉ append vào `raw`, dbt chỉ append vào `events`, `optimize` là rewrite. Iceberg cho append và rewrite commit song song (rewrite chỉ xung đột khi file nó viết lại bị xoá), commit thua thì thử lại trên metadata mới. `optimize` không đụng partition hôm nay nơi sink đang ghi. `remove_orphan_files` chỉ xoá file cũ hơn 7 ngày nên không xoá file sink hay dbt đang viết dở. Compaction của `raw` tạo snapshot "replace": lần nạp kế tiếp đọc qua nó và không thêm dòng (IC-09).

### Asset check

Bảy check CDC (mỗi check gắn vào cả hai bảng `events/<bảng>`, bảng `raw_schema_matches_type_map` ở mục hợp đồng schema) và hai check cho luồng landing (`raw/landing_file`, `raw/ibis_stl_line`):

Không có check trùng khoá trên `core.stg_<bảng>`: `cdc_dedup` giữ một dòng mỗi `(pk, source_lsn)` theo cách dựng, nên ở production check đó không bao giờ đỏ mà vẫn quét cả bảng. Tính duy nhất là chốt chặn của CI: test `unique` của dbt trên `stg_` chỉ bật khi `--vars` có `ci_guards: true` (IC-11), bắt được khi ai đó đổi định nghĩa `stg_`.

| Check | Đạt khi |
|---|---|
| `delete_has_payload` | không có dòng `is_deleted` của `events` mà cột khoá null |
| `raw_to_events_lag` | `max(committed_at)` của `raw."<bảng>$snapshots"` trừ `max(raw_committed_at)` của `events` < 20 phút |
| `events_watermark_valid` | snapshot mốc của `events` (`raw_snapshot_id` của dòng có `raw_committed_at` lớn nhất) còn trong `raw."<bảng>$snapshots"`. Đỏ: lần dbt sau sẽ lỗi, chạy `dbt run --full-refresh` |
| `raw_has_no_delete_files` | `raw."<bảng>$files"` không có file `content <> 0`: `table_changes` không đọc được snapshot có delete file, và `raw` không bao giờ bị `DELETE` |
| `duplicate_rate` | tỉ lệ dòng `events` mà `core.stg_` gộp lại ≤ 1%. **Chỉ cảnh báo** (`AssetCheckSeverity.WARN`): replay tạo bản trùng là bình thường, trùng đều đặn thì không |
| `sink_lag` | (0) topic tồn tại khi bảng `raw` đã có (topic bị xoá thì đỏ, không coi là "không lag"); (1) lag của consumer group `connect-<connector>` (admin API, `read_committed`) ≤ 1.000 message mỗi partition; (2) chỉ khi group còn lag (> 0): offset mới nhất sink đã ghi ≥ end offset − 1 − 1.000 (so offset, không đếm, vì marker transaction để lại khoảng trống). "Offset đã ghi" là max của `raw._kafka.offset` và `events.kafka_offset` (chỉ dùng khi topic có 1 partition, vì `events` không có cột partition) |
| `landing_no_rejected_24h` | không có dòng `status = 'rejected'` trong `raw.landing_file` trong 24 giờ qua (**Chỉ cảnh báo** `WARN`; kéo theo alert `LakeLandingFileRejected` từ metric `tohaku_lake_landing_rejected_files_total{connector}`) |
| `landing_fresh_<nguồn>` (ibis, kestrel, heron, bank_statement, fraud_reports, reference) | file `loaded` mới nhất của nguồn trong `raw.landing_file` không quá SLA của sổ hợp đồng `landing/contracts.py` (ngày làm việc theo ảnh chụp `raw.ref_business_calendar` mới nhất, hoặc ngày thường; `ERROR`; thay `ibis_file_fresh` và `fraud_report_fresh`). Metric `tohaku_landing_last_file_age_seconds{source}`, alert `TohakuLandingStale`. **Lưu ý ở local:** các check này và alert luôn đỏ vì dữ liệu giả lập dừng ở quá khứ. |

Bảng chưa tồn tại thì check đạt kèm ghi chú.

Prometheus không scrape Dagster. `sink_lag` là chỗ duy nhất đo lag theo offset **đã commit** của group sink; alert `LakeSinkNoCommit` chỉ thấy lag fetch của consumer (xem `pipelines/ingestion/iceberg-sink/README.md` mục Monitoring). Check chỉ chạy khi asset được materialize hoặc khi chạy check tay, nên lịch phải bật thì mới có tín hiệu đều.

### Runbook: nạp lại từ Kafka

`raw` giữ mọi event, nên dựng lại `events` không cần Kafka (`dbt run --select events --full-refresh`). Nạp lại từ Kafka chỉ để đưa lại những record **chưa vào `raw`** (sink FAILED vì bản ghi hỏng, mất topic), trong 7 ngày retention Kafka:

```bash
bash pipelines/ingestion/iceberg-sink/scripts/replay.sh tohaku-iceberg-cdc tohaku.oltp.public.payment_attempt 0 <offset>
```

Script dừng connector (`PUT /connectors/<c>/stop`), chờ `STOPPED`, `PATCH /connectors/<c>/offsets` về offset cần, `PUT /resume`, chờ `RUNNING` (KIP-875, Kafka Connect 4.1). `raw` nhận lại các record, lần nạp kế tiếp đưa chúng vào `events` (bản trùng nằm lại ở `events`, `core.stg_` gộp lại; IC-14). Đặt offset **qua** bản ghi hỏng thì bỏ qua nó (IC-22); bản ghi hỏng vẫn nằm trong Kafka. Tìm offset theo thời điểm: `kafka-get-offsets.sh --time <ms>` trong container `kafka`.

### Test tích hợp (`tests/integration/test_dagster_lake.py`, ~12 phút)

> **Cảnh báo: chạy trên stack dùng chung, có test gây gián đoạn.** Test dùng namespace, topic và connector riêng theo `run_id`, nhưng chung worker Connect, Lakekeeper, Trino với sink production và Debezium. IC-07 SIGKILL cả worker Connect (mọi connector dừng tới khi worker lên lại), IC-12 restart Lakekeeper (mọi commit Iceberg của sink production lỗi trong lúc đó). Hai test này **bị skip** trừ khi `TOHAKU_ALLOW_DISRUPTIVE_TESTS=1`; helper trong `tests/support/sink.py` cũng tự từ chối. Chỉ bật khi chấp nhận ngắt Connect/Lakekeeper (không có nguồn thật đang chạy, không có demo):
>
> ```bash
> TOHAKU_ALLOW_DISRUPTIVE_TESTS=1 uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dagster_lake.py -v
> ```
>
> Sau SIGKILL, worker được bật lại bằng `docker compose ... start connect` (không `up`), nên container không bị tạo lại từ bộ file compose khác (ví dụ thiếu overlay nối network nguồn).

Chạy asset, check và job ngay trong tiến trình (`materialize`, `execute_in_process`), resource trỏ `127.0.0.1` và ba namespace `test_<run_id>_raw|_events|_core`; không cần container dagster. IC-07 (SIGKILL worker Connect giữa batch 1.000 event, `raw` = 1.000 offset khác nhau, `events` = 1.000), IC-11 (tự ghi dòng riêng; 14 kết quả check đạt; thay view `stg_` bằng bảng có dòng trùng thì test `unique` của dbt (`ci_guards`) đỏ; chạy lại dbt thì xanh), IC-09 (3 commit, `maintenance` còn 1 file mỗi bảng, số dòng không đổi, retention ngắn hơn 7 ngày bị từ chối, expire còn 1 snapshot; ca multipart), IC-12 (restart Lakekeeper), IC-14 (`replay.sh` về offset 0: `events` thêm bản trùng, `stg_` không đổi), IC-17 (200 event phát hai lần: `duplicate_rate` cảnh báo nhưng run vẫn thành công), IC-20 (expire snapshot mốc: check đỏ trước, dbt lỗi có hướng dẫn, `--full-refresh` khôi phục), IC-22 (sink FAILED vì giá trị không ép được kiểu, `replay.sh` qua offset hỏng, số bản ghi thiếu bằng số bản ghi hỏng), IC-23 (`DELETE` một dòng của `raw`: `raw_has_no_delete_files` đỏ). `TOHAKU_EVIDENCE_DIR` giữ transcript replay và danh sách file của ca multipart.

### Phát hiện khi dựng

- **Trino 484, `optimize WHERE`**: chỉ nhận vị từ mà partition thực thi trọn. Trên `day(kafka_ts)` phải là `kafka_ts < TIMESTAMP '<ngày> 00:00:00 UTC'`; `kafka_ts < DATE '<ngày>'` hay một mốc giữa ngày đều lỗi `Unexpected FilterNode found in plan`.
- `expire_snapshots`/`remove_orphan_files` với ngưỡng dưới mức tối thiểu của catalog (7 ngày) cần `SET SESSION iceberg.expire_snapshots_min_retention`; job `maintenance` cố ý không dùng, chỉ test (`expire_raw_snapshots`) hạ mức đó trên kết nối riêng.
- `kafka_ts` là timestamp record Kafka (xem README `iceberg-sink`), không phải lúc commit. Vì watermark của `events` là snapshot Iceberg chứ không phải `kafka_ts`, record commit muộn vẫn vào ở lần nạp sau (IC-18).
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
| `TOHAKU_DAGSTER_SCHEDULES` | `stopped` (`running` để bật sẵn hai lịch) |

## Test hỗ trợ (`tests/support/`)

Cô lập theo `run_id` (`^[a-z0-9]{6,16}$`, `new_run_id()` / `require_run_id()`): topic `tohaku.oltp.<run_id>.public.<bảng>`, ba namespace Iceberg `test_<run_id>_raw|_events|_core`, prefix S3 `test/<run_id>/`.

- `DebeziumFixtureProducer` ghi event đúng hình dạng envelope Debezium (Avro, wire format `0x00` + contentId 4 byte) từ các `.avsc` fixture. Đăng ký schema dưới subject mang `run_id` rồi mới ghi; `evolve_value_schema` đăng ký thêm một phiên bản schema (cho IC-21, IC-22). `emit_in_aborted_transaction` dùng producer transactional (`transactional.id=fixture-<run_id>`) rồi abort, cho IC-15. Broker không tự tạo topic nên producer tự tạo topic của run (`ensure_topics`) và có `delete_topics` để dọn.
- `LakeFixture` tạo và xoá ba namespace qua Lakekeeper REST (`create_namespaces`, `drop_namespaces`); xoá từng bảng (purge) và view trước khi xoá namespace. `prefix`, `namespaces`, `raw_namespace` cho tên của run.
- Code Avro tham khảo `pipelines/ingestion/debezium/src/tohaku_cdc/avro.py` bằng cách viết lại phần cần, không import chéo module (007 mục 8).

Fixture `.avsc` lấy từ registry do Debezium thật đăng ký: xem `tests/fixtures/avro/README.md` (nguồn, ngày export, cách tạo lại).
