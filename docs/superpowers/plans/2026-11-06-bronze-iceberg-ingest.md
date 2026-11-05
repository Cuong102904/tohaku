# Lớp bronze: nạp CDC từ Kafka vào Iceberg — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Mỗi thay đổi trên `payment_intent`/`payment_attempt` ở Kafka (Avro) nằm trong bảng Iceberg `bronze.cdc_<bảng>` trên RustFS trong vòng 15 phút, đúng một lần, truy vấn được bằng Trino, với bảo trì và kiểm tra chạy theo lịch trong Dagster.

**Architecture:** Iceberg Kafka Connect sink 1.9.2 (chung cụm Connect với Debezium) ghi envelope nguyên văn vào `bronze.cdc_<bảng>_raw` (append-only, commit 5 phút, partition `days(received_at)`, giữ 3 ngày). dbt-trino flatten + khử trùng insert-only theo `(pk kép, source_lsn)` sang `bronze.cdc_<bảng>` (vĩnh viễn, partition `days(source_ts_ms)`). Dagster chỉ chạy lịch dbt, bảo trì Iceberg qua Trino và asset check; vòng đời sink do script trong module `iceberg-sink/`.

**Tech Stack:** Kafka 4.1.1 + Connect, Apicurio 3.3.3, Iceberg Kafka Connect 1.9.2, RustFS 1.0.4, Lakekeeper v0.14.2 (+ Postgres 17.11), Trino 484, dbt-core + dbt-trino, Dagster + dagster-dbt, Python 3.12 + uv, pytest, `confluent-kafka[avro,schemaregistry]`, `trino` (Python client), Docker Compose.

**Spec:** `docs/superpowers/specs/2026-11-06-bronze-iceberg-ingest-design.md` (nền: `docs/decisions/006`, `007`, `008`).

## Global Constraints

- Comment, docstring, identifier tiếng Anh; tài liệu và README tiếng Việt. Commit **không** có `Co-Authored-By` hay attribution AI (AGENTS.md thắng nhắc nhở harness).
- Git: nhánh `feat/bronze-iceberg-ingest` trong worktree riêng (`superpowers:using-git-worktrees`). Chỉ remote `customer`; không push khi chưa được yêu cầu; không reset/clean/stash.
- Không dữ liệu thẻ/cá nhân thật. Fixture sinh từ schema Avro export từ registry.
- Phiên bản ghim: `rustfs/rustfs:1.0.4`, `quay.io/lakekeeper/catalog:v0.14.2`, `trinodb/trino:484`, `postgres:17.11` (digest như `registry-db`), sink zip `https://hub-downloads.confluent.io/api/plugins/iceberg/iceberg-kafka-connect/versions/1.9.2/iceberg-iceberg-kafka-connect-1.9.2.zip` sha256 `85f87006000b201d3266166b82ef7bf569f2819d0b1387679db6531dc7394916`. Lấy digest image lúc pull, ghi vào `docker-compose.yml` và `infra/services/versions.lock.json`. Image Connect mới: `tohaku-cdc-connect:4.1.1-3.3.2-iceberg1.9.2`.
- Secret trong `.secrets/` (mode 600, mount `/run/secrets/*`), không literal trong compose/JSON/Dockerfile: `rustfs-root` (hai dòng `access-key=`/`secret-key=`), `lakekeeper-db-password`, `lakekeeper.properties`, `iceberg-sink.properties`, `trino-iceberg.properties`.
- Cổng publish chỉ `127.0.0.1`: RustFS `TOHAKU_RUSTFS_PORT` 19000 (console 19001), Lakekeeper `TOHAKU_LAKEKEEPER_PORT` 18181, Trino `TOHAKU_TRINO_PORT` 18080, Dagster `TOHAKU_DAGSTER_PORT` 13001 (Grafana giữ 13000).
- Service mới nằm trong profile `lake` của `docker-compose.yml` gốc; secret sink mount vào `connect` qua overlay `infra/services/kafka-connect/lake.compose.yml` (mẫu `source-network.compose.yml`). Core CDC chạy được khi profile tắt.
- Credential vending **không** dùng; key S3 tĩnh ở Lakekeeper warehouse, sink, Trino. `path-style-access=true` ở cả ba; region `us-east-1`.
- Sink chạy raw lồng nhau, `consumer.override.isolation.level=read_committed`, `errors.tolerance=none`, không `upsert`/`cdc` mode, không `DebeziumTransform`.
- Test integration dùng **chung stack chính**, cô lập bằng `run_id`: topic `tohaku.oltp.<run_id>.public.<bảng>`, namespace `test_<run_id>`, prefix S3 `test/<run_id>/`, connector `tohaku-iceberg-test-<run_id>`, control topic `tohaku-iceberg-control-test-<run_id>`, dbt schema `test_<run_id>`. Chỉ dọn tài nguyên mang `run_id` của mình. Từ chối chạy nếu `run_id` không khớp `^[a-z0-9]{6,16}$`.
- `pipelines/ingestion/iceberg-sink/` **không** có `pyproject.toml`. Mọi Python của lát này nằm trong `pipelines/orchestration/dagster/`.

## Review Focus

1. **Event `op = d` với `after` null**: bảng sạch phải có đủ cột nguồn lấy từ `before` và `is_deleted = true`, không phải một dòng toàn null. Test `test_delete_row_uses_before` (Task 4).
2. **Cùng khóa `(attempt_id, merchant_id)` nhưng khác merchant trong cùng snapshot (cùng LSN)**: cả hai dòng phải có mặt. Test `test_same_id_different_merchant_both_kept` (Task 4).
3. **Sink commit trễ hơn watermark dbt** (event `received_at` cũ hơn `max(received_at) - 1h` tới muộn): dòng đó vẫn phải vào bảng sạch ở lần chạy sau hoặc qua backfill, không bị bỏ im lặng. Test `test_late_commit_not_dropped` (Task 5).
4. **Job xoá `_raw` quá 3 ngày chạy khi dbt đã hỏng nhiều ngày**: không được xoá dòng chưa MERGE. Test `test_raw_retention_blocked_when_dbt_stale` (Task 5).
5. **Schema Avro thêm cột nullable** (DDL `ADD COLUMN` qua registry): sink evolve `_raw`, dbt không gãy, cột mới xuất hiện ở bảng sạch sau khi cập nhật type map; thiếu type map thì test `fixture_matches_registry` phải đỏ chứ không im lặng. Test `test_added_nullable_column_detected` (Task 2).

---

### Task 1: Hạ tầng lake — RustFS, Lakekeeper, Trino, bootstrap

**Files:**
- Modify: `docker-compose.yml` (thêm `rustfs`, `rustfs-init`, `lakekeeper-db`, `lakekeeper-migrate`, `lakekeeper`, `lakekeeper-init`, `trino`, profile `lake`; volume `rustfs-data`, `lakekeeper-db-data`)
- Create: `infra/services/rustfs/README.md`, `infra/services/rustfs/init-buckets.sh`
- Create: `infra/services/lakekeeper/README.md`, `infra/services/lakekeeper/bootstrap.sh`
- Create: `infra/services/trino/config.properties`, `infra/services/trino/jvm.config`, `infra/services/trino/catalog/iceberg.properties`, `infra/services/trino/README.md`
- Create: `infra/services/lake/smoke.sh`
- Modify: `infra/services/versions.lock.json` (`base_images` thêm 3 image), `.secrets/` (mẫu trong README, không commit)
- Modify: `infra/README.md` (thêm profile `lake`)

**Interfaces:**
- Produces: endpoint trong mạng compose `http://rustfs:9000`, `http://lakekeeper:8181/catalog`, `http://trino:8080`; warehouse `tohaku`, bucket `tohaku-lake` (key-prefix `warehouse`) và `tohaku-landing`; namespace `bronze` đã tồn tại.
- Produces: `infra/services/lakekeeper/bootstrap.sh` idempotent (chạy hai lần không lỗi): bootstrap server, tạo warehouse `tohaku` (storage profile `s3`, `flavor=s3-compat`, `endpoint=http://rustfs:9000`, `path-style-access=true`, `sts-enabled=false`, `region=us-east-1`, `bucket=tohaku-lake`, `key-prefix=warehouse`, credential `access-key` từ `/run/secrets/rustfs-root`), tạo namespace `bronze`. Nhận tham số `--namespace <name>` để test tạo namespace `test_<run_id>`.
- Produces: `infra/services/lake/smoke.sh` thoát 0 khi `SHOW SCHEMAS FROM iceberg` qua Trino có `bronze`.

- [ ] **Step 1: Viết `smoke.sh`** gọi `docker compose exec trino trino --execute "SHOW SCHEMAS FROM iceberg"` và grep `bronze`; chạy thử, thấy lỗi vì chưa có service.
- [ ] **Step 2: Thêm 7 service vào compose** với profile `lake`, `mem_limit` (rustfs 512m, lakekeeper 512m, lakekeeper-db 256m, trino 2g), healthcheck (rustfs `GET /health`, lakekeeper `GET /health`, trino `GET /v1/info` có `"starting":false`), `depends_on` theo thứ tự rustfs-init → lakekeeper-migrate → lakekeeper → lakekeeper-init; trino chờ lakekeeper-init. Secret mount theo Global Constraints. `rustfs-init` dùng image `rustfs` hoặc `curlimages/curl` ghim digest, chạy `init-buckets.sh` (PUT bucket bằng `curl --aws-sigv4`, bỏ qua 409).
- [ ] **Step 3: Viết `bootstrap.sh`** (bash + curl + `jq` nếu image có; nếu không, `python3 -c`): lấy warehouse-uuid từ `GET /catalog/v1/config?warehouse=tohaku` → `defaults.prefix`; mọi POST coi 409/400 "already exists" là thành công.
- [ ] **Step 4: Trino catalog** `iceberg.properties`: `connector.name=iceberg`, `iceberg.catalog.type=rest`, `iceberg.rest-catalog.uri=http://lakekeeper:8181/catalog`, `iceberg.rest-catalog.warehouse=tohaku`, `fs.s3.enabled=true`, `s3.endpoint=http://rustfs:9000`, `s3.region=us-east-1`, `s3.path-style-access=true`, `s3.aws-access-key=${ENV:TRINO_S3_ACCESS_KEY}`, `s3.aws-secret-key=${ENV:TRINO_S3_SECRET_KEY}` (env nạp từ `/run/secrets/trino-iceberg.properties` bằng entrypoint wrapper nhỏ). `jvm.config` không có `GCLockerRetryAllocationCount`.
- [ ] **Step 5: Chạy** `docker compose --profile lake up -d --build`, rồi `bootstrap.sh` hai lần, rồi `smoke.sh`. Expected: exit 0, thấy `bronze`.
- [ ] **Step 6: Ghi digest** ba image vào compose và `versions.lock.json`; viết README ba service (mục đích, cổng, secret, cách bootstrap, điểm lỗi duy nhất).
- [ ] **Step 7: Commit** `infra: thêm profile lake (RustFS, Lakekeeper, Trino) và bootstrap warehouse`.

---

### Task 2: Project Python Dagster, fixture Avro và producer test

**Files:**
- Create: `pipelines/orchestration/dagster/{pyproject.toml,uv.lock,.python-version,README.md}`
- Create: `pipelines/orchestration/dagster/src/tohaku_lake/__init__.py`, `src/tohaku_lake/settings.py`, `src/tohaku_lake/registry.py`, `src/tohaku_lake/trino.py`
- Create: `pipelines/orchestration/dagster/scripts/export-avro-fixtures.sh`
- Create: `pipelines/orchestration/dagster/tests/fixtures/avro/README.md` + các file `.avsc` export
- Create: `pipelines/orchestration/dagster/tests/support/{__init__.py,producer.py,runid.py,lake.py}`
- Test: `tests/unit/test_producer.py`, `tests/unit/test_runid.py`, `tests/integration/test_fixture_registry.py`

**Interfaces:**
- Produces: `Settings` (env `TOHAKU_KAFKA_BOOTSTRAP` mặc định `127.0.0.1:19092`, `TOHAKU_REGISTRY_URL` `http://127.0.0.1:18081`, `TOHAKU_CONNECT_URL` `http://127.0.0.1:18083`, `TOHAKU_TRINO_URL` `http://127.0.0.1:18080`, `TOHAKU_LAKEKEEPER_URL` `http://127.0.0.1:18181`, `TOHAKU_TOPIC_PREFIX` `tohaku.oltp`).
- Produces: `registry.py`: `fetch_schema(subject: str) -> dict` qua `<registry>/apis/ccompat/v7/subjects/<subject>/versions/latest`; `register_schema(subject, schema: dict) -> int`.
- Produces: `trino.py`: `query(sql: str) -> list[tuple]` (client `trino`, catalog `iceberg`), `execute(sql: str) -> None`.
- Produces: `tests/support/runid.py`: `new_run_id() -> str` (`^[a-z0-9]{6,16}$`), `require_run_id(value) -> str` (raise `ValueError` nếu sai dạng).
- Produces: `tests/support/producer.py`: `class DebeziumFixtureProducer(bootstrap, registry_url, topic_prefix, run_id)` với `topic(table) -> str`, `emit(table: str, op: Literal["r","c","u","d"], key: dict, before: dict|None, after: dict|None, lsn: int, txid: int, ts_ms: int, snapshot: str = "false") -> None`, `emit_tombstone(table, key)`, `emit_in_aborted_transaction(table, rows)` (producer transactional, abort), `flush()`. Mã hóa Avro theo `.avsc` fixture với wire format 5 byte (`0x00` + contentId big-endian) sau khi `register_schema` trả id.
- Produces: `tests/support/lake.py`: `LakeFixture(run_id)` với `namespace`, `create_namespace()`, `drop_namespace()` (xoá bảng rồi namespace qua Lakekeeper REST), `s3_prefix`.
- Produces: fixture `.avsc`: `payment_intent.Value.avsc`, `payment_attempt.Value.avsc`, `payment_intent-value.avsc`, `payment_attempt-value.avsc`, `payment_intent-key.avsc`, `payment_attempt-key.avsc`, `Source.avsc`, `event.block.avsc`.

- [ ] **Step 1: Tạo project** `pyproject.toml` (`name = "tohaku-lake"`, Python `>=3.12,<3.13`, deps: `dagster`, `dagster-webserver`, `dagster-dbt`, `dbt-core`, `dbt-trino`, `trino`, `confluent-kafka[avro,schemaregistry]==2.11.1`, `httpx==0.28.1`, `PyYAML==6.0.2`; group test `pytest==8.4.2`, lint `ruff==0.14.0`; markers `runtime`, `lake`). Ghim bản mới nhất của dagster/dbt tại thời điểm chạy và ghi vào README. `uv lock`.
- [ ] **Step 2: Export fixture Avro** bằng `export-avro-fixtures.sh`: dựng stack CDC với `oltp_test` của simulator như spike Avro 2026-10-21 (README module debezium mục stack test), đăng ký Debezium, chờ snapshot, `GET /apis/ccompat/v7/subjects/<s>/versions/latest` cho 8 subject, ghi `.avsc` đã format. README fixture ghi: Debezium 3.3.2, ngày export, lệnh tạo lại. Nếu không dựng được stack nguồn (handoff BLOCKED), ghi rõ trong README và **dừng task để hỏi**, không tự suy schema.
- [ ] **Step 3: Test đỏ** `test_runid.py` (`new_run_id` khớp regex; `require_run_id("BAD id")` raise), `test_producer.py` (dùng `fastavro` giải mã lại bytes mà `_encode()` của producer sinh: `op`, `source.lsn`, `source.txId`, `source.snapshot`, `before is None` với `c`; tombstone là value `None`; topic của `payment_attempt` với run_id `abc123` là `tohaku.oltp.abc123.public.payment_attempt`).
- [ ] **Step 4: Chạy** `uv run --project pipelines/orchestration/dagster pytest tests/unit -q` → FAIL (ImportError).
- [ ] **Step 5: Cài** `settings.py`, `registry.py`, `trino.py`, `runid.py`, `producer.py`, `lake.py` theo Interfaces.
- [ ] **Step 6: Chạy unit** → PASS.
- [ ] **Step 7: Test integration** `test_fixture_registry.py::test_fixture_matches_registry` (marker `lake`): với stack chạy, `register_schema` các fixture vào subject có prefix `run_id`, đọc lại, so bằng với file; và `test_added_nullable_column_detected`: đăng ký bản có thêm cột nullable, hàm `diff_schema(fixture, registry) -> list[str]` trả tên cột mới (hàm này trong `registry.py`). Chạy → PASS. Dọn subject theo run_id.
- [ ] **Step 8: Commit** `lake: project Dagster, fixture Avro export từ registry và producer test`.

---

### Task 3: Iceberg sink — plugin, module, đăng ký, IC-01/02/03/05/13/15

**Files:**
- Modify: `infra/services/kafka-connect/Dockerfile` (ADD zip sink, unzip vào `/opt/kafka/plugins/iceberg-sink`), `docker-compose.yml` (tag image connect mới), `infra/services/versions.lock.json` (`iceberg_sink` url/sha256, `built_images`)
- Create: `infra/services/kafka-connect/lake.compose.yml` (mount `.secrets/iceberg-sink.properties` vào `connect`)
- Modify: `infra/services/kafka/init-topics.sh` (thêm `tohaku-iceberg-control`, policy `delete`)
- Create: `pipelines/ingestion/iceberg-sink/{README.md,connectors/cdc-oltp.json,scripts/register.sh,scripts/status.sh,scripts/render.sh}`
- Create: `pipelines/orchestration/dagster/tests/support/sink.py`
- Test: `pipelines/orchestration/dagster/tests/integration/test_sink.py`, `tests/unit/test_sink_template.py`, `tests/unit/test_no_secret_literal.py`

**Interfaces:**
- Consumes: Task 1 endpoint/bootstrap; Task 2 producer, `LakeFixture`, `trino.query`.
- Produces: `connectors/cdc-oltp.json` = JSON ở spec §5 cộng `transforms=received,kafkameta` với `transforms.received.type=org.apache.kafka.connect.transforms.InsertField$Value`, `transforms.received.timestamp.field=received_at`, `iceberg.tables.default-partition-by=days(received_at)`, `iceberg.tables.auto-create-props.write.format.default=parquet`, `...write.parquet.compression-codec=zstd`, `...write.target-file-size-bytes=134217728`, `...history.expire.max-snapshot-age-ms=259200000`, `...write.metadata.delete-after-commit.enabled=true`, `...write.metadata.previous-versions-max=20`. Placeholder `{{TOPIC_PREFIX}}`, `{{NAMESPACE}}`, `{{CONNECTOR_SUFFIX}}`, `{{CONTROL_TOPIC}}`.
- Produces: `scripts/render.sh <prefix> <namespace> <suffix> <control-topic>` in JSON đã thay; `scripts/register.sh [render args]` PUT `/connectors/tohaku-iceberg-<suffix>/config` (mặc định suffix `cdc`); `scripts/status.sh <name>` in trạng thái task và `consumer lag` của group `connect-<name>`.
- Produces: `tests/support/sink.py`: `SinkFixture(run_id)` với `register()`, `delete()`, `wait_commit(table, min_rows, timeout_s=420)`, `kill_connect_task(name)`, `restart_connect()`.

- [ ] **Step 1: Unit test đỏ** `test_sink_template.py` (render với prefix `tohaku.oltp.abc123` tạo `topics` và `route-regex` đúng, `isolation.level=read_committed`, `errors.tolerance=none`, không có khóa `upsert`/`cdc`/`DebeziumTransform`), `test_no_secret_literal.py` (grep `docker-compose.yml`, `lake.compose.yml`, `cdc-oltp.json`, Dockerfile không chứa giá trị trong `.secrets/*` và không có chuỗi `rustfsadmin`).
- [ ] **Step 2: Cài** Dockerfile, control topic, template, ba script; build image; `register.sh` bản chính; `status.sh` thấy `RUNNING`.
- [ ] **Step 3: Unit** → PASS.
- [ ] **Step 4: Integration đỏ** `test_sink.py` (marker `lake`, fixture `run_id`, `LakeFixture`, `SinkFixture`, producer; tạo topic test qua admin API với `cleanup.policy=delete`): `test_ic01_types_and_partition` (100 event `payment_attempt` đủ kiểu; qua Trino: `op`, `source.lsn`, `_kafka.offset` đúng; `amount` là `bigint`; cột `created_at` trong `after` là `bigint` micro giây; `received_at` kiểu `timestamp(6) with time zone`; `SELECT partition FROM "<t>$partitions"` có `received_at_day`; thuộc tính bảng qua Lakekeeper REST có zstd), `test_ic02_trino_reads_files` (`$files` ≥ 1, `count(*)` = 100), `test_ic03_only_table_topics` (ghi 1 message lên topic heartbeat của run_id; không có bảng heartbeat trong namespace), `test_ic05_tombstone_skipped` (3 `d` + 3 tombstone → 3 dòng `op='d'`, task vẫn `RUNNING`), `test_ic15_read_committed` (`emit_in_aborted_transaction` 10 dòng rồi 5 dòng commit → bảng chỉ +5). Mỗi test gọi `wait_commit` (commit interval cho connector test đặt 60 s qua placeholder `{{COMMIT_MS}}`).
- [ ] **Step 5: Chạy** → PASS. Nếu `default-partition-by` không nhận, thêm bước `ALTER TABLE ... SET PROPERTIES partitioning = ARRAY['day(received_at)']` trong `register.sh` sau khi bảng xuất hiện, ghi finding vào README.
- [ ] **Step 6: Dọn**: `SinkFixture.delete()`, drop bảng và namespace, xoá topic test. Chạy lại cả file lần hai thấy xanh (idempotent).
- [ ] **Step 7: Commit** `ingestion: Iceberg sink vào Connect, module iceberg-sink và test IC-01/02/03/05/15`.

---

### Task 4: dbt — macro `cdc_flatten`, type map, hai model, IC-04/06/08/10

**Files:**
- Create: `pipelines/transform/dbt/{dbt_project.yml,profiles.yml.example,README.md}`
- Create: `pipelines/transform/dbt/macros/cdc_flatten.sql`, `macros/insert_only.sql`
- Create: `pipelines/transform/dbt/models/bronze/{schema.yml,cdc_payment_intent.sql,cdc_payment_attempt.sql}`
- Create: `pipelines/transform/dbt/seeds/` (không dùng), `pipelines/transform/dbt/type_maps/{payment_intent.yml,payment_attempt.yml}`
- Create: `pipelines/orchestration/dagster/scripts/gen-type-map.py`
- Test: `pipelines/orchestration/dagster/tests/unit/test_type_map.py`, `tests/unit/test_cdc_flatten_render.py`, `tests/integration/test_dbt_bronze.py`

**Interfaces:**
- Consumes: Task 3 bảng `_raw` (schema §4.1), Task 2 `trino.query`, fixture `.avsc`.
- Produces: `type_maps/<table>.yml`: danh sách `{name, raw_type, target_type, cast}` sinh bởi `gen-type-map.py <Value.avsc> > type_maps/<table>.yml`; quy tắc: `io.debezium.time.MicroTimestamp` (long) → `timestamp(6)` cast `from_unixtime_nanos(x * 1000)`; `ZonedTimestamp` (string) → `timestamp(6) with time zone` cast `from_iso8601_timestamp(x)`; `io.debezium.time.Date` (int) → `date` cast `date_add('day', x, DATE '1970-01-01')`; `MicroTime` → `time(6)`; decimal → giữ `decimal(38,s)`; còn lại giữ nguyên.
- Produces: macro `cdc_flatten(raw_relation, type_map_path, pk_columns: list)` trả SELECT: mọi cột trong type map lấy `coalesce(after.c, before.c)` khi `op = 'd'` thì từ `before`, cast theo map; cộng `op`, `is_deleted`, `source_lsn`, `source_ts_ms` (cast), `source_txid`, `source_snapshot`, `kafka_offset`, `received_at`, `loaded_at = current_timestamp`.
- Produces: macro `insert_only` dùng với `materialized='incremental'`, `incremental_strategy='append'`: `WHERE NOT EXISTS (SELECT 1 FROM {{ this }} t WHERE t.<pk...> = s.<pk...> AND t.source_lsn = s.source_lsn AND t.received_at >= <window_start>)` và lọc nguồn `received_at >= <window_start>` với `window_start = var('received_window_start', max(received_at) của this trừ 1 giờ)`, `received_window_end` tuỳ chọn.
- Produces: hai model partition `['day(source_ts_ms)']`, `unique_key` kép theo spec; `schema.yml` test dbt `unique` trên `(pk kép, source_lsn)`, `not_null` cho pk và `source_lsn`.

- [ ] **Step 1: Unit đỏ** `test_type_map.py` (chạy `gen-type-map.py` trên fixture `payment_attempt.Value.avsc`: cột `created_at` → `timestamp(6)`; cột decimal giữ scale; mọi cột trong `.avsc` có mặt; không có cột ngoài `.avsc`), `test_cdc_flatten_render.py` (render macro qua `dbt compile` với profile trỏ Trino, hoặc Jinja thuần với stub; assert SQL có `from_unixtime_nanos`, có `CASE WHEN op = 'd' THEN before.`, có `NOT EXISTS`, có cả hai cột pk trong điều kiện).
- [ ] **Step 2: Cài** script, macro, model, schema.yml; `profiles.yml.example` (`type: trino`, `method: none`, `host 127.0.0.1`, `port ${TOHAKU_TRINO_PORT}`, `catalog iceberg`, `schema bronze`, `threads 2`). Dagster project cung cấp profile thật qua env.
- [ ] **Step 3: Unit** → PASS.
- [ ] **Step 4: Integration đỏ** `test_dbt_bronze.py` (marker `lake`; dùng SinkFixture/producer của Task 3 ghi vào namespace `test_<run_id>`; chạy `dbt build --select bronze --vars '{schema: test_<run_id>}'` qua `subprocess`): `test_ic04_flatten` (100 event; `cdc_payment_attempt` có 100 dòng; `created_at` kiểu `timestamp(6)`; `status` đúng; `test_delete_row_uses_before`: dòng `d` có `attempt_id` và `is_deleted`), `test_ic06_duplicates_collapsed` (emit lại 50 event cùng lsn → `_raw` 150, sạch 100), `test_same_id_different_merchant_both_kept` (2 dòng snapshot cùng `attempt_id`, khác `merchant_id`, cùng lsn → 2 dòng), `test_ic08_full_refresh_equals_incremental` (hash `ORDER BY` toàn bảng trước/sau `--full-refresh`), `test_ic10_column_policy_respected` (cột trong `column-policy.yaml` đánh dấu loại không có trong `information_schema.columns` của cả hai bảng; đọc policy YAML trực tiếp, không import module debezium).
- [ ] **Step 5: Chạy** → PASS. Dọn như Task 3.
- [ ] **Step 6: Commit** `transform: dbt bronze flatten + insert-only theo (pk, lsn), type map từ Avro`.

---

### Task 5: Dagster — asset dbt, lịch, bảo trì, asset check, runbook; IC-07/09/11/12/14

**Files:**
- Create: `pipelines/orchestration/dagster/src/tohaku_lake/{definitions.py,assets_dbt.py,maintenance.py,checks.py,kafka_admin.py}`
- Create: `pipelines/orchestration/dagster/Dockerfile`, `docker-compose.yml` thêm service `dagster` (profile `lake`, mount dbt project, env profile Trino, secret `trino-iceberg.properties`), `infra/services/versions.lock.json` (`built_images`)
- Create: `pipelines/ingestion/iceberg-sink/scripts/replay.sh` (runbook nạp lại từ Kafka)
- Test: `tests/unit/test_maintenance_sql.py`, `tests/unit/test_checks_sql.py`, `tests/integration/test_dagster_lake.py`

**Interfaces:**
- Consumes: Task 4 dbt project; Task 2 `trino.execute`; Task 3 `SinkFixture.kill_connect_task`, `status.sh`.
- Produces: `assets_dbt.py`: `@dbt_assets` từ manifest với `DailyPartitionsDefinition(start_date="2026-01-01")`, partition → `--vars received_window_start/end`; `ScheduleDefinition` cron `*/10 * * * *` chạy partition hôm nay.
- Produces: `maintenance.py`: hàm thuần `optimize_sql(table, before_day) -> str` (`ALTER TABLE ... EXECUTE optimize WHERE received_at < DATE '<before_day>'` cho `_raw`; `source_ts_ms` cho bảng sạch), `expire_sql(table, retention) -> list[str]` (`SET SESSION iceberg.expire_snapshots_min_retention`, `expire_snapshots`, `remove_orphan_files`), `raw_retention_sql(table, cutoff) -> str`; job `optimize_raw` cron `0 * * * *`, `optimize_bronze` `0 2 * * *`, `expire` `0 3 * * *`; `expire` chỉ chạy `raw_retention_sql` khi `last_success(dbt asset) > max(received_at) của phần sẽ xoá` (đọc từ Dagster instance), ngược lại raise với thông điệp rõ.
- Produces: `checks.py`: `@asset_check` `no_duplicate_key`, `delete_has_payload`, `raw_to_bronze_lag` (< 20 phút), `sink_lag` (qua `kafka_admin.consumer_lag(group) -> dict[(topic,partition), int]`, ngưỡng 1.000 message).
- Produces: `replay.sh <connector> <topic> <partition> <offset>`: `PUT /connectors/<c>/stop`, `PATCH /connectors/<c>/offsets` body `{"offsets":[{"partition":{"kafka_topic":..,"kafka_partition":..},"offset":{"kafka_offset":..}}]}`, `PUT /connectors/<c>/resume`.

- [ ] **Step 1: Unit đỏ** `test_maintenance_sql.py` (ba hàm sinh SQL chứa đúng bảng, đúng ngưỡng ngày, `remove_orphan_files` sau `expire_snapshots`), `test_checks_sql.py` (SQL của `no_duplicate_key` dùng `count(distinct (attempt_id, merchant_id, source_lsn))`).
- [ ] **Step 2: Cài** 5 module, Dockerfile (uv, mẫu `infra/services/cdc-tools/Dockerfile`), service `dagster`; `dagster dev` lên ở `127.0.0.1:13001` thấy 2 asset, 4 check, 4 lịch.
- [ ] **Step 3: Unit** → PASS.
- [ ] **Step 4: Integration đỏ** `test_dagster_lake.py` (marker `lake`; chạy job/asset qua `dagster` Python API `materialize(...)` với resource trỏ stack): `test_ic07_restart_no_loss` (1.000 event, `kill_connect_task` sau 2 s, `restart_connect`, chờ 2 commit, chạy asset dbt → sạch = 1.000, `_raw` không trùng offset), `test_ic09_optimize_and_expire` (3 commit → `$files` ≥ 3; `optimize_raw` với `before_day = ngày mai` cho test → 1 file; `expire` → 1 snapshot; count không đổi; **thêm ca multipart**: connector test với `write.target-file-size-bytes=5242880` và 60.000 event nhỏ → file > 5 MB đọc được), `test_ic11_checks` (checks pass; chèn tay 1 dòng trùng qua Trino → `no_duplicate_key` fail), `test_ic12_lakekeeper_restart` (`docker compose restart lakekeeper`; sink commit tiếp; Trino đọc lại), `test_ic14_replay` (sau IC-06 gọi `replay.sh` về offset 0 → `_raw` tăng, sạch không đổi), `test_late_commit_not_dropped` (emit event với `ts_ms` cũ nhưng sink nhận bây giờ → vào sạch vì watermark theo `received_at`), `test_raw_retention_blocked_when_dbt_stale` (đặt `last_success` giả cũ → job `expire` raise, `_raw` không mất dòng).
- [ ] **Step 5: Chạy** → PASS. Dọn.
- [ ] **Step 6: Commit** `orchestration: Dagster asset dbt, bảo trì Iceberg, asset check và runbook replay`.

---

### Task 6: Monitoring, tài liệu, chốt phiên bản

**Files:**
- Modify: `infra/monitoring/prometheus.yml` (scrape `lakekeeper:8181/metrics`, `trino:8080/metrics` nếu có; `dagster` không), `infra/monitoring/alerts/*.yml` (thêm `LakeSinkTaskNotRunning` 5m, `LakeSinkNoCommit` 20m dùng JMX `iceberg`/`sink-task-metrics`; `LakekeeperDown`, `TrinoDown`), Grafana dashboard thêm panel sink lag và số file `_raw` (từ Trino qua exporter? — **không**; dùng metric Connect sẵn có, số file để Dagster check)
- Modify: `README.md` gốc (sơ đồ thêm RustFS/Lakekeeper/Trino/dbt/Dagster, bảng trạng thái), `pipelines/ingestion/iceberg-sink/README.md`, `pipelines/transform/dbt/README.md`, `pipelines/orchestration/dagster/README.md`, `infra/README.md`
- Modify: `infra/services/versions.lock.json` (đầy đủ), `.github/workflows/*` (thêm unit test project dagster và `dbt parse`)
- Test: `promtool check rules`, `uv run pytest tests/unit`, `dbt parse`

- [ ] **Step 1: Alert rules** + `promtool check rules` → OK. Dựng `--profile monitoring --profile lake`, thấy target `connect` có metric của sink.
- [ ] **Step 2: README** mỗi module theo 007 §9 (mục đích, dependency, đầu vào/đầu ra, cách chạy, test, runbook replay và khi Lakekeeper/RustFS ngừng, điểm lỗi duy nhất: một Lakekeeper + một RustFS, mất `lakekeeper-db` là mất catalog → backup `pg_dump` như registry-db, lịch ngày).
- [ ] **Step 3: README gốc**: cập nhật sơ đồ mermaid và bảng thành phần; ghi "Nghiệm thu với nguồn thật vẫn BLOCKED cho CDC; lát lake đã test bằng fixture Avro".
- [ ] **Step 4: CI** thêm job unit + `dbt parse`; chạy local tương đương xanh.
- [ ] **Step 5: Commit** `docs+monitoring: lát bronze — alert sink, README module, cập nhật README gốc`.

---

## Self-review

- **Spec coverage:** §3 → T1, T3; §4.1 → T3; §4.2 → T4; §5 → T3, T5 (replay), T6 (monitoring); §6 → T5; §7 IC-01..15 → T3 (01,02,03,05,13,15), T4 (04,06,08,10), T5 (07,09,11,12,14); fixture export → T2; backup lakekeeper-db chỉ ghi README (T6), chưa có script: chấp nhận ở POC, ghi vào README như việc còn lại.
- **Type consistency:** `SinkFixture.wait_commit(table, min_rows, timeout_s)` dùng ở T3/T4/T5; `trino.query/execute` dùng xuyên suốt; `run_id` regex một chỗ (`runid.py`).
- **Review Focus:** 1 → T4 `test_delete_row_uses_before`; 2 → T4 `test_same_id_different_merchant_both_kept`; 3, 4 → T5; 5 → T2.
- **Proportion:** không có code block ngoài tên hàm/assert; plan ≈ 1/2 spec.
