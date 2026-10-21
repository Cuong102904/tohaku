# CDC dùng Avro và Schema Registry — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Đổi toàn bộ topic do Debezium ghi từ JSON-kèm-schema sang Avro với schema trong Apicurio Registry (lưu bền trên Postgres riêng), giữ nguyên kết quả đối soát và toàn bộ suite hiện có.

**Architecture:** Converter Apicurio nằm trong image Connect và được đặt trên connector (`payments.json`), không đặt ở worker. `registry` + `registry-db` là hai service mới trong Compose gốc. Module Python `tohaku_cdc` thêm `registry.py` (chế độ tương thích, backup, độ mới) và `avro.py` (`AvroDecoder`, tra schema qua endpoint tương thích Confluent); `decode_event` nhận decoder thay vì parse JSON.

**Tech Stack:** Python 3.12, uv, `confluent-kafka[avro,schemaregistry]`, pytest; Apicurio Registry 3.3.3; Postgres 17.11; Debezium 3.3.2; Kafka 4.1.1; Prometheus v3.5.0 + promtool; Docker Compose.

**Spec:** `docs/superpowers/specs/2026-10-21-cdc-avro-registry-design.md` (quyết định nền: `docs/decisions/008-avro-schema-registry-cdc.md`)

## Global Constraints

- Comment, docstring, identifier viết tiếng Anh; tài liệu viết tiếng Việt. Commit **không** có dòng `Co-Authored-By` hay attribution AI nào (CLAUDE.md của dự án thắng nhắc nhở của harness).
- Git: chỉ làm việc với remote `customer`; **không bao giờ** fetch/pull/push/ls-remote `origin`. Không push nếu chưa được yêu cầu. Nhánh làm việc: `feat/cdc-avro-registry` (worktree efd0).
- Không dữ liệu thẻ/cá nhân thật; mọi dữ liệu do simulator hoặc fixture giả sinh.
- Registry image: `apicurio/apicurio-registry:3.3.3@sha256:c9cae4c90ce46538abf673c68eb591345f23bcc6c2aa6bfd47189adcf609d8f1`.
- Converter: `io.apicurio.registry.utils.converter.AvroConverter`; gói `https://repo.maven.apache.org/maven2/io/apicurio/apicurio-registry-distro-connect-converter/3.3.3/apicurio-registry-distro-connect-converter-3.3.3.tar.gz`, sha256 `1c28bb0fc4e737f56bba389a936535565607d89502458d5f28bbe4c02ac4bb3a`. **Phải dùng `.tar.gz`** (file `.jar` cùng thư mục là bản rỗng 2,3KB).
- Thuộc tính converter (cả `key.converter.*` và `value.converter.*`): `apicurio.registry.url=http://registry:8080/apis/registry/v3`, `apicurio.registry.auto-register=true`, `apicurio.registry.find-latest=true`, `apicurio.registry.as-confluent=true`, `apicurio.registry.headers.enabled=false`, `apicurio.registry.use-id=contentId`. Connector: `schema.name.adjustment.mode=avro`; bỏ `*.schemas.enable`.
- Client Python dùng `<registry>/apis/ccompat/v7`. Chế độ tương thích `FULL_TRANSITIVE`, đặt toàn cục (`PUT /apis/ccompat/v7/config`). Gỡ ngoại lệ theo subject **chỉ** bằng API gốc `DELETE /apis/registry/v3/groups/default/artifacts/<subject>/rules/COMPATIBILITY` (ccompat `DELETE /config/<subject>` trả 200 nhưng không gỡ gì).
- Subject không chỉ `<topic>-key/-value`: còn `<topic>.Value`, `io.debezium.connector.postgresql.Source`, `event.block`. Tooling không được giả định.
- Secret trong `.secrets/` (gitignored, mode 600), không literal trong Compose. Cổng publish chỉ `127.0.0.1`: registry 18081 (bản chính), 28081 (stack test, `TOHAKU_REGISTRY_PORT`).
- Stack test: project `tohaku-cdc-test-*`, cổng `TOHAKU_KAFKA_PORT=29092 TOHAKU_CONNECT_PORT=28083 TOHAKU_PROMETHEUS_PORT=29090 TOHAKU_GRAFANA_PORT=23000`; DB nguồn tên `_test`; chỉ xóa tài nguyên do mình tạo; không đụng volume/build cache của dự án khác. Không TRUNCATE `oltp_test` ngoài lệnh `reset`.
- Không đổi `connectors/column-policy.yaml` và ngưỡng cảnh báo hiện có. JSON và Avro không được lẫn trong một topic: stack Avro dựng từ volume Kafka mới.
- Mọi lỗi công khai của tooling không lộ payload, schema hay secret.

## Review Focus

1. **Registry khởi động lại giữa lúc đọc** (id lạ trong cache, registry chưa sẵn sàng): decoder phải trả `CdcError("DEPENDENCY", …)` công khai, không treo vô hạn. Test: `test_registry_unreachable_is_dependency_error` (Task 1).
2. **Key Avro và tombstone** (value `None`, key vẫn giải mã được): reconcile không coi tombstone là xóa hay thiếu. Test: `test_tombstone_keeps_avro_key` (Task 1).
3. **Kiểu số thập phân/JSON/timestamp sau Avro** (`Decimal`, `datetime`, micro-giây): digest reconcile của Kafka và Postgres vẫn bằng nhau. Test: `test_decimal_and_timestamp_digest_match` (Task 2).
4. **Schema đăng ký chứa cột bị loại** (privacy): schema trong registry, không chỉ payload, sạch cột PII. Test: `test_privacy_registered_schema` (Task 7).
5. **Backup cũ hơn schema hiện hành** bị bắt trước khi tưởng là khôi phục được. Test: `test_stale_backup_detected` (Task 5).

---

### Task 1: Dependencies, Settings và AvroDecoder

**Files:**
- Modify: `pipelines/ingestion/debezium/pyproject.toml`, `pipelines/ingestion/debezium/uv.lock`
- Modify: `pipelines/ingestion/debezium/src/tohaku_cdc/settings.py` (thêm `registry_url`)
- Create: `pipelines/ingestion/debezium/src/tohaku_cdc/avro.py`
- Modify: `pipelines/ingestion/debezium/src/tohaku_cdc/events.py`
- Test: `pipelines/ingestion/debezium/tests/unit/test_settings.py`, `tests/unit/test_avro.py` (mới), `tests/unit/test_events.py`

**Interfaces:**
- Produces: `Settings.registry_url: str = "http://registry:8080"` (env `TOHAKU_REGISTRY_URL`, nhận qua danh sách optional của `load_settings`); `Settings.ccompat_url` property = `registry_url.rstrip("/") + "/apis/ccompat/v7"`.
- Produces: `class AvroDecoder` trong `avro.py`: `__init__(self, registry_url: str, client=None)`; `decode(self, topic: str, data: bytes | None, *, is_key: bool) -> dict | None` (`None` khi `data is None`). Lỗi định dạng → `CdcError("EVENT", "Invalid Kafka event envelope")`; registry không với tới → `CdcError("DEPENDENCY", "Schema registry unavailable")`. `client` tiêm được để unit test dùng registry giả.
- Produces: `decode_event(topic, partition, offset, key_bytes, value_bytes, observed_ns, decoder) -> Event`; `collect_events(consumer, predicate, timeout_s, decoder) -> list[Event]`. `Event.raw_key`/`raw_value` là dict đã giải mã (envelope Debezium, không còn bọc `{schema, payload}`).

- [ ] **Step 1: Viết test đỏ** trong `tests/unit/test_avro.py` với registry giả (client giả trả schema theo id, bytes dựng bằng `fastavro.schemaless_writer` kèm header `b"\0" + id.to_bytes(4,"big")`): `test_decodes_wire_format`, `test_missing_magic_byte_is_event_error`, `test_unknown_schema_id_is_event_error`, `test_corrupt_avro_is_event_error`, `test_registry_unreachable_is_dependency_error`, `test_none_returns_none`. Mọi test lỗi assert thông điệp công khai và **không** chứa nội dung bytes đầu vào.
- [ ] **Step 2: Sửa `tests/unit/test_events.py`** theo giao diện mới: `test_envelope_precision_and_metadata` (op `r/c/u/d`, `amount == 9007199254740993` kiểu `int`, `created_at == 1792454400123456`, `transaction.id` dạng `"<txid>:<lsn>"`), `test_tombstone_keeps_avro_key`, `test_invalid_envelope_has_safe_error` (op ngoài `{"r","c","u","d"}`, value không phải dict). Dùng decoder giả `lambda`/lớp nhỏ, không cần Avro thật.
- [ ] **Step 3: Chạy test, thấy đỏ**
  Run: `uv run --project pipelines/ingestion/debezium pytest pipelines/ingestion/debezium/tests/unit/test_avro.py pipelines/ingestion/debezium/tests/unit/test_events.py -q`
  Expected: FAIL (ImportError `tohaku_cdc.avro`, `decode_event` thiếu tham số `decoder`).
- [ ] **Step 4: Thêm phụ thuộc** `confluent-kafka[avro,schemaregistry]==2.11.1` (thay mục `confluent-kafka==2.11.1`) và `fastavro` vào nhóm test nếu cần cho fixture; `uv lock`. Nếu phiên bản ghim không phân giải được với extras, chọn bản gần nhất và ghi một dòng vào mục Findings của decision 008.
- [ ] **Step 5: Cài `Settings.registry_url`/`ccompat_url`**, thêm `registry_url` vào tuple optional của `load_settings`; thêm test vào `test_settings.py` (mặc định, ghi đè bằng `TOHAKU_REGISTRY_URL`, `ccompat_url` đúng).
- [ ] **Step 6: Cài `AvroDecoder` trong `avro.py`** bọc `SchemaRegistryClient({"url": ccompat_url})` và `AvroDeserializer` (cache schema theo id của client). Dịch mọi lỗi serialization/registry sang `CdcError` như Interfaces; không `raise … from` thông điệp gốc.
- [ ] **Step 7: Cài `decode_event`/`collect_events`** mới trong `events.py`: giải mã key/value qua decoder, giữ kiểm tra `op`/`before`/`after`/`source`/`transaction` như cũ, `tombstone = value_bytes is None`.
- [ ] **Step 8: Chạy lại test, thấy xanh**
  Run: lệnh ở Step 3 cộng `tests/unit/test_settings.py`
  Expected: PASS.
- [ ] **Step 9: Commit**
  `git add pipelines/ingestion/debezium && git commit -m "feat(cdc): giải mã Avro qua registry, thay JSON envelope"`

(Các lời gọi `decode_event` trong `reconcile.py`/`benchmark.py` còn gãy sau task này; Task 2 sửa. Chạy `pytest` toàn bộ chỉ từ Task 2.)

### Task 2: Reconcile, benchmark và các test unit dùng envelope cũ

**Files:**
- Modify: `src/tohaku_cdc/reconcile.py` (`_read_topic`, `run_reconcile`), `src/tohaku_cdc/benchmark.py` (chỗ gọi `decode_event`, khoảng dòng 137)
- Test: `tests/unit/test_reconcile.py`, `tests/unit/test_benchmark.py`, `tests/unit/test_test_safety.py`

**Interfaces:**
- Consumes: `AvroDecoder(settings.registry_url)`, `decode_event(..., decoder)` từ Task 1.
- Produces: `run_reconcile(settings, policy, expect, output, timeout_s=1800)` giữ chữ ký; tạo **một** `AvroDecoder` dùng chung cho mọi topic. Con số kết quả giữ nguyên ngữ nghĩa (rows, ops, duplicate (key, LSN), order violations).

- [ ] **Step 1: Test đỏ** — `test_reconcile.py::test_decimal_and_timestamp_digest_match`: dựng `after` có `Decimal("12.50")`, `datetime` micro-giây, và chuỗi JSON; `row_digest` bên Kafka (giá trị kiểu Avro đã giải mã) bằng digest bên Postgres sau `normalize_pg_value`. Nếu kiểu thập phân/JSON làm lệch, thêm nhánh chuẩn hóa cần thiết và ghi finding trong decision 008 mục Findings.
- [ ] **Step 2: Sửa test benchmark và test_safety**: `test_benchmark.py` quanh dòng 257 (không còn `{"schema":…,"payload":…}`; `_slim` vẫn đặt `raw_key=raw_value=None`), `test_test_safety.py` dòng 79 (`raw_value` là dict phẳng; test "failure không in payload" vẫn đủ ý nghĩa).
- [ ] **Step 3: Chạy suite unit, thấy đỏ ở reconcile/benchmark**
  Run: `bash pipelines/ingestion/debezium/scripts/test-stack.sh unit`
  Expected: FAIL tại các chỗ gọi `decode_event` thiếu `decoder`.
- [ ] **Step 4: Sửa `reconcile.py` và `benchmark.py`** truyền decoder vào mọi `decode_event`; `BenchmarkConfig`/runner nhận decoder qua `settings`, không đọc env trực tiếp.
- [ ] **Step 5: Chạy suite unit, thấy xanh**
  Run: lệnh ở Step 3
  Expected: PASS (toàn bộ unit; ghi số test vào commit message không cần).
- [ ] **Step 6: Commit** `git commit -m "feat(cdc): reconcile và benchmark đọc Avro"`

### Task 3: Registry, converter trong image Connect và cấu hình connector

**Files:**
- Modify: `infra/services/kafka-connect/Dockerfile`, `docker-compose.yml`, `pipelines/ingestion/debezium/connectors/payments.json`, `simulator/scripts/prepare_cdc_source.sh`, `.env.example`, `pipelines/ingestion/debezium/scripts/test-stack.sh`
- Modify: `infra/services/kafka-connect/worker.properties` (giữ JSON cho topic nội bộ; chỉ bỏ converter mặc định nếu Connect vẫn chạy được, nếu không giữ và ghi ruling)
- Test: `tests/unit/test_connector.py`, `tests/unit/test_worker_config.py`, `tests/integration/test_registry_stack.py` (mới, marker `runtime`)

**Interfaces:**
- Produces: service `registry` (cổng `127.0.0.1:${TOHAKU_REGISTRY_PORT:-18081}:8080`, `mem_limit: 1g`) và `registry-db` (`postgres:17.11`, volume `registry-db-data`, `mem_limit: 256m`), `connect` phụ thuộc `registry` khỏe. Secret `.secrets/registry-db-password` do `prepare_cdc_source.sh` tạo một lần (hàm `secret` sẵn có). Biến `TOHAKU_REGISTRY_URL` cho `cdc-tools`/`test-stack.sh` (`http://<project>-registry:8080` hoặc tên service).

- [ ] **Step 1: Test đỏ (unit)** `test_connector.py`: `key.converter`/`value.converter` == `io.apicurio.registry.utils.converter.AvroConverter`, sáu thuộc tính converter của Global Constraints có mặt cho cả key và value, `schema.name.adjustment.mode == "avro"`, không còn khóa `*.schemas.enable`; `test_worker_config.py` giữ test cũ (`scheduled.rebalance.max.delay.ms`) xanh.
- [ ] **Step 2: Sửa `payments.json`** theo Global Constraints. Chạy unit: PASS.
- [ ] **Step 3: Dockerfile Connect**: thêm `ADD --checksum=sha256:1c28bb0f…ac4bb3a <url .tar.gz>` và giải nén vào `/opt/kafka/plugins/apicurio-converter` theo mẫu bước Debezium hiện có.
- [ ] **Step 4: Compose**: thêm `registry`, `registry-db`, volume; Apicurio dùng kiểu lưu SQL/PostgreSQL. **Builder xác minh** tên biến cấu hình datasource và cách đưa mật khẩu từ file secret mà không literal (spec §3, §8); ghi kết quả vào README hạ tầng. Thêm biến vào `.env.example` và secret vào `prepare_cdc_source.sh`.
- [ ] **Step 5: `test-stack.sh`**: `up -d --build kafka connect` thành gồm `registry registry-db`; chờ registry sẵn sàng như `wait_connect`; xuất `TOHAKU_REGISTRY_URL` và truyền `-e` vào `tools_run`.
- [ ] **Step 6: Test tích hợp AV-01 (đỏ rồi xanh)** `test_registry_stack.py::test_connect_lists_avro_converter`: `GET {connect}/connector-plugins?connectorsOnly=false` chứa `io.apicurio.registry.utils.converter.AvroConverter`. Dựng stack test (`TOHAKU_*` cổng test), chạy:
  Run: `bash pipelines/ingestion/debezium/scripts/test-stack.sh source` (cần `COMPOSE_PROJECT_NAME=tohaku-cdc-test-avro` và biến handoff như các lần trước)
  Expected: test mới PASS; image build kéo được tarball đúng checksum.
- [ ] **Step 7: Commit** `git commit -m "feat(cdc): dựng registry và converter Avro cho connector"`

### Task 4: Preflight/bootstrap chế độ tương thích (`registry.py`)

**Files:**
- Create: `src/tohaku_cdc/registry.py`
- Modify: `src/tohaku_cdc/bootstrap.py`, `src/tohaku_cdc/source.py` hoặc nơi `inspect_source` tập hợp check, `src/tohaku_cdc/cli.py`
- Test: `tests/unit/test_registry.py` (mới, dùng `httpx.MockTransport`), `tests/integration/test_registry_stack.py`

**Interfaces:**
- Produces trong `registry.py` (client `httpx.Client`, base = `Settings.registry_url`):
  - `global_mode(client) -> str`; `ensure_global_mode(client, mode="FULL_TRANSITIVE") -> None` (idempotent, `PUT /apis/ccompat/v7/config`);
  - `effective_mode(client, subject) -> str` (`GET /apis/ccompat/v7/config/<subject>?defaultToGlobal=true`);
  - `set_subject_mode(client, subject, mode) -> None` (`PUT …/config/<subject>`);
  - `clear_subject_override(client, subject) -> None` (API gốc `DELETE …/rules/COMPATIBILITY`, mong đợi 204);
  - `check_registry(client) -> CheckResult` dùng trong preflight: đỏ khi registry không trả lời (code `REGISTRY`) hoặc `global_mode != "FULL_TRANSITIVE"`.
- Consumes: `CheckResult`, `CdcError` từ `settings.py`.

- [ ] **Step 1: Test đỏ (unit)** `test_registry.py`: `test_ensure_global_mode_is_idempotent` (PUT đúng body, không PUT khi đã đúng), `test_check_registry_fails_when_mode_not_full_transitive`, `test_check_registry_fails_when_unreachable` (AV-08), `test_clear_override_uses_native_api` (assert URL gốc, không phải ccompat), `test_effective_mode_defaults_to_global`.
- [ ] **Step 2: Chạy, thấy đỏ** — `pytest tests/unit/test_registry.py -q` → FAIL (ImportError).
- [ ] **Step 3: Cài `registry.py`** theo Interfaces; lỗi mạng → `CdcError("DEPENDENCY", "Schema registry unavailable")`, không lộ URL kèm secret.
- [ ] **Step 4: Nối vào `bootstrap_source`/`inspect_source`**: `bootstrap` gọi `ensure_global_mode` (idempotent); `preflight --phase ready` thêm `check_registry`; `register` dừng khi check đỏ (đi qua `inspect_source` sẵn có). Test unit cho `register` không đăng ký khi registry đỏ.
- [ ] **Step 5: Test tích hợp AV-08** trên stack test: đặt mode `NONE` → `preflight` thoát mã 2 và in `REGISTRY: FAIL`; `bootstrap` đặt lại → `preflight` OK.
- [ ] **Step 6: Chạy unit + test tích hợp mới, thấy xanh; commit** `git commit -m "feat(cdc): preflight và bootstrap chế độ FULL_TRANSITIVE"`

### Task 5: Backup, restore và kiểm tra độ mới

**Files:**
- Create: `pipelines/ingestion/debezium/scripts/registry-backup.sh`, `pipelines/ingestion/debezium/scripts/registry-restore.sh`
- Modify: `src/tohaku_cdc/registry.py` (thêm `max_global_id`, `read_backup_meta`, `backup_is_stale`), `src/tohaku_cdc/cli.py` (lệnh `registry-freshness`), `.gitignore` (`.data/cdc/registry-backup/` nếu chưa phủ)
- Test: `tests/unit/test_registry.py`, `tests/integration/test_registry_backup.py` (mới, marker `runtime`)

**Interfaces:**
- Produces: `max_global_id(client) -> int` (id lớn nhất qua `GET /apis/ccompat/v7/schemas` hoặc API gốc; builder chọn nguồn đáng tin); `backup_is_stale(client, meta_path: Path) -> bool` (True khi `max_global_id > meta["max_id"]`); file meta `<backup>.meta.json` = `{"max_id": int, "versions": int, "taken_at": iso8601}`.
- Produces: `registry-backup.sh` (`pg_dump` của `registry-db` + ghi meta, mode 600, vào `.data/cdc/registry-backup/`); `registry-restore.sh <file> <compose project>` khôi phục vào registry **mới** giữ nguyên id.

- [ ] **Step 1: Test đỏ (unit)** `test_stale_backup_detected` (meta `max_id=10`, registry giả trả 12 → True; 10 → False), `test_backup_meta_roundtrip`.
- [ ] **Step 2: Chạy, thấy đỏ; cài hàm; chạy, thấy xanh.**
  Run: `pytest tests/unit/test_registry.py -q`
- [ ] **Step 3: Viết hai script** (`set -euo pipefail`, kiểm tham số trước khi gọi Docker, không in mật khẩu). Cron/lịch: README ghi lịch hằng ngày, trước migration nguồn, sau mỗi version mới; không dựng cron trong lát này.
- [ ] **Step 4: Test tích hợp AV-04 và AV-05** (đỏ rồi xanh): (a) ghi vài message, `docker compose restart registry` → message cũ vẫn đọc được qua `AvroDecoder`; (b) backup → dựng registry mới từ backup (project test riêng, volume mới) → **mọi id schema xuất hiện trong mọi topic CDC** (quét toàn bộ topic bằng consumer riêng, thu id từ 5 byte đầu của key và value) có trong registry khôi phục, id giữ nguyên, `run_reconcile` vẫn PASS; (c) đăng ký thêm một schema rồi `registry-freshness` báo backup cũ (mã thoát ≠ 0).
- [ ] **Step 5: Chạy** `bash …/test-stack.sh source` (thêm marker/chế độ nếu cần): PASS. **Commit** `git commit -m "feat(cdc): backup, restore và kiểm tra độ mới của registry"`

### Task 6: Giám sát registry

**Files:**
- Modify: `infra/monitoring/prometheus/prometheus.yml`, `infra/monitoring/prometheus/alerts.yml`, `infra/monitoring/prometheus/alerts.test.yml`, `docker-compose.yml` (nếu cần exporter), `src/tohaku_cdc/metrics.py` (nếu chọn đo qua exporter Python sẵn có)
- Test: `infra/monitoring/prometheus/alerts.test.yml` (promtool), `tests/integration/test_monitoring.py`

**Interfaces:**
- Produces: metric `tohaku_registry_up` (0/1; probe `GET /apis/registry/v3/system/info` hoặc tương đương, thực hiện trong `connect-status-exporter` để khỏi thêm exporter) và cảnh báo `CdcRegistryUnavailable` (`tohaku_registry_up == 0` trong 60s, severity critical) + `CdcConnectorStalledWhileRunning` (trạng thái task `RUNNING` nhưng độ trễ nguồn tăng > ngưỡng trong cửa sổ, bắt kiểu treo của spike). Ngưỡng độ trễ chọn bằng đo, **không** đổi ngưỡng cảnh báo hiện có; ghi lựa chọn như một finding.

- [ ] **Step 1: Viết case promtool đỏ** trong `alerts.test.yml`: chuỗi `tohaku_registry_up` về 0 → `CdcRegistryUnavailable` bắn sau 60s; chuỗi `RUNNING` + lag tăng → `CdcConnectorStalledWhileRunning` bắn; chuỗi bình thường → không bắn.
  Run: `promtool test rules infra/monitoring/prometheus/alerts.test.yml` (qua image `prom/prometheus:v3.5.0`, như các lần trước)
  Expected: FAIL (alert chưa tồn tại).
- [ ] **Step 2: Cài metric và hai luật**; chạy lại promtool: PASS.
- [ ] **Step 3: Test tích hợp** `test_monitoring.py`: `docker pause` registry trên stack test → `tohaku_registry_up == 0` trong một chu kỳ scrape; unpause → về 1 (xóa mọi thứ do test dựng).
- [ ] **Step 4: Commit** `git commit -m "feat(cdc): giám sát registry và connector đứng khi vẫn RUNNING"`

### Task 7: Test tích hợp trên Avro (AV-02, AV-03, AV-10, AV-11)

**Files:**
- Modify: `tests/integration/conftest.py` (consumer tạo `AvroDecoder` và truyền cho `collect_events`/`TestContext.events_until`), `tests/support.py`, `tests/integration/test_privacy.py`, `tests/integration/test_streaming.py`, `tests/integration/test_snapshot.py` và các test integration gọi `decode_event`/`collect_events`
- Test: `tests/integration/test_privacy.py`, `tests/integration/test_avro_contract.py` (mới)

**Interfaces:**
- Consumes: `AvroDecoder`, `registry.effective_mode`. `TestContext.decoder: AvroDecoder` (tạo từ `settings.registry_url`).

- [ ] **Step 1: Sửa `test_privacy.py` (đỏ trước)**: bỏ `raw_value["schema"]["fields"]`; thêm `test_privacy_registered_schema`: lấy schema `<topic>.Value` mới nhất từ registry (ccompat `GET /subjects/<subject>/versions/latest`), tập tên field của `before`/`after` không giao với cột `include=False`; giữ kiểm canary trong message đã giải mã **và** trong bytes thô (base64 của canary không xuất hiện).
- [ ] **Step 2: `test_avro_contract.py`**: `test_snapshot_and_stream_are_avro` (AV-02: 5 byte đầu `b"\0"+id`, mọi topic bảng và `transaction` giải mã được, số dòng/op khớp nguồn), `test_malformed_messages_have_public_errors` (AV-11: không byte 0, id lạ, Avro hỏng → `CdcError("EVENT"…)`, thông điệp không chứa bytes), `test_tombstone_still_emitted` (xóa dòng → value `None`, key giải mã được).
- [ ] **Step 3: Chạy source suite, thấy đỏ ở các chỗ còn dùng envelope cũ; sửa tới xanh.**
  Run: `bash pipelines/ingestion/debezium/scripts/test-stack.sh source`
  Expected: PASS toàn bộ (AV-12 phần source).
- [ ] **Step 4: AV-03** trên dữ liệu simulator của `oltp_test`: chạy `campaign.sh reconcile` hoặc `tohaku-cdc reconcile` với expectation sẵn có → `PASS` (0 missing/extra/mismatched, cùng ops như trước JSON). Lưu kết quả vào `.data/cdc/campaign/avro-av03/`.
- [ ] **Step 5: Commit** `git commit -m "test(cdc): test tích hợp chạy trên Avro"`

### Task 8: Ma trận DDL và runbook (AV-06, AV-07)

**Files:**
- Create: `tests/integration/test_registry_ddl.py` (marker `source`), `pipelines/ingestion/debezium/README.md` mục runbook
- Modify: `tests/support.py` (helper chạy DDL trên bảng riêng của test và dọn)

**Interfaces:**
- Consumes: `registry.set_subject_mode`, `clear_subject_override`, `effective_mode`; connector Avro đăng ký bằng fixture `streaming`.

- [ ] **Step 1: Viết test tham số hóa theo bảng spec §5** (đỏ trước vì chưa có fixture bảng): mỗi ca một bảng `<run>_ddl_<n>` thuộc namespace test (`id text PK`, `keep text NOT NULL` không default, `opt text`, `nn text NOT NULL DEFAULT 'd'`), connector riêng. Ca **Qua** (ADD nullable; ADD NOT NULL DEFAULT literal; ADD NOT NULL DEFAULT now(); DROP nullable; DROP NOT NULL có default; RENAME nullable): sau UPDATE đổi dữ liệu đầu tiên, task `RUNNING`, version mới trong registry. Ca **Chặn** (DROP NOT NULL không default; RENAME NOT NULL không default; đổi kiểu; SET NOT NULL): task `FAILED`, lỗi chứa `RuleViolation`, không message sai trong topic, cảnh báo `CdcTaskFailed` bắn (đọc qua Prometheus của stack test hoặc `tohaku_connect_state`).
- [ ] **Step 2: Test runbook** `test_runbook_restores_pipeline`: với một ca chặn, đặt `NONE` cho `<topic>.Value` và `<topic>-value` → restart connector → `RUNNING` → `clear_subject_override` cho cả hai → `effective_mode` của **cả hai** == `FULL_TRANSITIVE` (đọc bằng API gốc, không chỉ ccompat); thêm `test_ccompat_delete_does_not_clear_override` ghi lại cái bẫy (ccompat DELETE trả 200, mode vẫn `NONE`).
- [ ] **Step 3: Chạy trên stack test; sửa tới xanh.** Ca `DEFAULT now()` assert default schema = `0` để ghi nhận hành vi, không để xanh giả.
- [ ] **Step 4: README** thêm mục runbook (đồng hồ WAL và `max_slot_wal_keep_size`, ba lựa chọn, cái bẫy ccompat, lệnh kiểm), nhắc DDL phát hiện muộn ở DML đầu tiên. Cột enum/`jsonb`/`numeric` chưa thử: thêm ít nhất ca ADD COLUMN cho ba kiểu này (ghi finding nếu kết quả khác dự đoán).
- [ ] **Step 5: Commit** `git commit -m "test(cdc): ma trận DDL và runbook khi registry chặn"`

### Task 9: Registry ngừng và nâng cấp (AV-09, AV-13)

**Files:**
- Modify: `pipelines/ingestion/debezium/scripts/test-stack.sh` (chế độ `registry`), `tests/recovery.py`
- Create: `tests/integration/test_registry_outage.py` (marker `fault`)
- Modify: `pipelines/ingestion/debezium/README.md` (thủ tục nâng cấp)

**Interfaces:**
- Consumes: `outage()` của `test-stack.sh` với `fault_service` mở rộng cho `registry` (cho phép `stop|start`, và `pause|unpause` qua `docker compose pause`), phase `prepare|write|assert-recovered` như các ca recovery.

- [ ] **Step 1: Test đỏ** `test_registry_hang_stalls_then_recovers` và `test_registry_stop_then_recovers`: prepare (đăng ký connector, ghi marker), fault, write (đổi dữ liệu nguồn trong lúc registry hỏng, cả khi restart task), assert-recovered (marker và thay đổi đều đến Kafka đúng một lần theo (key, LSN), `run_reconcile` PASS). Ghi nhận bằng assert mềm hành vi quan sát được (task vẫn `RUNNING` khi treo; kiểu tắt hẳn chưa biết, test ghi lại kết quả vào evidence thay vì đoán) và cảnh báo của Task 6 bắn.
- [ ] **Step 2: Mở rộng `fault_service` và thêm nhánh `registry` trong `test-stack.sh`**; trap `EXIT` luôn `start`/`unpause` registry.
- [ ] **Step 3: Chạy** `bash …/test-stack.sh registry` (đặt tên chế độ đúng như đã thêm) → PASS; kết quả ghi vào `.data/cdc/tests/`.
- [ ] **Step 4: AV-13** là thủ tục, không phải test tự động: README mô tả (khôi phục registry từ môi trường nguồn vào stack test → chạy phiên bản Debezium mới → kiểm schema envelope mới tương thích mọi version → AV-01..03). Thực hiện một lần bằng cách nâng thử patch version Debezium trên stack test nếu có bản kế tiếp; nếu không thì ghi "chưa thực hiện: chưa có phiên bản mới" trong báo cáo.
- [ ] **Step 5: Commit** `git commit -m "test(cdc): registry treo/tắt trong lúc streaming, thủ tục nâng cấp"`

### Task 10: Toàn suite trên Avro (AV-12), tài liệu và đóng lát

**Files:**
- Modify: `pipelines/ingestion/debezium/README.md`, README hạ tầng, `docs/decisions/008-avro-schema-registry-cdc.md` (Trạng thái → Đã chấp nhận, thêm Findings), `docs/superpowers/specs/2026-10-21-cdc-avro-registry-design.md` (sửa thứ tự AV-12/AV-13), `docs/superpowers/plans/2026-10-20-cdc-real-source.md` (ghi chú Task 7–8 chạy sau lát này trên Avro)
- Create: `.data/cdc/avro-slice/size-report.md` (không commit; số đo)

- [ ] **Step 1: Chạy toàn bộ suite**
  Run: `bash …/test-stack.sh unit`, `source`, `recovery`, `benchmark` (benchmark và recovery theo hướng dẫn hiện có; `wal-loss` cần instance riêng, ghi rõ nếu không chạy)
  Expected: tất cả PASS; ghi số test và những gì không chạy.
- [ ] **Step 2: Đo kích thước message trung bình theo bảng** (`payment_intent`, `payment_attempt`, `transaction`, heartbeat) và tính ước lượng một tuần/một tháng; ghi vào `size-report.md` và một dòng vào README. Đây là số liệu để quyết định chiến dịch 1 tuần hay 1 tháng.
- [ ] **Step 3: Cập nhật tài liệu** như danh sách Files (tiếng Việt cho `docs/`, tiếng Anh cho comment): README mô tả registry, backup lịch, runbook, ports 18081/28081.
- [ ] **Step 4: Dọn tài nguyên do mình dựng** (project test `tohaku-cdc-test-*`, volume và image test của lát này); không đụng thứ khác.
- [ ] **Step 5: Commit** `git commit -m "docs: hoàn tất lát CDC Avro, ghi nhận số đo và findings"`. Không push nếu chưa được yêu cầu; nếu push thì chỉ `git push -u customer feat/cdc-avro-registry`.
