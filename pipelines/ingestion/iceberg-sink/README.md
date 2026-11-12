# iceberg-sink: Kafka -> Iceberg `raw`

## Mục đích

Đưa envelope CDC của Debezium từ Kafka vào bảng Iceberg `raw.<bảng>` (append-only, nguyên văn, **giữ vĩnh viễn, không bao giờ `DELETE`**) bằng **Apache Iceberg Kafka Connect sink 1.9.2**, chạy chung cụm Connect với Debezium. `events.<bảng>` và `core.stg_<bảng>` do dbt dựng từ `raw` (spec `docs/superpowers/specs/2026-11-07-bronze-raw-redesign-design.md`, mục 4 và 5; spec `2026-11-06` cho phần sink không bị thay). Module này chỉ chứa cấu hình connector và script vòng đời; không có `pyproject.toml`, test nằm trong `pipelines/orchestration/dagster/tests/`.

## Phụ thuộc

- Kafka + Connect + Apicurio của stack lõi (`docker-compose.yml`), image Connect có plugin sink (`infra/services/kafka-connect/`), overlay `lake.compose.yml` để mount secret.
- Profile `lake`: RustFS (dữ liệu), Lakekeeper (catalog, warehouse `tohaku`, ba namespace `raw`, `events`, `core`). Sink **không** cần Trino.
- Script cần `bash`, `curl`, `python3`, `docker compose` trên host.

## Đầu vào và đầu ra

- Vào: hai topic bảng `tohaku.oltp.public.payment_intent`, `tohaku.oltp.public.payment_attempt` (Avro, Apicurio, `as-confluent`). Heartbeat, `transaction` và topic nội bộ **không** nằm trong `topics`.
- Ra: bảng `raw.payment_intent` và `raw.payment_attempt` trong Lakekeeper (warehouse `tohaku`, data trên RustFS). Sink tự tạo bảng; namespace `raw` (và `events`, `core`) do `infra/services/lakekeeper/bootstrap.sh` tạo.
- Cột: `before`, `after`, `source`, `transaction`, `op`, `ts_ms`, `ts_us`, `ts_ns` (sink suy từ Avro) cộng `_kafka {topic, partition, offset, timestamp}` (SMT `KafkaMetadataTransform`) và `kafka_ts` (SMT `InsertField$Value` với `timestamp.field`, `timestamp(6) with time zone`). **`kafka_ts` là timestamp của record Kafka** (với Debezium: lúc connector nguồn ghi vào Kafka), không phải lúc sink xử lý hay commit: IC-18 ghi record với timestamp 3 giờ trước và đọc lại đúng giá trị đó. Hệ quả: record nạp lại từ Kafka (runbook replay) giữ nguyên `kafka_ts` và ngày partition cũ. Mốc nạp của `events` vì thế là snapshot Iceberg của `raw`, không phải `kafka_ts`.
- Partition `days(kafka_ts)`; thuộc tính bảng (Parquet, zstd, file 128 MB, hạn snapshot trong thuộc tính bảng 30 ngày (`history.expire.max-snapshot-age-ms=2592000000`), bằng mức giữ tối đa của job `maintenance` (`RAW_RETENTION_CAP_HOURS`), để engine nào expire theo thuộc tính bảng cũng không xoá snapshot mốc của `events`; hạn thực tế do `maintenance` quyết (7 tới 30 ngày theo watermark), `delete-after-commit`, `previous-versions-max=2016`, tức khoảng 7 ngày commit 5 phút, để bản backup catalog khôi phục trong cửa sổ đó vẫn còn file metadata) đặt trong cấu hình connector (`iceberg.tables.auto-create-props.*`), không dựa mặc định của sink.
- Secret: `.secrets/iceberg-sink.properties` (hai dòng `access-key=`, `secret-key=`, cùng khóa với `rustfs-root`), mount vào `connect` bằng overlay `infra/services/kafka-connect/lake.compose.yml` và đọc qua `${file:/run/secrets/iceberg-sink.properties:...}`. Không có literal nào trong repo (test `test_no_secret_literal.py`).
- Cấu hình giữ: `consumer.override.isolation.level=read_committed` (topic nguồn do producer transactional ghi), `errors.tolerance=none`, không `upsert`/`cdc`, không `DebeziumTransform`.

## Chạy

Dựng stack với overlay (Connect cần mount secret của sink), rồi đăng ký:

```bash
docker compose -f docker-compose.yml -f infra/services/kafka-connect/lake.compose.yml --profile lake up -d --build
# warehouse tohaku và ba namespace raw, events, core do dịch vụ lakekeeper-init tạo khi stack lên
bash pipelines/ingestion/iceberg-sink/scripts/register.sh          # connector tohaku-iceberg-cdc
bash pipelines/ingestion/iceberg-sink/scripts/status.sh tohaku-iceberg-cdc
```

- `scripts/render.sh [topic-prefix] [namespace] [suffix] [control-topic]`: in JSON đã thay placeholder (mặc định `tohaku.oltp raw cdc tohaku-iceberg-control`; tham số thứ hai là namespace của `raw`). `COMMIT_MS` (env) đổi chu kỳ commit, mặc định 300000 (5 phút); test dùng 60000.
- Endpoint qua biến môi trường của `render.sh`/`register.sh` (mặc định là mạng compose local); lên môi trường thật chỉ đổi biến, không sửa template:

  | Biến | Mặc định | Ý nghĩa |
  |---|---|---|
  | `REGISTRY_URL` | `http://registry:8080` | Apicurio (cả key và value converter) |
  | `CATALOG_URI` | `http://lakekeeper:8181/catalog` | REST catalog |
  | `S3_ENDPOINT` | `http://rustfs:9000` | object storage |
  | `KAFKA_BOOTSTRAP` | `kafka:9092` | Kafka cho control topic của sink (`host:port[,host:port]`) |
  | `CATALOG_CREDENTIAL_KEY` | rỗng (không xác thực) | tên khoá trong `/run/secrets/iceberg-sink.properties` chứa OAuth2 client credential của catalog |

  Giá trị được kiểm (URL `http(s)://host[:port][/path]`, tên khoá chữ/số), sai thì thoát mã 2.
- Bảng tạo trước khi đổi `previous-versions-max` sang 2016 vẫn giữ 20 (thuộc tính chỉ áp khi sink tạo bảng). Trên stack local: dựng lại theo mục "Dựng lại từ đầu". Đã kiểm ở IC-01: bảng mới mang 2016.
- `scripts/register.sh [cùng tham số]`: `PUT /connectors/tohaku-iceberg-<suffix>/config`, idempotent. `CONNECT_URL` mặc định `http://127.0.0.1:18083`.
- `scripts/status.sh <tên>`: trạng thái connector/task và lag của group `connect-<tên>`.
- `scripts/replay.sh <connector> <topic> <partition> <offset> [--force]`: runbook nạp lại từ Kafka (dừng connector, `PATCH /connectors/<c>/offsets`, resume). Lùi offset (nạp lại) không cần gì thêm. Tiến offset là bỏ qua bản ghi: mọi offset bị bỏ được chép nguyên văn vào quarantine trước (`.data/lake/quarantine/<topic>/<partition>-<offset>.key.bin|.value.bin|.json`, đổi bằng `QUARANTINE_ROOT`); cả dải được chép trong một phiên consumer; offset không có bản ghi đã commit (transaction marker, bản ghi bị abort) được báo ra stderr, không cần chép. Chưa có offset đã commit thì dải bắt đầu từ bản ghi đầu tiên của partition. Chép không được bản ghi nào thì không bỏ gì. Bỏ quá 1 bản ghi cần `--force`. Lỗi sau khi đã stop thì script tự thử `PUT /resume`. Xem `pipelines/orchestration/dagster/README.md` mục Runbook; kiểm ở IC-14, IC-22.
- Control topic `tohaku-iceberg-control` do `infra/services/kafka/init-topics.sh` tạo (broker tắt auto-create), policy `delete`. Đổi script này phải build lại image Kafka (`docker compose build kafka`) rồi chạy lại `kafka-init`.

Test (chạy từ gốc repo):

```bash
uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit -q   # không cần stack; CI chạy (.github/workflows/lake.yml)
uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_sink.py -v   # cần stack, ~7 phút, commit 60 s mỗi test
```

> **Cảnh báo: test tích hợp chạy trên stack dùng chung.** Không có stack test riêng cho lake: test tạo connector, topic, namespace riêng theo `run_id`, nhưng dùng chung worker Connect, Lakekeeper, Trino với sink `tohaku-iceberg-cdc` và Debezium thật. Hai test gây gián đoạn: IC-07 (SIGKILL cả worker Connect, mọi connector dừng tới khi worker lên lại) và IC-12 (restart Lakekeeper, mọi commit Iceberg lỗi trong lúc đó). Chúng **bị skip** trừ khi đặt `TOHAKU_ALLOW_DISRUPTIVE_TESTS=1`, và helper `kill_connect_task`/`restart_connect` tự từ chối khi thiếu biến này. Chỉ đặt biến khi chấp nhận được việc ngắt Connect/Lakekeeper (không có nguồn thật đang chạy, không có demo). Sau SIGKILL, worker được bật lại bằng `docker compose ... start connect` (không `up`), nên container giữ nguyên cấu hình đang có (kể cả overlay nối network nguồn khi đã có nguồn thật).

## Monitoring

Bật cùng profile `monitoring` (`docker compose -f docker-compose.yml -f infra/services/kafka-connect/lake.compose.yml --profile monitoring --profile lake up -d`). Dashboard Grafana **Tohaku Lake** (`infra/monitoring/grafana/dashboards/lake.json`).

| Nguồn | Metric | Ghi chú |
|---|---|---|
| `connect-status-exporter-lake` (job `connect-status-lake`) | `tohaku_lake_sink_state{connector,task,state}`, `tohaku_lake_sink_status_scrape_success` | Cùng exporter REST với Debezium, chạy một instance riêng cho `tohaku-iceberg-cdc` (một exporter chỉ đọc một connector). Thuộc profile `lake` (không phải `monitoring`), để chỉ bật monitoring thì không có alert sink giả; các alert vẫn bắn khi lake tắt: `infra/README.md` mục "Chạy monitoring mà không bật lake". Prometheus đổi tên series để rule và dashboard CDC không lẫn connector sink. |
| JMX Connect (`:9404`, `infra/services/kafka-connect/jmx.yml`) | `tohaku_sink_records_lag{topic,partition}`, `tohaku_sink_records_read_total`, `tohaku_sink_records_sent_total`, `tohaku_sink_partitions`, `tohaku_connect_task_record_errors_total` | Metric framework Connect và consumer. Sink Iceberg 1.9.2 **không** đăng ký MBean riêng nào (đã liệt kê toàn bộ MBean của worker), nên không có metric "commit Iceberg". |

| Alert | Điều kiện |
|---|---|
| `LakeSinkTaskNotRunning` | connector hoặc task không `RUNNING` 5 phút (`reason=not_running`), hoặc không đọc được trạng thái qua REST 5 phút, ví dụ sink chưa đăng ký (`reason=status_unavailable`) |
| `LakeSinkNoCommit` | lag fetch của consumer sink > 0 và không đọc record nào trong 20 phút |
| `LakekeeperDown`, `TrinoDown` | target scrape `lakekeeper:9000/metrics`, `trino:8080/metrics` down 2 phút |

**Giới hạn của `LakeSinkNoCommit`:** `records-lag` là khoảng cách giữa end offset và vị trí fetch của consumer, không phải offset đã commit của group `connect-tohaku-iceberg-cdc`. Sink vẫn đọc nhưng không commit được (ví dụ Lakekeeper ngừng) thì lag fetch vẫn 0 và alert này im; trường hợp đó do `LakekeeperDown` và asset check Dagster `sink_lag` (đọc offset đã commit qua admin API) bắt. Chưa có exporter nào scrape lag theo offset đã commit của group.

## Vận hành

- **Xem trạng thái:** `scripts/status.sh tohaku-iceberg-cdc` (state, trace lỗi đầu tiên, lag của group theo offset đã commit).
- **Task `FAILED`:** sửa nguyên nhân (trace trong `status.sh`), rồi `curl -X POST "http://127.0.0.1:18083/connectors/tohaku-iceberg-cdc/restart?includeTasks=true&onlyFailed=true"`. Offset chỉ được commit cùng snapshot Iceberg, nên record chưa commit được đọc lại; trùng (nếu có) nằm lại ở `events` và `core.stg_<bảng>` gộp lại. Nếu task lại `FAILED` ngay (trace có `NumberFormatException` hay lỗi chuyển kiểu), xem mục "Sink FAILED do bản ghi hỏng".
- **Lakekeeper hoặc RustFS ngừng:** sink không commit được; Kafka giữ record (retention 7 ngày). Khi dịch vụ quay lại, kiểm `status.sh`; task `FAILED` thì restart như trên. Đã kiểm: restart Lakekeeper ngắn (IC-12), sink vẫn `RUNNING` và commit tiếp. **Chưa kiểm** ngừng dài hay RustFS ngừng; không suy diễn thời gian retry của sink.
- **Sink `FAILED` do bản ghi hỏng:** registry (`FULL_TRANSITIVE`) chặn đổi kiểu không tương thích, nhưng một giá trị không ép được kiểu cột (ví dụ cột `long` bị đổi thành `string` rồi nhận `"not-a-number"`, khi luật bị nới) làm task `FAILED` với `NumberFormatException`; restart không giúp vì bản ghi đó vẫn là bản ghi kế tiếp, và nó chưa vào `raw`. Gỡ: (1) tìm offset của bản ghi hỏng và offset đầu tiên sau chúng (`status.sh` cho trace, `kafka-console-consumer` hoặc `kafka-get-offsets.sh` cho offset); (2) `bash scripts/replay.sh tohaku-iceberg-cdc <topic> 0 <offset đầu tiên sau bản hỏng>`; (3) sink `RUNNING` lại. Bản ghi hỏng vẫn nằm trong Kafka (retention 7 ngày), `raw` thiếu đúng số bản ghi đó: ghi lại để xử lý sau (IC-22). Thêm cột nullable hoặc bỏ cột tuỳ chọn thì sink chạy tiếp, không mất event (spike S2, spec §8).
- **Xử lý lại bản ghi trong quarantine:** `.json` ghi topic, partition, offset, timestamp và header; `.key.bin`/`.value.bin` là bytes Avro nguyên văn (có schema id của registry). Sửa nguyên nhân (schema, type map), rồi đọc lại bằng consumer Avro với cùng registry và gửi lại qua nguồn (sửa ở OLTP để CDC phát lại) hoặc ghi tay vào `raw` sau khi kiểm. Thư mục quarantine local chỉ dùng trên một máy; môi trường thật dùng bucket riêng (`infra/README.md`, "Yêu cầu môi trường thật").
- **Dựng lại từ đầu** (dữ liệu giả hoặc sau khi đổi thiết kế; xoá hết `raw` nên **chỉ khi nguồn còn đủ trong Kafka hoặc dữ liệu bỏ được**): xem mục dưới.
- **Nạp lại từ Kafka:** `scripts/replay.sh`, runbook ở `pipelines/orchestration/dagster/README.md`.
- **Điểm lỗi duy nhất:** một Lakekeeper (+ một `lakekeeper-db`) và một RustFS, không HA. Mất volume `lakekeeper-db-data` là mất catalog (con trỏ metadata của mọi bảng) dù file còn trên RustFS; mất `rustfs-data` là mất dữ liệu, chỉ dựng lại được phần Kafka còn giữ (7 ngày). Backup `lakekeeper-db` theo `infra/services/lakekeeper/README.md` (chưa có script).

## Trạng thái và phát hiện

- Đã chạy xanh: IC-01 (kiểu và partition), IC-02 (Trino đọc file), IC-03 (chỉ topic bảng), IC-05 (tombstone bị bỏ, task vẫn `RUNNING`), IC-13 (không có secret literal), IC-15 (`read_committed` loại record của transaction bị abort). IC-07, IC-09, IC-12, IC-14, IC-22 chạy trong `test_dagster_lake.py`. Tất cả bằng fixture Avro; **chưa có nguồn Postgres thật** (nghiệm thu CDC với nguồn thật vẫn BLOCKED).
- **`iceberg.tables.default-partition-by=days(kafka_ts)` được sink nhận** khi auto-create: `$partitions` có `kafka_ts_day`. Không cần `ALTER TABLE` bù trong `register.sh`. `auto-create-props.*` cũng được áp dụng (kiểm qua REST catalog).
- Image Connect `tohaku-cdc-connect:4.1.1-3.3.2-iceberg1.9.2`; zip sink tải bằng `ADD --checksum` (sha256 trong `infra/services/versions.lock.json`). Debezium vẫn chạy chung worker; chưa có connector nguồn đăng ký trên stack lõi nên sink sản xuất `tohaku-iceberg-cdc` ở trạng thái `RUNNING` nhưng rỗng.
- `tests/support/sink.py`: `kill_connect_task` SIGKILL cả worker Connect rồi `start` (không tạo lại container) và chờ connector chạy lại (crash thật, dùng cho IC-07); `restart_connector` restart mềm qua REST; `restart_connect` restart mềm cả container. `kill_connect_task` và `restart_connect` cần `TOHAKU_ALLOW_DISRUPTIVE_TESTS=1` (xem cảnh báo ở mục Chạy).
- **Overlay bắt buộc**: mọi lệnh compose tạo lại `connect` phải có `infra/services/kafka-connect/lake.compose.yml` (khuyến nghị `COMPOSE_FILE=docker-compose.yml:infra/services/kafka-connect/lake.compose.yml` trong `.env`). `register.sh` dừng ngay nếu `connect` không có `/run/secrets/iceberg-sink.properties`. Chi tiết và cách tạo file secret hai dòng: `infra/services/kafka-connect/README.md`.
- **File lớn hơn 5 MB (multipart) đã kiểm (IC-09, `test_dagster_lake.py`)**: connector test đặt `iceberg.catalog.s3.multipart.part-size-bytes=5242880` và `iceberg.catalog.s3.multipart.threshold=1.0` (mặc định Iceberg là part 32 MB, ngưỡng 1,5 lần), 60.000 event -> một file Parquet 13 MB, ETag trên RustFS có hậu tố `-3` (upload 3 part), Trino đọc đủ 60.000 dòng.
- **Replay qua `PATCH /offsets` có tác dụng với sink Iceberg 1.9.2** (IC-14): Connect trả lời "framework-managed offsets ... altered successfully" kèm cảnh báo connector có thể tự quản offset; thực tế sink đọc lại từ offset 0 và `raw` nhận lại đủ số record.
- SIGKILL worker giữa batch (IC-07) và restart Lakekeeper (IC-12) không làm mất hay trùng offset trong `raw`.
- Chưa kiểm: nhiều task/partition, kill đúng lúc coordinator commit.

## Dựng lại từ đầu

Thiết kế `raw` → `events` → `core` thay bảng `bronze.cdc_<bảng>_raw` cũ; vì chưa chạy production và dữ liệu là giả, cách chuyển là dựng lại, không di chuyển dữ liệu (spec §14). **Xoá hết `raw`: chỉ làm khi dữ liệu bỏ được hoặc nguồn còn đủ trong Kafka.** Các lệnh dưới đã chạy thật trên stack local ngày 2026-11-08 (kết quả trong "Findings khi xây" của spec):

```bash
# 1. xoá connector cũ, consumer group và control topic của nó (KAFKA_OPTS rỗng: agent JMX của
#    broker giữ cổng 9404, CLI chạy trong cùng container sẽ báo "Address in use" nếu không bỏ nó)
curl -X DELETE http://127.0.0.1:18083/connectors/tohaku-iceberg-cdc            # 204
docker compose exec -T -e KAFKA_OPTS= kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --delete --group connect-tohaku-iceberg-cdc
docker compose exec -T -e KAFKA_OPTS= kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --delete --topic tohaku-iceberg-control

# 2. xoá namespace cũ qua Lakekeeper REST (đổi layout đường dẫn thì xoá cả raw/events/core và warehouse `tohaku`:
#    DELETE $LK/management/v1/warehouse/$P, sau đó dọn prefix warehouse/ trong bucket nếu còn file mồ côi): purge từng bảng, rồi namespace
LK=http://127.0.0.1:18181
P=$(curl -s "$LK/catalog/v1/config?warehouse=tohaku" | python3 -c 'import json,sys;print(json.load(sys.stdin)["defaults"]["prefix"])')
curl -s "$LK/catalog/v1/$P/namespaces/bronze/tables"                          # liệt kê bảng
curl -X DELETE "$LK/catalog/v1/$P/namespaces/bronze/tables/<bảng>?purgeRequested=true"   # mỗi bảng
curl -X DELETE "$LK/catalog/v1/$P/namespaces/bronze"                            # 204

# 3. tạo ba namespace (idempotent), tạo lại control topic, đăng ký lại connector
docker compose --profile lake run --rm lakekeeper-init                          # raw, events, core: 409 nếu đã có
docker compose run --rm kafka-init                                              # "Created topic tohaku-iceberg-control"
bash pipelines/ingestion/iceberg-sink/scripts/register.sh                       # register: tohaku-iceberg-cdc (201)
bash infra/services/lake/smoke.sh                                               # smoke: ok

# 4. sau commit đầu tiên của sink (COMMIT_MS, mặc định 5 phút) bảng raw.<bảng> mới xuất hiện:
uv run --project pipelines/orchestration/dagster dbt build --project-dir pipelines/transform/dbt --select "events core"
```

Sink tạo `raw.<bảng>` khi có record đầu tiên, nên khi topic còn rỗng (chưa có nguồn) `raw` chưa có bảng nào và `dbt build` lỗi vì thiếu source: bật lịch Dagster sau khi bảng đã có (`TOHAKU_DAGSTER_SCHEDULES`).
