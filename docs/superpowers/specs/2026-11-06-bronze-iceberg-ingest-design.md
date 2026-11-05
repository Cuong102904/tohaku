# Thiết kế: lớp bronze — nạp CDC từ Kafka vào Iceberg

- **Ngày:** 2026-11-06
- **Trạng thái:** đã duyệt 2026-11-06 (người yêu cầu chốt hai điểm mở: stack test dùng chung, không chờ bằng chứng PK/LSN). Các giá trị kỹ thuật đã được kiểm bằng spike ngày 2026-11-05/06 (stack bỏ đi `tohaku-spike-sink`, không có trong repo); mục nào ghi **[spike: …]** là kết quả đo, builder dùng làm điểm xuất phát và kiểm lại, không chép mù quáng.
- **Quyết định nền:** `docs/decisions/006-tech-stack-lakehouse.md` (lát 3, 4, 5), `007` (bố cục repo), `008` (Avro + Apicurio).
- **Phụ thuộc:** lát CDC Avro (`2026-10-21-cdc-avro-registry-design.md`) đã chạy xanh trên stack test.
- **Nguồn thử nghiệm:** không cần Postgres nguồn. Test tự sinh event Avro đúng hình dạng Debezium lên topic test (xem §7).

## 1. Mục đích

Dữ liệu CDC hiện dừng ở Kafka (topic `tohaku.oltp.*`, Avro, retention hữu hạn). Lát này kéo nó vào **lakehouse**: bảng Iceberg trên RustFS, catalog Lakekeeper, đọc bằng Trino, để từ đây mọi tầng sau (silver, gold, DS) có một bản dữ liệu lịch sử đầy đủ, truy vấn bằng SQL, giữ vĩnh viễn.

Lát này cũng là **phép thử RustFS** theo rủi ro đã ghi ở 006: nếu RustFS không chạy được với sink hoặc Trino thì đổi object storage (SeaweedFS hoặc Garage), chỉ đổi cấu hình S3.

**Mục tiêu**

- Mỗi thay đổi trên `payment_intent` và `payment_attempt` ở Kafka xuất hiện trong bảng bronze sạch trong vòng **15 phút** (5 phút sink commit + 10 phút chu kỳ khử trùng), **đúng một lần** dù sink ghi trùng.
- **Điều kiện tiên quyết từ spec CDC slice 2** ("phải có bằng chứng `(bảng, PK, LSN)` là duy nhất trước khi xây Bronze", hiện BLOCKED vì chưa có nguồn thật): lát này **được xây mà không chờ bằng chứng đó**, vì thiết kế không phụ thuộc vào nó: khóa kép theo merchant tách được dòng snapshot cùng LSN, và nếu nguồn thật sau này cho thấy LSN trùng trong cùng khóa thì chỉ cần thêm `kafka_offset` vào khóa MERGE (một dòng macro), không đổi bảng. Ghi rõ ở đây để thay cho yêu cầu cũ (đã chốt với người yêu cầu 2026-11-06).
- Trino truy vấn được cả bảng staging lẫn bảng sạch. dbt test xanh.
- Chạy lại bất kỳ bước nào (sink restart, dbt chạy lại, backfill một ngày) cho cùng kết quả.
- File nhỏ được gom và snapshot cũ được dọn tự động; số file mỗi partition không tăng vô hạn.
- Toàn bộ dựng bằng `docker compose` ở local, có test chạy được không cần Postgres nguồn.

**Không phải mục tiêu**

- Silver, gold, Metabase, luồng file settlement (lát sau).
- Real-time dưới phút, Flink, đường serving riêng.
- Exactly-once ở sink: tính đúng dựa vào khử trùng ở bronze, không dựa vào sink.
- HA cho Lakekeeper, RustFS, Trino. Phân quyền catalog. Erasure coding của RustFS.
- Đa vùng, đa tenant. Chỉ chừa cột và partition để mở rộng (§4).
- Nạp các bảng OLTP khác ngoài hai bảng trên (thêm bảng chỉ là thêm một model dbt và sửa include list).

**Điều làm lát này thất bại dù chạy được:** bảng sạch có dòng trùng theo `(khóa chính, source_lsn)`; event `op = d` không có dữ liệu dòng (vì sink bỏ `before`); dbt chạy lại làm nhân đôi dòng; compaction tranh commit với sink gây lỗi liên tục; secret S3 nằm trong file compose hoặc connector JSON dạng literal; cột PII lọt vào lake (chính sách cột của Debezium phải vẫn có hiệu lực, test quyền riêng tư phải đọc được bảng Iceberg).

## 2. Kiến trúc

```
Kafka (tohaku.oltp.<schema>.<bảng>, Avro)
   │
   │  Iceberg Kafka Connect sink  (cùng cụm Connect với Debezium; append-only; commit mỗi 5 phút)
   ▼
bronze.cdc_<bảng>_raw      Iceberg, Parquet trên RustFS, catalog Lakekeeper
   │  envelope Debezium nguyên văn + vị trí Kafka; partition days(received_at); giữ 3 ngày
   │
   │  dbt (dbt-trino) incremental, insert-only theo khóa (pk, source_lsn); chạy mỗi 10 phút
   ▼
bronze.cdc_<bảng>          phẳng, mỗi thay đổi một dòng, giữ vĩnh viễn; partition days(source_ts_ms)
   │
   └─► silver (lát sau)

Dagster: lịch dbt, bảo trì Iceberg (optimize mỗi giờ, expire/orphan mỗi ngày), asset check.
Trino: engine SQL cho dbt, bảo trì và truy vấn tay.
```

Ba vai trò, mỗi vai trò một chỗ:

| Vai trò | Thành phần | Không làm gì |
|---|---|---|
| Hộp thư đến | sink → `_raw` | Không biến đổi, không khử trùng |
| Phân loại | dbt → `cdc_<bảng>` | Không đọc Kafka |
| Dọn và lên lịch | Dagster + Trino | Không chứa SQL nghiệp vụ |

Hai quyết định tôi đưa ra (không phải của người yêu cầu, có thể đổi):

- **Dagster chỉ chạy lịch, bảo trì và kiểm tra.** Vòng đời sink (register, pause, resume) quản lý bằng script trong module `iceberg-sink`, giống cách Debezium đang làm. Lý do: sink chạy liên tục, không phải asset theo partition; nhét vào Dagster làm lineage sai ("Dagster tạo ra `_raw`" là không đúng).
- **Cả `_raw` lẫn `cdc_<bảng>` đều nằm trong namespace `bronze`**, đúng 006 §3.2. `_raw` là staging ngắn ngày, không phải tầng riêng.

## 3. Thành phần và phiên bản

Ghim theo mẫu hiện có: image có digest trong `docker-compose.yml`, phiên bản trong `infra/services/versions.lock.json`, plugin tải bằng `ADD --checksum` trong Dockerfile. Phiên bản dưới đây là bản spike đã chạy xanh; builder ghim đúng bản này (lấy digest đầy đủ khi pull), chỉ nâng khi có lý do và ghi finding.

| Thành phần | Chọn | Ghi chú |
|---|---|---|
| Object storage | **RustFS `rustfs/rustfs:1.0.4`** (2026-10-25), một node | Hai bucket: `tohaku-lake` (Iceberg) và `tohaku-landing` (file, lát sau; tạo ngay để ranh giới simulator ↔ nền tảng theo 006 có chỗ). Bucket tạo bằng service init một lần, idempotent (`curl --aws-sigv4` PUT là đủ, [spike: 200]). |
| Catalog | **Lakekeeper `quay.io/lakekeeper/catalog:v0.14.2`** + Postgres riêng (`lakekeeper-db`, `postgres:17.11` cùng ghim như `registry-db`) | Bootstrap idempotent bằng REST: `POST /management/v1/bootstrap`, tạo warehouse `tohaku` với storage profile `s3`, `flavor=s3-compat`, `path-style-access=true`, `sts-enabled=false`, bucket `tohaku-lake`, key-prefix `warehouse`; tạo namespace `bronze` qua `/catalog/v1/<warehouse-uuid>/namespaces` (sink **không** tự tạo namespace). **Credential vending: không dùng.** [spike: với RustFS không có STS, Lakekeeper chỉ trả remote-signing, Trino 484 chưa hỗ trợ → lỗi `Failed to initialize the vended credentials`]. Sink và Trino giữ key S3 tĩnh qua secret file. |
| Sink | **Apache Iceberg Kafka Connect 1.9.2**, zip từ Confluent Hub (`https://hub-downloads.confluent.io/api/plugins/iceberg/iceberg-kafka-connect/versions/1.9.2/iceberg-iceberg-kafka-connect-1.9.2.zip`, sha256 `85f87006000b201d3266166b82ef7bf569f2819d0b1387679db6531dc7394916`, Apache 2.0, ~152 MB) | Apache không publish zip runtime lên Maven; bản ≥ 1.10 phải tự build Gradle, không làm ở lát này. Thêm vào image `tohaku-cdc-connect` bằng `ADD --checksum` + giải nén vào `/opt/kafka/plugins/iceberg-sink`. Tag image `4.1.1-3.3.2-iceberg1.9.2`. Lớp connector `org.apache.iceberg.connect.IcebergSinkConnector`. |
| Engine SQL | **Trino `trinodb/trino:484`**, một node coordinator kiêm worker | Catalog `iceberg`: `iceberg.catalog.type=rest`, `iceberg.rest-catalog.uri=http://lakekeeper:8181/catalog`, `iceberg.rest-catalog.warehouse=tohaku`, `fs.s3.enabled=true`, `s3.endpoint`, `s3.region=us-east-1`, `s3.path-style-access=true`, `s3.aws-access-key`/`s3.aws-secret-key` qua secret [spike: tên property của 484, bản cũ `fs.native-s3.enabled`/`s3.aws-access-key-id` bị từ chối]. Bỏ `GCLockerRetryAllocationCount` khỏi `jvm.config` mẫu. `mem_limit` khởi điểm 2g. |
| dbt | `dbt-core` + `dbt-trino`, bản mới nhất tương thích Trino đã chọn | Là dependency của project Dagster, không có project riêng. |
| Điều phối | Dagster + `dagster-dbt`, bản mới nhất | Một project Python `pipelines/orchestration/dagster/` (007 §6). Chạy `dagster dev` trong container; webserver publish `127.0.0.1:3000`. |
| Registry | Apicurio 3.3.3 (đã có) | Sink dùng converter Apicurio như Debezium (`io.apicurio.registry.utils.converter.AvroConverter`, cùng bộ thuộc tính `apicurio.registry.*` trong `connectors/payments.json`). Không dùng converter Confluent. |

Cổng publish chỉ trên `127.0.0.1`, mỗi service một biến `TOHAKU_<SVC>_PORT` cho stack test đặt cổng khác, theo mẫu registry. Tất cả service mới nằm trong profile `lake` của compose gốc (`docker compose --profile lake up -d`); core CDC vẫn chạy được khi profile tắt.

**Secret** theo quy ước `.secrets/` (mode 600, mount `/run/secrets/*`, không literal trong compose): `rustfs-root` (access/secret key), `lakekeeper-db-password`, `lakekeeper.properties` (DB URL + key S3 cho warehouse), `iceberg-sink.properties` (key S3 cho sink), `trino-iceberg.properties` (key S3 cho Trino). Connector JSON tham chiếu bằng `${file:/run/secrets/...}` như Debezium đang làm. Secret của sink phải mount vào service `connect` lõi (không thuộc profile `lake`), nên dùng một compose overlay cho phần sink giống `source-network.compose.yml`, hoặc mount sẵn file rỗng mặc định; builder chọn.

## 4. Mô hình bảng

### 4.1 `bronze.cdc_<bảng>_raw` — sink ghi, append-only

Một bảng cho mỗi topic bảng. Sink **không được** đọc topic heartbeat, topic `transaction` và topic nội bộ Connect; dùng `topics` liệt kê rõ hai topic, không dùng regex.

Sink chạy **chế độ raw lồng nhau** (không dùng `DebeziumTransform` của sink: nó bỏ `before`, bỏ `source`, và `_cdc.offset` là offset Kafka chứ không phải LSN [spike]). Schema `_raw` do sink suy từ Avro, cộng SMT `org.apache.iceberg.connect.transforms.KafkaMetadataTransform` (`field_name=_kafka`, `nested=true`):

| Cột | Kiểu Iceberg | Ghi chú |
|---|---|---|
| `before` | struct (schema `<topic>.Value`), nullable | Null với `c` và `r` |
| `after` | struct, nullable | Null với `d` |
| `source` | struct `{lsn long, txId long, ts_ms long, ts_us long, snapshot string, db, schema, table, …}` | `source.lsn` là khóa khử trùng; `source.snapshot` phân biệt `true`/`last`/`false` |
| `transaction` | struct, nullable | Giữ, không dùng ở lát này |
| `op` | string | `c`, `u`, `d`, `r` |
| `ts_ms`, `ts_us`, `ts_ns` | long | Thời điểm Debezium xử lý |
| `_kafka` | struct `{topic string, partition int, offset long, timestamp long(ms) nullable}` | Từ SMT |
| `received_at` | timestamp(6) UTC | **Builder chọn** một trong hai: (a) SMT `InsertField` không có timestamp xử lý, nên dùng `_kafka.timestamp` (thời điểm message vào Kafka, ms) làm cột partition qua một cột dẫn xuất; hoặc (b) partition theo `days(ts_ms)` của Debezium. Mục đích chỉ là "ngày hộp thư" ổn định cho retention và watermark; chọn cái sink cho phép partition trực tiếp. Tên `received_at` trong spec này chỉ cột đó. |

Kiểu thô trong `before`/`after` với `time.precision.mode=adaptive` hiện tại [spike]: `NUMERIC(p,s)` → `decimal(38,s)` (precision bị nâng lên 38, scale giữ, giá trị đúng); `TIMESTAMP` → `long` micro giây; `TIMESTAMPTZ` → `string` ISO; `DATE` → `int`; `TIME` → `long`; uuid/enum → `string`; `NUMERIC` không precision → `struct<scale,value>` (Hyperswitch không dùng kiểu này cho hai bảng; nếu gặp thì xử lý ở silver). **Không đổi Debezium sang `time.precision.mode=connect`** ở lát này: đổi kiểu Avro bị `FULL_TRANSITIVE` chặn, phải dựng topic mới; bronze `cdc_<bảng>` cast (4.2) là đủ.

**Tombstone.** Debezium bật `tombstones.on.delete=true`; sink 1.9.2 **bỏ qua tombstone im lặng** [spike: 3 delete → 3 dòng `d`, 0 dòng tombstone]. Không cần SMT. IC-05 vẫn kiểm để bắt thay đổi hành vi khi nâng bản.

**Schema evolution.** Sink bật tự thêm cột khi schema Avro có cột mới; không bao giờ tự xoá hay đổi kiểu. Đổi kiểu cột ở nguồn đã bị registry chặn (`FULL_TRANSITIVE`, spec Avro §5), nên sink không gặp.

**Thuộc tính bảng:** Parquet, nén zstd, `write.target-file-size-bytes` 128 MB, `history.expire.max-snapshot-age-ms` 3 ngày, `write.metadata.delete-after-commit.enabled=true`, `write.metadata.previous-versions-max=20`. **Cách tạo bảng (quyết định của người viết spec):** để **sink tự tạo** với tùy chọn auto-create, kèm partition mặc định `days(received_at)` và bộ thuộc tính trên đặt trong cấu hình connector; script bootstrap chỉ tạo namespace `bronze`. Lý do: struct `before`/`after` có hơn trăm cột và kiểu phải khớp đúng thứ sink suy từ Avro; DDL viết tay sẽ trôi mỗi khi chính sách cột đổi. Yêu cầu giữ nguyên: partition và thuộc tính phải do cấu hình của mình quyết, không phải mặc định của sink; test IC-01 kiểm partition spec và thuộc tính sau khi bảng được tạo. Auto-create đã chạy [spike], nhưng `iceberg.tables.default-partition-by` và `auto-create-props` **chưa thử**; nếu không đặt được partition khi auto-create thì cho sink tạo bảng rồi `ALTER TABLE` partition/thuộc tính bằng Trino trong bootstrap (idempotent), không viết DDL tay.

**Isolation level.** Topic nguồn do producer transactional ghi (Debezium `exactly.once.support=required`), nên sink **bắt buộc** `consumer.override.isolation.level=read_committed` [spike: đã chạy với giá trị này] để record của transaction bị abort không vào `_raw`. Hệ quả: offset trên topic có khoảng trống (commit marker), nên không dùng công thức "đếm theo offset" làm check.

**Retention dữ liệu:** 3 ngày theo `received_at`, xoá bằng `DELETE WHERE received_at < now() - 3 days` trong job bảo trì, chỉ sau khi dbt đã chạy qua ngày đó (check ở §6). 3 ngày là lựa chọn của tôi: đủ để dbt hỏng qua cuối tuần mà không mất dữ liệu, ngắn hơn retention Kafka (7 ngày) nên không phải "bản sao thứ hai".

### 4.2 `bronze.cdc_<bảng>` — dbt ghi, mỗi thay đổi một dòng, vĩnh viễn

| Cột | Ghi chú |
|---|---|
| Toàn bộ cột của bảng nguồn sau chính sách cột, **giữ tên gốc Hyperswitch** | Từ `after`; với `op = d` lấy từ `before` |
| `op` | Giữ |
| `is_deleted` | boolean, `op = 'd'` |
| `source_lsn`, `source_ts_ms`, `source_txid`, `source_snapshot` | Phẳng hóa từ `source.{lsn, ts_ms, txId, snapshot}`; `source_ts_ms` cast sang `timestamp(6)` |
| `kafka_offset`, `received_at` | Từ `_kafka.offset` và cột partition của `_raw`. Bỏ `_kafka.{topic,partition,timestamp}`, `before`, `after`, `transaction` |
| `loaded_at` | timestamp dbt ghi dòng |

- **Khóa duy nhất:** `(<pk nguồn>, source_lsn)` với pk **kép** theo `docs/04` và `column-policy.yaml`: `payment_intent` là `(payment_id, merchant_id)`, `payment_attempt` là `(attempt_id, merchant_id)`. Bắt buộc dùng cả hai cột: mọi dòng snapshot dùng chung một `source.lsn`, nên khóa một cột sẽ làm MERGE lặng lẽ bỏ dòng cùng id khác merchant (case CDC-03 của simulator).
- **Kiểu dữ liệu (quyết định của người viết spec):** bronze `cdc_<bảng>` **cast về kiểu Iceberg đúng nghĩa**, không giữ kiểu thô của Avro: Debezium (`adaptive`, `precise`) đẩy timestamp thành `long` micro giây với tên logic `io.debezium.time.MicroTimestamp`/`ZonedTimestamp`, số thập phân thành `bytes` decimal. Macro `cdc_flatten` nhận bảng ánh xạ cột → kiểu đích (sinh một lần từ schema trong registry, lưu thành YAML trong dbt project, có test so với registry để không trôi). Silver không phải cast lại. `_raw` giữ nguyên kiểu thô.
- **Partition:** `days(source_ts_ms)`. Thời gian nghiệp vụ, phục vụ truy vấn theo ngày và backfill theo ngày.
- **Chiến lược dbt:** `materialized='incremental'`, `incremental_strategy='merge'` với `unique_key` là khóa trên, nhưng **chỉ `WHEN NOT MATCHED THEN INSERT`** (không update), để dòng đã có không bao giờ bị ghi đè. Lọc đầu vào theo watermark: `received_at > (select max(received_at) from this) - interval '1 hour'` (lùi 1 giờ để event sink commit muộn không bị bỏ; trùng đã có MERGE chặn). Full refresh phải cho cùng kết quả như incremental (test IC-08).
- **Macro dùng chung** `cdc_flatten(source_table, pk)` sinh SELECT từ `_raw`, để model của mỗi bảng chỉ còn vài dòng; thêm bảng mới là thêm một file model.
- **Thứ tự và snapshot:** không giả định `source_lsn` tăng theo nghiệp vụ với `source_snapshot != 'false'`. Silver sẽ xử lý; bronze chỉ giữ nguyên.
- **Thuộc tính:** Parquet zstd, target file 256 MB, expire snapshot 7 ngày.

### 4.3 Chừa chỗ mở rộng

Không thêm cột `region` hay `tenant` lúc này (người yêu cầu chưa có nhu cầu đa vùng). Hợp đồng ở 4.2 không phụ thuộc cách nạp: đổi sink sang Flink hay consumer PyIceberg sau này chỉ cần ghi đúng 4.1.

## 5. Sink: cấu hình và vận hành

Module `pipelines/ingestion/iceberg-sink/`:

```
connectors/cdc-oltp.json     # template; secret và endpoint qua ${file:...}
scripts/register.sh          # PUT /connectors/<name>/config, idempotent
scripts/status.sh            # trạng thái task, offset lag
scripts/bootstrap-tables.sql # DDL bảng _raw (chạy qua Trino)
tests/                       # xem §7
README.md
```

Không có `pyproject.toml` trong module này trừ khi test cần (007 §7). Test của lát này nằm trong project Dagster (§7) để không thêm lockfile.

Cấu hình sink đã chạy xanh trong spike (builder lấy làm gốc, thay key S3 bằng `${file:...}`):

```json
{
  "connector.class": "org.apache.iceberg.connect.IcebergSinkConnector",
  "tasks.max": "1",
  "topics": "tohaku.oltp.public.payment_intent,tohaku.oltp.public.payment_attempt",
  "consumer.override.isolation.level": "read_committed",
  "errors.tolerance": "none",
  "key.converter": "io.apicurio.registry.utils.converter.AvroConverter",
  "key.converter.apicurio.registry.url": "http://registry:8080/apis/registry/v3",
  "key.converter.apicurio.registry.as-confluent": "true",
  "key.converter.apicurio.registry.headers.enabled": "false",
  "key.converter.apicurio.registry.use-id": "contentId",
  "value.converter": "io.apicurio.registry.utils.converter.AvroConverter",
  "value.converter.apicurio.registry.url": "http://registry:8080/apis/registry/v3",
  "value.converter.apicurio.registry.as-confluent": "true",
  "value.converter.apicurio.registry.headers.enabled": "false",
  "value.converter.apicurio.registry.use-id": "contentId",
  "transforms": "kafkameta",
  "transforms.kafkameta.type": "org.apache.iceberg.connect.transforms.KafkaMetadataTransform",
  "transforms.kafkameta.field_name": "_kafka",
  "transforms.kafkameta.nested": "true",
  "iceberg.tables": "bronze.cdc_payment_intent_raw,bronze.cdc_payment_attempt_raw",
  "iceberg.tables.route-field": "_kafka.topic",
  "iceberg.table.bronze.cdc_payment_intent_raw.route-regex": "tohaku\\.oltp\\.public\\.payment_intent",
  "iceberg.table.bronze.cdc_payment_attempt_raw.route-regex": "tohaku\\.oltp\\.public\\.payment_attempt",
  "iceberg.tables.auto-create-enabled": "true",
  "iceberg.tables.evolve-schema-enabled": "true",
  "iceberg.tables.schema-force-optional": "false",
  "iceberg.control.topic": "tohaku-iceberg-control",
  "iceberg.control.commit.interval-ms": "300000",
  "iceberg.control.commit.timeout-ms": "30000",
  "iceberg.kafka.bootstrap.servers": "kafka:9092",
  "iceberg.catalog": "lakekeeper",
  "iceberg.catalog.type": "rest",
  "iceberg.catalog.uri": "http://lakekeeper:8181/catalog",
  "iceberg.catalog.warehouse": "tohaku",
  "iceberg.catalog.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
  "iceberg.catalog.s3.endpoint": "http://rustfs:9000",
  "iceberg.catalog.s3.path-style-access": "true",
  "iceberg.catalog.s3.access-key-id": "${file:/run/secrets/iceberg-sink.properties:access-key}",
  "iceberg.catalog.s3.secret-access-key": "${file:/run/secrets/iceberg-sink.properties:secret-key}",
  "iceberg.catalog.client.region": "us-east-1"
}
```

Tên connector `tohaku-iceberg-cdc`. Control topic `tohaku-iceberg-control` tạo trong bước bootstrap topic hiện có (broker tắt auto-create). Không dùng `upsert`/`cdc` mode. Prefix topic tham số hóa cho stack test. Thêm `iceberg.tables.default-partition-by` và `auto-create-props` theo 4.1 (chưa kiểm).

Bằng chứng từ spike về tính đúng: 2 lần SIGKILL Connect giữa batch (4.100 và 3.075 event), sau restart số dòng bằng số event, 0 offset trùng, 0 thiếu, 0 file mồ côi; cơ chế là offset consumer chỉ commit cùng snapshot Iceberg. Chưa kiểm: kill đúng lúc coordinator gọi REST commit, nhiều task/partition, file > 5 MB (multipart).

**Vận hành:**
- Sink chết hoặc pause: Kafka giữ, khởi động lại chạy tiếp từ offset đã commit; có thể trùng vài phút cuối, MERGE chặn.
- Lakekeeper hoặc RustFS ngừng: commit thất bại, task `FAILED` sau retry; cảnh báo; restart task sau khi dịch vụ quay lại. Không mất dữ liệu vì offset chưa commit.
- Registry ngừng: như Debezium (spec Avro §2).
- Đổi schema nguồn: xem 4.1.
- **Monitoring** (profile `monitoring`): JMX của sink qua exporter sẵn có; `connect-status-exporter` đã theo dõi mọi connector nên tự có sink. Thêm scrape Lakekeeper và Trino nếu có endpoint Prometheus (chưa kiểm trong spike); RustFS tuỳ hỗ trợ. Cảnh báo mới: sink task không `RUNNING` quá 5 phút; không có commit mới quá 20 phút khi topic có message mới (đo bằng offset lag).

## 6. Dagster: asset, lịch, bảo trì, kiểm tra

Project `pipelines/orchestration/dagster/` (một `pyproject.toml`, `uv.lock`, `.python-version`), chứa cả dbt project ở `pipelines/transform/dbt/` (dbt project là thư mục riêng theo chức năng, nhưng chạy bằng môi trường Python của Dagster qua `dagster-dbt`).

| Asset / job | Lịch | Nội dung |
|---|---|---|
| `bronze/cdc_payment_intent`, `bronze/cdc_payment_attempt` (từ dbt manifest) | mỗi 10 phút | `dbt build --select bronze` |
| `maintenance/optimize_raw` | mỗi giờ | `ALTER TABLE ... EXECUTE optimize` trên `_raw`, **chỉ partition `received_at < hôm nay`** để không tranh commit với sink trên partition đang ghi |
| `maintenance/optimize_bronze` | mỗi ngày 02:00 | optimize `cdc_<bảng>` partition hôm qua |
| `maintenance/expire` | mỗi ngày 03:00 | `expire_snapshots`, `remove_orphan_files` cho cả 4 bảng; sau đó `DELETE` `_raw` quá 3 ngày **chỉ khi** asset dbt đã chạy thành công sau thời điểm `received_at` lớn nhất bị xoá |
| Sensor `kafka_lag` (tuỳ chọn, có thể để lát sau) | — | Cảnh báo khi offset lag tăng mà `_raw` không tăng |

**Asset check** (hiện trên UI, là cơ sở cho dashboard "Data trust" sau này):
- `no_duplicate_key`: `count(*) = count(distinct (pk, source_lsn))` trên `cdc_<bảng>`.
- `delete_has_payload`: không có dòng `is_deleted` mà pk null.
- `raw_to_bronze_lag`: `max(received_at)` của `_raw` trừ `max(received_at)` của `cdc_<bảng>` < 20 phút.
- `sink_lag`: consumer lag của group sink (qua Kafka admin API) dưới ngưỡng, và `max(kafka_offset)` trong `_raw` của mỗi partition không nhỏ hơn end offset trừ ngưỡng. Thay cho đếm offset liên tục, vì offset có khoảng trống do transaction marker.
- `lsn_monotonic_per_partition` (tuỳ chọn): trong `_raw`, với `source_snapshot = 'false'`, `source_lsn` không giảm theo `kafka_offset` trong cùng partition; vi phạm thì cảnh báo (dấu hiệu Debezium replay).

**Partition Dagster** cho hai asset dbt: theo ngày của **`received_at`** (ngày hộp thư, trùng với watermark và retention của `_raw`), không theo ngày nghiệp vụ. Lịch 10 phút chạy partition hôm nay; backfill một partition là chạy lại MERGE cho ngày nhận đó, idempotent. **Phạm vi backfill từ `_raw` là 3 ngày.** Xa hơn (tới 7 ngày retention Kafka) thì theo runbook "nạp lại từ Kafka": pause sink, reset offset của consumer group sink về thời điểm cần, resume; `_raw` nhận lại, MERGE chặn trùng. Runbook ghi trong README module, test IC-14 kiểm một lần. Quá 7 ngày thì chỉ còn snapshot lại từ nguồn (ngoài phạm vi).

## 7. Test

Nằm ở `pipelines/orchestration/dagster/tests/` (unit) và `tests/integration/` (cần stack). Fixture integration **tự sinh event Avro** đúng hình dạng envelope Debezium (dùng lại hàm Avro trong `pipelines/ingestion/debezium/src/tohaku_cdc/avro.py` **qua copy hoặc gọi CLI, không import chéo** theo 007 §8) lên topic test `tohaku.oltp.<run_id>.public.<bảng>`, đăng ký schema vào registry. Không cần Postgres nguồn, nên **không BLOCKED** như CDC.

**Nguồn schema cho fixture (quyết định của người viết spec):** không tự suy schema từ `column-policy.yaml`. Builder chạy **một lần** stack CDC với `oltp_test` của simulator (đường đã dùng trong spike Avro 2026-10-21), export các subject từ registry (`<topic>-key`, `<topic>-value`, `<topic>.Value`, `Source`, `event.block`) thành file `.avsc`, commit vào `tests/fixtures/avro/` kèm ghi chú phiên bản Debezium 3.3.2 và ngày export. Fixture dùng đúng schema đó; test `fixture_matches_registry` so fixture với registry của stack đang chạy để phát hiện trôi. Khi nâng Debezium thì export lại.

**Stack test dùng chung stack chính** (đã chốt với người yêu cầu 2026-11-06; khác mẫu `tohaku-cdc-test-*` vì máy hiện tại không chạy nổi hai stack đầy đủ). Cô lập bằng `run_id`: topic `tohaku.oltp.<run_id>.public.<bảng>`, namespace Iceberg `test_<run_id>`, prefix S3 `test/<run_id>/` trong bucket `tohaku-lake` (hoặc bucket riêng nếu Lakekeeper cần), connector `tohaku-iceberg-test-<run_id>`, control topic riêng, dbt target/schema `test_<run_id>`. Test chỉ dọn tài nguyên mang `run_id` của mình; không đụng `bronze`, connector `tohaku-iceberg-cdc`, hay bucket `tohaku-landing`. Guard: từ chối chạy nếu `run_id` rỗng hoặc tên tài nguyên không có prefix test.

| ID | Kiểm gì | Cách |
|---|---|---|
| IC-01 | Sink ghi `_raw` đúng cột, đúng kiểu (decimal minor unit, timestamp micros, nullable) | Sinh 100 event, đọc qua Trino, so từng cột |
| IC-02 | Trino đọc được bảng trên RustFS + Lakekeeper (phép thử RustFS) | Chính IC-01 cộng `SELECT count(*)` và `$files` |
| IC-03 | Sink chỉ đọc topic bảng; heartbeat/transaction không vào lake | Có message heartbeat trong stack, bảng không có |
| IC-04 | dbt flatten đúng: mỗi event một dòng, cột nguồn đúng tên, `d` lấy `before` | So với event đã sinh |
| IC-05 | Tombstone bị bỏ qua, không gây lỗi task | Sinh `d` + tombstone |
| IC-06 | Trùng ở sink không trùng ở bảng sạch | Sinh lại cùng 50 event (cùng lsn) lên topic; `_raw` có 150, `cdc_` có 100 |
| IC-07 | Sink restart giữa chừng không mất dòng | Kill task sau khi sinh 1.000, restart, chờ 2 commit, `cdc_` = 1.000 |
| IC-08 | dbt full-refresh = incremental | Chạy cả hai cách, so hash |
| IC-09 | Optimize giảm số file, expire không làm mất dòng, không lỗi vì tranh commit | Chạy sink 3 commit, optimize, đếm `$files` trước/sau, count không đổi |
| IC-10 | Chính sách cột: cột bị loại ở Debezium không có trong schema `_raw` và `cdc_` | Đọc `information_schema.columns` |
| IC-11 | Asset check Dagster pass trên dữ liệu sạch và fail khi cố tình chèn trùng | Chèn thủ công qua Trino |
| IC-12 | Lakekeeper restart: sink và Trino chạy tiếp, catalog không mất bảng | restart container, IC-02 lại |
| IC-13 | Secret không có literal trong repo | grep compose/JSON/Dockerfile |
| IC-14 | Runbook nạp lại từ Kafka: reset offset sink về sớm hơn, `_raw` nhận lại, `cdc_` không đổi số dòng | Chạy runbook sau IC-06 |
| IC-15 | `read_committed`: record của transaction bị abort không vào `_raw` | Producer test mở transaction, ghi, abort; đếm `_raw` |

Unit test: macro `cdc_flatten` (render SQL với schema giả), script bootstrap idempotent (chạy hai lần không lỗi), parse config sink.

## 8. Thứ tự xây (gợi ý cho plan)

1. RustFS + bucket init + Lakekeeper + warehouse bootstrap; Trino đọc catalog rỗng. (Phép thử RustFS sớm nhất.)
2. Plugin sink vào image Connect; DDL `_raw`; register sink; IC-01..03, 05.
3. dbt project, macro, hai model; IC-04, 06, 08, 10.
4. Dagster: asset dbt, lịch, bảo trì; IC-07, 09, 11, 12.
5. Monitoring, README, cập nhật README gốc và `versions.lock.json`.

Mỗi bước có test chạy xanh trước khi sang bước sau (006 §4).

## 9. Để builder quyết

- Cột partition của `_raw` (4.1, `received_at`): từ `_kafka.timestamp` hay `ts_ms`.
- `default-partition-by`/`auto-create-props` của sink hay `ALTER TABLE` sau auto-create.
- Cách chạy Trino `optimize` theo partition (cú pháp `WHERE` của Trino cho `EXECUTE optimize`); `iceberg.expire_snapshots_min_retention` của Trino mặc định 7 ngày, phải hạ qua session property để expire `_raw` 3 ngày [spike: `SET SESSION iceberg.expire_snapshots_min_retention` chạy được].
- dbt-trino không có sẵn chiến lược merge chỉ-insert; override macro `get_merge_sql` hoặc dùng `incremental_strategy='append'` kèm `WHERE NOT EXISTS`; builder chọn và ghi lý do.
- Bố cục file compose: thêm vào gốc với profile `lake` hay tách `compose.lake.yml`; ưu tiên profile nếu file gốc chưa quá dài.
- `mem_limit` từng service sau khi đo.

## 10. Rủi ro riêng của lát này

| Rủi ro | Giảm bằng |
|---|---|
| Sink không đọc được Avro của Apicurio | **Đã loại** [spike: converter Apicurio v3 + `as-confluent=true` đọc được wire format Debezium ghi, không cần converter Confluent] |
| RustFS lỗi với S3 của sink/Trino | **Đã loại cho file < 5 MB** [spike: ~15 commit, optimize, expire, orphan đều chạy; cần `path-style-access=true` ở cả ba phía và một `region` bất kỳ]. **Multipart > 5 MB chưa kiểm**: IC-09 thêm một ca ghi file lớn (giảm `write.target-file-size-bytes` hoặc bơm nhiều event) trước khi coi RustFS đạt. Đường lui SeaweedFS/Garage theo 006 |
| File nhỏ | [spike: 1 file/commit/bảng, ~80–200 B/record; 5 phút/commit ≈ 288 file/ngày/bảng]. Optimize 6 → 1 file đã chạy. Lịch §6 là đủ ở tải POC |
| Optimize tranh commit với sink | Chỉ optimize partition cũ; retry; IC-09 |
| dbt MERGE chậm khi `cdc_` lớn | Watermark 1 giờ giới hạn đầu vào; MERGE chỉ chạm partition gần đây |
| Nhiều thành phần mới (4 service) | Thứ tự §8, mỗi bước test |

## Findings khi xây (2026-11-06)

Hệ thống đã dựng khác chữ của §4–§6 ở các điểm dưới. Các mục trên giữ nguyên; chi tiết ở README từng module và báo cáo task trong `.superpowers/sdd/2026-11-06-bronze-iceberg-ingest/`.

- **Insert-only không dùng MERGE** (§4.2, §5, §6): `incremental_strategy='append'` kèm `NOT EXISTS` theo `(pk kép, source_lsn)` (`macros/insert_only.sql`), vì dbt-trino không có merge chỉ-insert (§9 cho phép). Chỗ nào spec ghi "MERGE chặn trùng" thì hiểu là anti-join này. Trong một lô, bản trùng loại bằng `row_number()`.
- **Anti-join giới hạn theo `source_ts_ms`, không theo `received_at`** (§4.2 "watermark ... trùng đã có MERGE chặn"): phía đích chỉ quét các ngày `source_ts_ms` từ min đến max + 1 ngày của lô, để bản gốc cũ bao nhiêu cũng vẫn được so khớp; replay đến sau khi bản gốc rời cửa sổ vẫn bị chặn (test `test_ic06_replay_after_originals_left_the_window`).
- **`received_at` là timestamp record Kafka** (§4.1 để builder chọn): SMT `InsertField$Value` với `timestamp.field`, kiểu `timestamp(6) with time zone`; không phải lúc sink xử lý. Nạp lại từ Kafka giữ nguyên `received_at` và ngày partition cũ; Debezium phát lại thì có `received_at` mới.
- **Lịch dbt chạy hôm qua + hôm nay** (§6 "lịch 10 phút chạy partition hôm nay"): mỗi tick một run gộp hai partition ngày UTC, để dòng sink commit sau nửa đêm với `received_at` hôm qua vẫn được nạp. Dòng cũ hơn hôm qua cần backfill tay. Lịch bỏ qua tick khi run trước còn `QUEUED`/`STARTING`/`STARTED`/`CANCELING`; tag `tohaku/dbt-bronze` giới hạn 1 run, pool `dbt_bronze` giới hạn 1.
- **Replay = stop / `PATCH` offsets / resume** (§6 "pause sink, reset offset của consumer group"): `scripts/replay.sh` dùng `PUT /stop`, `PATCH /connectors/<c>/offsets`, `PUT /resume` (KIP-875). Sink 1.9.2 đọc lại đúng từ offset mới (IC-14), dù Connect cảnh báo connector có thể tự quản offset.
- **Trino 484 không đặt được `history.expire.max-snapshot-age-ms`** (§4.1, §4.2): bị từ chối trong `extra_properties` và `ALTER TABLE ... SET PROPERTIES` ("Illegal keys in extra_properties"). Hạn giữ snapshot (`_raw` 3 ngày, `cdc_` 7 ngày) do job `expire` của Dagster thực thi. Thuộc tính `_raw` khác vẫn đặt qua `auto-create-props` của sink.
- **Xoá `_raw` là DELETE theo dòng có anti-join** (§4.1, §6): chỉ xoá dòng mà `(pk, source_lsn)` đã có trong `cdc_<bảng>`, sau hai chốt chặn (lần chạy dbt thành công mới hơn phần sẽ xoá, và không còn dòng chưa nạp). Hệ quả: xoá theo dòng, không phải chỉ metadata; optimize/expire thu hồi file.
- **Lakekeeper nhận secret qua `env_file`** (§3 "mount `/run/secrets/*`"): image v0.14.2 không có shell và không hỗ trợ biến `*_FILE`, nên encryption key và URL DB nằm trong env của container, đọc được bằng `docker inspect`. Chấp nhận cho POC một máy. RustFS chạy `user: "0"` để đọc secret mode 600.
- **Cổng Dagster 13001** (§3 ghi `127.0.0.1:3000`, plan ghi 13000): Grafana (profile `monitoring`) đã giữ 13000.
- **Monitoring** (§5 "`connect-status-exporter` đã theo dõi mọi connector"): exporter chỉ đọc một connector, nên chạy thêm instance `connect-status-exporter-lake` cho `tohaku-iceberg-cdc`. Sink 1.9.2 không có MBean riêng, không có metric commit; alert `LakeSinkNoCommit` dùng lag fetch của consumer (`records-lag`) cộng counter đọc, không thấy trường hợp đọc được mà không commit được, phần đó do check `sink_lag` của Dagster. Lakekeeper có `/metrics` ở cổng 9000; Trino `/metrics` cần header `X-Trino-User`. RustFS chưa scrape.
- **Multipart** (§10): kiểm bằng connector test với part size 5 MB (`iceberg.catalog.s3.multipart.part-size-bytes`), file 13 MB, ETag `-3`. Production dùng part 32 MB / file 128 MB, cùng đường code nhưng chưa kiểm riêng.
- **Full refresh mâu thuẫn với retention** (§4.2 "Full refresh phải cho cùng kết quả như incremental (test IC-08)" và "vĩnh viễn", đối chiếu §4.1 "Retention dữ liệu: 3 ngày"): `cdc_<bảng>` giữ vĩnh viễn nhưng `_raw` chỉ giữ 3 ngày, nên full refresh chỉ bằng incremental khi `_raw` còn toàn bộ lịch sử; sau 3 ngày nó lặng lẽ xoá mọi thay đổi cũ hơn. Cách giải: model bronze đặt `full_refresh: false` qua `var('allow_full_refresh', false)` (`dbt --full-refresh` chạy như incremental), IC-08 truyền `allow_full_refresh: true` trên namespace test; test `test_full_refresh_is_ignored_without_the_var` kiểm khoá. Kèm theo, `on_schema_change` đổi từ `fail` sang `append_new_columns` (đã thử trên Trino 484/Iceberg, dbt-trino 1.11.0), để cột mới ở nguồn không buộc phải full refresh.
- **Lịch dbt chạy 3 ngày, thay cho "hôm qua + hôm nay"** (mục "Lịch dbt chạy hôm qua + hôm nay" ở trên, sau review cả nhánh): dòng có `received_at` cũ hơn hôm qua trước đây không được nạp tự động và không gì báo. Nay mỗi tick là một run gộp 3 partition ngày UTC (hôm nay, hôm qua, hôm kia, bằng retention `_raw`), vẫn single-run và bỏ qua khi run trước chưa xong. Cũ hơn thì backfill tay; check mới `raw_unloaded` (anti-join `_raw` nhận hơn 1 giờ trước với `cdc_` theo `(pk, source_lsn)`) đỏ khi còn dòng chưa nạp, ghi số dòng và `received_at` cũ nhất.
- **`test_fixture_matches_registry` không phát hiện trôi** (§4.2 "có test so với registry để không trôi", §7 "so fixture với registry của stack đang chạy để phát hiện trôi"): stack lõi chưa có connector nguồn thật, nên không có subject production để so. Test chỉ đăng ký fixture dưới subject theo `run_id` rồi đọc lại (round trip) và kiểm `diff_schema` thấy cột nullable mới. Trôi thật chỉ thấy qua `git diff` sau khi export lại; so với subject production là việc tiếp theo khi có nguồn thật.
- **`connect-status-exporter-lake` chuyển sang profile `lake`** (mục "Monitoring" ở trên): ở profile `monitoring`, chạy monitoring không có lake sinh alert `LakeSinkTaskNotRunning` giả. Compose không có "lake VÀ monitoring", nên exporter theo lake. Monitoring không có lake vẫn bắn `CdcTargetDown` (ba target lake), `LakekeeperDown`, `TrinoDown`; liệt kê ở `infra/README.md`.
