# CDC PostgreSQL → Kafka

Module Python độc lập; chạy bằng `uv run --project pipelines/ingestion/debezium tohaku-cdc`.
Nguồn phải được bàn giao và `bootstrap` / `preflight --phase ready` thành công trước `register`.
Các lệnh: `check-config`, `preflight --phase prepare|ready`, `bootstrap`, `render`,
`register`, `status`, `wait-ready --timeout 300`.

`render` chỉ đọc endpoint và manifest, không mở file password; JSON chứa reference
`${file:/run/secrets/cdc.properties:password}`. `register` kiểm tra identity bất biến,
preflight ready, validate REST rồi mới upsert. Không reset slot hay offset.

`status` chỉ đọc. `wait-ready` chốt target WAL LSN lúc bắt đầu, yêu cầu mọi task
RUNNING, snapshot không chạy, streaming Connected và slot confirmed_flush_lsn đạt target.
Thiếu metrics/LSN là unknown hoặc lỗi, không READY. Đọc JMX trực tiếp từ core
`http://connect:9404/metrics`, không cần profile monitoring. Chạy tooling trên cùng
network với Connect và external network nguồn; REST publish trên host không làm
JMX tự reachable từ host. Không coi REST 200 là bằng chứng bắt kịp.

## File secret ngoài Git

Operator tạo hai file riêng trong `.secrets/` (gitignored), không đặt password vào
`.env` và không đưa config GET có password đã resolve vào log/report:

- `TOHAKU_SOURCE_PASSWORD_FILE`: UTF-8 một dòng cho psycopg; newline cuối được bỏ,
  giữ nguyên khoảng trắng, `#`, `:`, `=`, backslash và Unicode. Password không chứa
  newline thật; không thêm dấu nháy bao quanh giá trị.
- `TOHAKU_CONNECT_SECRET_FILE`: Java properties với key `password`, mount read-only
  thành `/run/secrets/cdc.properties` bằng source network overlay.

Trong giá trị Java properties, escape backslash thành `\\`, `=` thành `\=`,
`:` thành `\:`, `#` thành `\#`, khoảng trắng đầu thành `\ `; newline thành
`\n` (nhưng hợp đồng password một dòng ở trên không cho newline thật).
Unicode nên ghi bằng `\uXXXX`; ký tự ngoài BMP dùng hai UTF-16 surrogate escapes.
Ví dụ password giả lập `#:=\é` có dòng properties
`password=\#\:\=\\\u00e9`.
Hai file phải giải mã ra cùng password. Đặt owner/group và mode cho đúng UID runtime:
Connect dùng `appuser` UID/GID `1000:1000` (đã kiểm runtime core); kiểm lại khi đổi image bằng `docker compose run --rm --no-deps
--entrypoint id connect`; tooling phải đọc được file plaintext. Dùng mode tối thiểu
`0400` hoặc `0440` theo ownership đã cấp, không làm file world-readable. Mount là
`:ro`; source overlay không mount plaintext password vào Connect.

Integration với password có `#:=\` và Unicode cần nguồn `_test` được bàn giao;
không dùng DB demo hay container nguồn tự đoán. Kết quả skip/BLOCKED không phải
bằng chứng Java properties/UID đã chạy thành công.

## Kiểm thử recovery và mất WAL

`scripts/test-stack.sh` có các mode `unit`, `source`, `recovery`, `wal-loss`. Ba mode sau
cần handoff nguồn `_test`, Compose project `tohaku-cdc-test-*` và các secret file; thiếu
handoff thì exit 3 kèm `BLOCKED`, không dùng DB thay thế.

`recovery` chạy từng kịch bản qua các phase `prepare` → (dừng service) `write` →
(khởi động lại) `assert-recovered`; mỗi kịch bản có namespace run riêng:

- CDC-07: dừng `kafka` 60 giây (`TOHAKU_FAULT_SECONDS`) trong lúc nguồn commit 100 update.
- CDC-06: dừng `connect` sau khi offset nguồn đã flush, ghi 100 update rồi khởi động lại.
- Restart snapshot: dừng `connect` khi `SnapshotRunning=1` trên fixture 50.000 cặp; snapshot
  chạy lại phải hội tụ đủ mọi key, và phải có READ lặp để chứng minh đã ngắt giữa chừng.
- CDC-11 (mode `source`): chạy lại bootstrap/register không tạo READ mới, không đổi slot/offset.

Wrapper chỉ `stop`/`start` service `kafka`, `connect` của project test đã xác minh, không
đụng PostgreSQL nguồn. Evidence (timeline, checkpoint offset, key/amount giả, report
thiếu/lặp/thứ tự) ghi vào `.data/cdc/tests/<run_id>/` và được giữ lại khi test fail
hoặc timeout. Record lặp được đếm và báo cáo, không bị loại để test pass.

`wal-loss` (CDC-14) chỉ chạy khi `TOHAKU_ALLOW_WAL_FAULT=1` và handoff có
`"wal_fault": true` cho instance nguồn riêng mà bên nguồn đã đặt WAL budget nhỏ. Test
dừng `connect`, ghi WAL tổng hợp (`pg_logical_emit_message`, tối đa 120 giây / 256 MiB)
tới khi slot `wal_status=lost`, khởi động lại và yêu cầu task báo FAILED, slot/prefix/
snapshot mode không đổi, không có snapshot tự cứu. Không có instance riêng thì CDC-14 là
BLOCKED và không tính vào PASS.

Phạm vi bằng chứng: các test chứng minh không mất thay đổi đã commit khi slot còn giữ
WAL. Khi WAL đã mất, snapshot lại chỉ dựng trạng thái hiện tại; đó **không** phải hồi
phục lịch sử thay đổi cũ và cần operator quyết định (slot/prefix mới).

## Monitoring (profile tùy chọn)

`docker compose --profile monitoring up -d` bật Prometheus (`127.0.0.1:19090`, retention 7 ngày,
scrape/evaluation 15 giây), Grafana (`127.0.0.1:13000`, password admin đọc từ
`TOHAKU_GRAFANA_PASSWORD_FILE`) và `connect-status-exporter`. Khi ghép nguồn, thêm
`-f infra/services/kafka-connect/source-network.compose.yml` để có `postgres-exporter` dùng
role monitor (xem `infra/services/postgres/README.md`). Tắt profile không ảnh hưởng core:
JMX `:9404` của Kafka/Connect và lệnh `status` / `wait-ready` vẫn chạy.

- `connect-status-exporter` (`tohaku-cdc metrics`) chỉ gọi Connect REST, không có credential
  nguồn. Mỗi scrape đọc lại REST; lỗi/timeout/404/response hỏng xuất
  `tohaku_connect_status_scrape_success 0` và bỏ hẳn `tohaku_connect_state`, không giữ trạng
  thái xanh cũ. Exporter này không kết luận "đã bắt kịp"; READY vẫn là `wait-ready`.
- Query slot sinh bằng `tohaku-cdc render-monitoring --output infra/monitoring/prometheus/postgres-queries.yml`
  (đọc `TOHAKU_SLOT_NAME`, chỉ nhận `[a-z0-9_]+`). Luôn trả một dòng; slot chưa có thì
  `tohaku_pg_slot_present=0`. Metric byte chỉ có nghĩa khi `tohaku_pg_slot_lsn_available=1`.
- Dashboard `tohaku-cdc` provision read-only, datasource UID `tohaku-prometheus`. Event rate
  gồm cả heartbeat; panel snapshot không suy ra % hoàn thành.

Đã kiểm trên stack cô lập (chưa có nguồn): target `connect`, `kafka`, `connect-status` UP;
sample thật cho JVM heap/GC, Kafka bytes/messages in, partition size và
`scrape_success=0` khi connector chưa tồn tại; Grafana health OK, dashboard provision đủ
panel. Metric Debezium (`tohaku_cdc_*`), mapping `RowsScanned` và `tohaku_pg_slot_*` cần
connector chạy trên nguồn đã bàn giao, hiện **BLOCKED**.

### Alert rules

`infra/monitoring/prometheus/alerts.yml` (group `tohaku-cdc`), chỉ hiển thị trong
Prometheus/Grafana, chưa route email/chat: `CdcTargetDown` và `CdcStatusUnavailable` (60 giây),
`CdcTaskFailed` (60 giây), `CdcSlotMissing` (chỉ khi Connect đã có connector),
`CdcSourceUnreachable` (`pg_up=0` trong 60 giây), `CdcSlotMetricsAbsent` (thiếu metric slot khi
connector đã cấu hình), `CdcSlotWalLost`
(ngay lập tức), `CdcWalBudgetHigh` (>70% trong 60 giây, cần `lsn_available=1` và budget > 0),
`CdcQueueHigh` (>80% trong 60 giây), `CdcSourceLagHigh` (>30 giây trong 120 giây, chỉ khi
streaming connected, không snapshot và có event). Kiểm ngưỡng offline:

```bash
docker run --rm --entrypoint promtool -v "$PWD/infra/monitoring/prometheus:/rules:ro" \
  prom/prometheus:v3.5.0 test rules /rules/alerts.test.yml
```

CDC-12 (`tests/integration/test_monitoring.py -m runtime`) chạy trên project
`tohaku-cdc-test-*` có profile monitoring: target UP, 10 rule đã nạp, dashboard provision;
dừng `connect-status-exporter` thì `CdcTargetDown` fire và `up` về 0; dừng cả profile thì
Connect vẫn phục vụ. Case task FAILED trên nguồn thật cần handoff (BLOCKED).

## Schema registry (Avro) và DDL ở nguồn

Mọi topic do connector ghi là Avro, schema nằm trong Apicurio Registry (decision 008, spec
`2026-10-21-cdc-avro-registry-design.md`). Registry **nằm trên đường dữ liệu**: registry treo thì
connector đứng mà task vẫn `RUNNING` (xem alert `CdcRegistryUnavailable`,
`CdcConnectorStalledWhileRunning`). Chế độ tương thích toàn cục là `FULL_TRANSITIVE`;
`bootstrap` đặt, `preflight --phase ready` và `register` từ chối nếu khác.

**Ma trận DDL** (đã chạy bằng `tests/integration/test_registry_ddl.py`, Debezium 3.3.2, Apicurio 3.3.3):

| DDL | Kết quả |
|---|---|
| ADD COLUMN nullable; NOT NULL DEFAULT literal; kiểu `jsonb`, `numeric`, enum | Qua |
| ADD COLUMN NOT NULL DEFAULT `now()` | Qua, nhưng default trong schema là epoch (`timestamptz` ra chuỗi `1970-01-01T00:00:00.000000Z`, `timestamp` ra `0`), không phải `now()` |
| DROP COLUMN nullable; DROP COLUMN NOT NULL **có** default | Qua |
| RENAME COLUMN nullable | Qua (registry thấy "bớt một cột, thêm một cột": downstream mất cột cũ mà không báo) |
| DROP COLUMN NOT NULL không default; RENAME NOT NULL không default; đổi kiểu; SET NOT NULL | **Chặn**: task `FAILED`, lỗi `RuleViolation`, không message sai trong topic |

Debezium chỉ phát hiện DDL ở lần DML đầu tiên đổi dữ liệu sau đó (UPDATE không đổi giá trị không phát
event), nên task có thể `FAILED` muộn hơn lúc migration chạy.

### Tên subject trong registry

Mỗi topic bảng (`<prefix>.public.payment_intent`) sinh ba nhóm subject, do hai nơi khác nhau tạo ra:

| Subject | Ai sinh | Chứa gì |
|---|---|---|
| `<topic>-key`, `<topic>-value` | Apicurio converter (tên theo topic) | envelope Debezium, chỉ tham chiếu tới các bản ghi con |
| `<topic>.Value` | Debezium (tên bản ghi Avro) | schema của dòng dữ liệu, nơi cột thật sự nằm |
| `io.debezium.connector.postgresql.Source`, `event.block` | Debezium, dùng chung mọi topic | metadata nguồn và khối giao dịch |

Chế độ `FULL_TRANSITIVE` đặt toàn cục nên áp cho tất cả; schema tham chiếu được kiểm tương thích riêng. Vì vậy runbook phải đổi chế độ cho cả `<topic>.Value` và `<topic>-value`, và nâng cấp Debezium có thể bị chặn nếu envelope thêm trường không có default (AV-13). Iceberg sink sau này phải cấu hình converter khớp quy ước tên này, không giả định mọi subject có dạng `-value`.

### Runbook: DDL bị registry chặn

1. **Đồng hồ.** Slot giữ WAL từ điểm lỗi, giới hạn bởi `max_slot_wal_keep_size` của chủ nguồn
   (simulator: 1GB). Quá giới hạn thì slot mất WAL và phải snapshot lại (CDC-14/CR-05).
   Thời gian còn lại ≈ ngân sách WAL còn lại ÷ tốc độ WAL (đo ở đoạn B1 của chiến dịch).
2. **Chọn cách xử lý**, theo thứ tự ưu tiên:
   - Nguồn điều chỉnh DDL cho tương thích (hai bước: cột sang nullable/thêm default trước, gỡ cột sau).
   - Chấp nhận thay đổi phá vỡ có chủ đích, cần chủ downstream đồng ý và ghi finding:
     đặt `NONE` cho **cả hai** subject `<topic>.Value` và `<topic>-value`
     (`PUT /apis/ccompat/v7/config/<subject>` với `{"compatibility":"NONE"}`), restart connector
     (`POST /connectors/<tên>/restart?includeTasks=true`), chờ task `RUNNING`, rồi gỡ ngoại lệ
     bằng **API gốc** `DELETE /apis/registry/v3/groups/default/artifacts/<subject>/rules/COMPATIBILITY`.
     **Bẫy:** `DELETE /apis/ccompat/v7/config/<subject>` trả 200 nhưng không gỡ gì. Luôn xác nhận
     bằng `GET /apis/ccompat/v7/config/<subject>?defaultToGlobal=true` (phải là `FULL_TRANSITIVE`).
   - Dựng topic mới (đổi `topic.prefix`) rồi snapshot lại; chưa thử, cần quyết định riêng.
3. Sau khi xử lý: task `RUNNING`, độ trễ về bình thường, mode hiệu lực của mọi subject là
   `FULL_TRANSITIVE`, đã ghi finding.

### Registry: cổng, kích thước message

- Registry (Apicurio, có UI web) publish trên `127.0.0.1`: bản chính **18081**, stack test **28081** (`TOHAKU_REGISTRY_PORT`);
  `TOHAKU_REGISTRY_URL` là URL trong network Compose (mặc định `http://registry:8080`). Registry chạy bằng uid chủ file secret
  (`TOHAKU_SECRET_UID`, mặc định 1000).
- Kích thước message Avro: 278 B (`payment_intent`) và 362 B (`payment_attempt`) trên fixture test; 659 B và 1.208 B trên
  đơn simulator (spike), so với khoảng 17 KB của JSON kèm schema. Một tháng dữ liệu simulator ước khoảng 1 GB (chưa đo trên
  chiến dịch thật; đo bằng một tuần trước).

### Backup, registry ngừng và nâng cấp

- **Backup:** `scripts/registry-backup.sh <project>` (pg_dump `registry-db` + file `.meta.json` ghi id lớn nhất
  và số version) ra `.data/cdc/registry-backup/`. Lịch: hằng ngày; ngay trước mỗi migration của nguồn;
  sau mỗi lần có version schema mới. `tohaku-cdc registry-freshness --meta <file>` thoát mã 2 khi registry có
  version mới hơn bản backup (khôi phục từ bản cũ làm message mới nhất không đọc được).
  **Khôi phục:** `scripts/registry-restore.sh <dump> <project>` vào `registry-db` **trống**, giữ nguyên id
  (dựng lại schema bằng tay làm đổi id và biến message cũ thành vô nghĩa).
- **Ràng buộc cho môi trường thật:** `.data/cdc/registry-backup/` cùng máy với registry chỉ dùng ở local; bản backup là chìa khóa đọc toàn bộ Kafka nên phải lưu ở nơi khác máy chạy registry. Một registry cộng một `registry-db` là điểm lỗi duy nhất (HA không phải mục tiêu): hỏng cả máy thì CDC dừng và khôi phục phụ thuộc hoàn toàn vào bản backup.
- **Cảnh báo backup cũ:** exporter đọc metadata của bản backup mới nhất của project (`TOHAKU_REGISTRY_BACKUP_PROJECT`,
  mặc định `tohaku-cdc`) và phơi `tohaku_registry_backup_lag_ids` = id schema mới nhất trong registry trừ `max_id`
  trong metadata. `CdcRegistryBackupStale` (warning) bắn khi giá trị này lớn hơn 0 liên tục 24 giờ. Chưa có backup nào
  thì mọi id đều tính là thiếu. Exporter chỉ báo, không tự backup; xử lý bằng `scripts/registry-backup.sh <project>`.
  Thư mục backup được mount chỉ đọc vào exporter; ở môi trường thật (backup lưu máy khác) cần cách đưa metadata tới exporter.
- **Registry ngừng** (`test-stack.sh registry`, AV-09), đã thấy trên Debezium 3.3.2 / Apicurio 3.3.3:
  - *Treo* (`docker pause`): task vẫn `RUNNING`. Schema đã nằm trong cache của converter nên các thay đổi
    cùng schema vẫn tới Kafka; thay đổi cần schema chưa có trong cache, hoặc sau khi task khởi động lại
    (cache nguội), đứng im cho tới khi registry quay lại. Quay lại thì tự chạy tiếp, không mất, không trùng.
  - *Tắt hẳn* (connection refused): task chuyển `FAILED`; sau khi registry quay lại cần restart task.
  - Cảnh báo: `CdcRegistryUnavailable` (registry không trả lời) và `CdcConnectorStalledWhileRunning`
    (task `RUNNING` nhưng counter event đứng 2 phút; heartbeat khiến connector khỏe luôn có event).
- **Nâng cấp Debezium hoặc Apicurio (AV-13).** Phong bì event (`Source`, `event.block`) có thể thêm trường ở
  phiên bản mới; `FULL_TRANSITIVE` từ chối nếu trường mới không có default và connector `FAILED` ngay khi nâng
  cấp. Trước khi nâng cấp ở môi trường có dữ liệu:
  1. `registry-backup.sh` môi trường đó, rồi `registry-restore.sh` vào project `tohaku-cdc-test-*` mới;
  2. đổi phiên bản trong `infra/services/kafka-connect/Dockerfile` (và checksum) chỉ trên stack test đó;
  3. chạy `test-stack.sh source -k "avro_contract or registry_stack"` và đăng ký connector: schema envelope
     mới phải qua kiểm tương thích với **mọi** version đã đăng ký; nếu bị chặn, xử lý theo runbook DDL trước
     khi nâng cấp thật.
  Chưa thực hiện ở lát này (chưa có phiên bản Debezium/Apicurio kế tiếp để thử).

## Runbook vận hành

1. **Bàn giao nguồn.** Bên nguồn cung cấp external Docker network (`TOHAKU_SOURCE_NETWORK`), DNS
   (`TOHAKU_SOURCE_HOST`, không dùng `localhost` từ container), database, credential admin cho
   bootstrap, và áp `infra/services/postgres/cdc-requirements.conf`. Tạo `.env` từ `.env.example`
   và các secret file trong `.secrets/` (mục "File secret ngoài Git").
2. **Khởi động core:** `docker compose up -d --build`. Khi nối nguồn, thêm
   `-f infra/services/kafka-connect/source-network.compose.yml`.
3. `tohaku-cdc preflight --phase prepare` (admin credential) → `tohaku-cdc bootstrap` →
   `tohaku-cdc preflight --phase ready` (runtime credential) → `tohaku-cdc register` →
   `tohaku-cdc wait-ready --timeout 300`. Chạy trong `cdc-tools` trên cùng network:
   `docker compose -f docker-compose.yml -f infra/services/kafka-connect/source-network.compose.yml run --rm cdc-tools <lệnh>`.
4. **Workload nguồn** (generator của bên nguồn) chỉ bắt đầu sau `wait-ready`.
5. Monitoring: mục "Monitoring". Test: `scripts/test-stack.sh unit|source|recovery|wal-loss`.
   Benchmark: mục "Benchmark".

Tắt rồi bật lại (`docker compose stop`/`down` không `-v`) giữ volume Kafka, offset Connect và
slot nguồn; connector đọc tiếp từ offset đã lưu. Không reset slot/offset để "sửa" lỗi.

## Runbook nâng cấp từ 2 lên 13 bảng OLTP

Khi mở rộng `connectors/column-policy.yaml` từ 2 bảng ban đầu (`payment_intent`,
`payment_attempt`) lên đủ 13 bảng OLTP (spec `2026-12-01-oltp-full-tables-design.md` §5.1),
cần giữ đúng thứ tự triển khai và xử lý rõ phần dữ liệu có sẵn ở 11 bảng mới.

### Thứ tự deploy

1. **Chuẩn bị nguồn (`bootstrap`).** Chạy `tohaku-cdc preflight --phase prepare` rồi
   `tohaku-cdc bootstrap` với admin credential để mở rộng publication từ 2 lên 13 bảng
   (`ALTER PUBLICATION ... ADD TABLE`), đặt `REPLICA IDENTITY FULL` cho toàn bộ 13 bảng và
   cấp quyền `SELECT` cho user CDC. Chạy lại `tohaku-cdc preflight --phase ready`.
2. **Tạo 11 topic Kafka mới.** Chạy `infra/services/kafka/init-topics.sh` (hoặc tạo trước đủ
   topic theo `output_topics(prefix, policy)`) vì broker tắt `auto.create.topics.enable`.
3. **Cập nhật Debezium connector và nạp dữ liệu có sẵn.** Chạy `tohaku-cdc register` và
   `tohaku-cdc wait-ready`. Lưu ý: connector hiện tại **không** bật incremental snapshot
   (`cdc.signal`), nên nếu chỉ `ALTER PUBLICATION ADD TABLE` + `register`, Debezium chỉ
   stream thay đổi mới chứ không tự snapshot các dòng đã tồn tại trong 11 bảng mới. Khi 11
   bảng mới đã có dữ liệu lịch sử trước khi nâng cấp, cần thực hiện **clean re-snapshot**
   (reset connector/slot/offset theo quy trình kiểm soát rồi chạy lại initial snapshot cho cả
   13 bảng); lúc đó các bản ghi `op='r'` lặp lại của 2 bảng cũ được lớp `core.stg_*`
   (`cdc_dedup`) khử trùng an toàn. Kiểm tra khớp nguồn–Kafka bằng `tohaku-cdc reconcile`.
4. **Cập nhật Iceberg Sink.** Triển khai cấu hình 13 route trong
   `pipelines/ingestion/iceberg-sink/connectors/cdc-oltp.json` lên Kafka Connect và kiểm
   tra `iceberg.raw.*` nhận đủ schema mới (không chứa cột `include: false`).
5. **Deploy dbt & Dagster.** Đẩy mã nguồn dbt (`events.*`, `core.stg_*`,
   `recon_capture_event.sql`) và Dagster assets; chạy kiểm tra với `TOHAKU_DBT_THREADS=1`.

### Thứ tự rollback

Rollback **theo chiều ngược lại từ downstream lên upstream** để không làm rơi message:

1. Dừng / lùi phiên bản **Dagster & dbt** về commit trước.
2. Đưa **Iceberg Sink connector** về cấu hình 2 topic cũ (`payment_intent`, `payment_attempt`).
3. Đưa **Debezium connector** về cấu hình 2 bảng cũ qua `PUT /connectors/<tên>/config`.

**Không** thu hẹp `PUBLICATION` hay xoá 11 topic Kafka trong bước rollback khẩn cấp: giữ nguyên
publication và topic giúp tránh mất dữ liệu hoặc làm gãy slot đang stream.

### Đánh đổi production của `REPLICA IDENTITY FULL` trên cả 13 bảng

- **Tăng dung lượng WAL ở nguồn:** Với `REPLICA IDENTITY FULL`, mỗi `UPDATE` và `DELETE` ghi
  toàn bộ ảnh `before` của dòng vào WAL (thay vì chỉ khoá chính). Tác động rõ nhất nằm trên
  hai bảng ghi nhiều là `payment_attempt` và `payment_intent` (và các bảng có cột lớn như
  `refund.refund_error_code` dạng TOAST); cần theo dõi tốc độ WAL và dung lượng giữ trên
  replication slot (`max_slot_wal_keep_size`).
- **Khoá `ACCESS EXCLUSIVE` khi migration:** Lệnh `ALTER TABLE ... REPLICA IDENTITY FULL` cần
  khoá `ACCESS EXCLUSIVE` rất ngắn nhưng sẽ **chờ** mọi transaction đang mở trên bảng (và chặn
  query mới tới sau trong hàng đợi). Ở môi trường production, phải chạy `bootstrap` trong cửa
  sổ ít tải và đặt `SET lock_timeout` ngắn để thất bại nhanh thay vì gây nghẽn toàn bảng.

## Benchmark

`scripts/benchmark.sh` dùng chung guard với `test-stack.sh` (handoff, project `tohaku-cdc-test-*`,
DB `_test`) rồi chạy trong `cdc-tools`:

- `snapshot`: 10.000 cặp intent/attempt commit trước khi đăng ký connector mới; báo rows, bytes,
  thời gian, rows/s. Không tính source lag của snapshot là độ trễ streaming.
- `stream`: 1.000 cặp, các mức 10/100/500 thay đổi/giây (`TOHAKU_BENCH_RATES`), mỗi transaction
  10 update `amount` theo dãy xác định, warmup 30 giây + đo 120 giây, catch-up tối đa 300 giây.
  Báo tốc độ đạt được, expected/received/missing/duplicate, p50/p95 (nearest-rank), byte/event,
  WAL tăng, queue/heap trước-sau.
- `recovery`: mỗi mức chạy riêng 40 giây workload, wrapper dừng `connect` 10 giây giữa chừng và
  đo catch-up. Wrapper chỉ dừng Connect sau khi benchmark ghi marker `measuring` (bắt đầu cửa sổ
  đo); không thấy marker thì thoát mã 3 và không inject lỗi.

Độ trễ = `source.ts_us` (thời điểm commit do Debezium ghi) → lúc consumer nhận, gồm cả thời gian
consumer đọc; không dùng `created_at`/`modified_at`. Giá trị âm là lỗi đồng hồ, được đếm riêng,
không kẹp về 0. Có thêm phép đo phụ commit-return → consumer. Workload là SQL của module
(`tohaku_cdc.benchmark`), không import test hay simulator; dọn dữ liệu theo PK của run.

Evidence thô ở `.data/cdc/benchmarks/<run_id>/` (`result.json`, `summary.md`, `timeline.jsonl`,
`images.txt`). Report tóm tắt sẽ đặt ở `docs/research/` **sau khi đo thật**; hiện **chưa đo**
nên chưa có report số liệu.

## Giới hạn đã biết

- Snapshot lại sau khi slot mất WAL chỉ dựng trạng thái hiện tại, không hồi phục lịch sử thay đổi cũ.
- Cột JSON/BYTEA/free text bị loại theo `connectors/column-policy.yaml`; cột mới trong nguồn không tự
  được xuất, preflight báo schema drift.
- PostgreSQL connector chỉ có một streaming task; scale Kafka/consumer không tăng tốc phía nguồn.
- Identity `(table, PK, LSN)` mới được ghi nhận, **chưa** dùng để dedupe; consumer phải chịu được
  record lặp (at-least-once khi recovery).
- Một máy, một broker, RF 1: không phải cấu hình HA production.
- Connector bật `exactly.once.support=required`. Broker ngừng lâu hơn timeout transaction của producer
  (mặc định 60 giây) có thể làm task FAILED thay vì tự bắt kịp; khi đó operator restart task qua
  `POST /connectors/<name>/tasks/0/restart`, không reset slot/offset. CDC-07 sẽ xác nhận hành vi thật
  trên nguồn bàn giao; nếu task FAILED, kết quả và runbook phải ghi đúng như vậy.
- CDC-14 cần bên nguồn đặt cả `max_slot_wal_keep_size` và `max_wal_size` nhỏ (hoặc chạy CHECKPOINT):
  slot chỉ chuyển `wal_status=lost` tại checkpoint.

## Trạng thái nghiệm thu

Cập nhật 2026-12-23. Đã chạy nghiệm thu thật trên Postgres local `cdc_test` (clone schema Hyperswitch v1 từ `sim_test` trên `tohaku-psp-oltp-1`, stack cô lập `tohaku-cdc-test-sim`). Nghiệm thu trên Postgres nguồn production thực tế sẽ chạy lại khi bàn giao nguồn go-live.

| Case | Nội dung | Test | Trạng thái |
|---|---|---|---|
| CDC-01 | Snapshot dữ liệu có sẵn | `test_snapshot.py::test_initial_snapshot_existing_rows` | PASS (2026-12-23, `cdc_test`) |
| CDC-02 | Insert/update/delete + tombstone | `test_streaming.py` | PASS (2026-12-23, `cdc_test`) |
| CDC-03 | Trùng ID khác merchant | `test_streaming.py` | PASS (2026-12-23, `cdc_test`) |
| CDC-04 | Nhiều update một transaction | `test_streaming.py` | PASS (2026-12-23, `cdc_test`) |
| CDC-05 | Rollback không phát event | `test_streaming.py` | PASS (2026-12-23, `cdc_test`) |
| CDC-06 | Restart worker | `test_recovery.py` (mode `recovery`) | PASS (2026-12-23, `cdc_test`) |
| CDC-07 | Kafka gián đoạn 60 giây | `test_recovery.py` (mode `recovery`) | PASS (2026-12-23, `cdc_test`) |
| CDC-08 | Update trong lúc snapshot | `test_snapshot.py::test_snapshot_concurrent_update` | PASS (2026-12-23, `cdc_test`) |
| CDC-09 | Canary cột bị loại | `test_privacy.py` | PASS (2026-12-23, `cdc_test`) |
| CDC-10 | Null, TOAST, update chỉ cột loại | `test_privacy.py` | PASS (2026-12-23, `cdc_test`) |
| CDC-11 | Chạy lại bootstrap/register | `test_recovery.py`, `test_registration.py`, `test_source_bootstrap.py` | PASS (2026-12-23, `cdc_test`) |
| CDC-12 | Bật/tắt monitoring | `test_monitoring.py -m runtime` + `test_monitoring.py -m source` + promtool | PASS (2026-12-23, `cdc_test`) |
| CDC-13 | Heartbeat khi nguồn idle | `test_streaming.py::test_idle_source_heartbeat` | PASS (2026-12-23, `cdc_test`) |
| CDC-14 | Slot mất WAL | `test_wal_loss.py` (mode `wal-loss`) | FAIL / BLOCKED (cần instance nguồn riêng ép checkpoint trong 120s/256MiB) |
| Benchmark | Snapshot/stream/recovery | `scripts/benchmark.sh`, `test_benchmark_smoke.py` | PASS (2026-12-23, `cdc_test`; `.data/cdc/benchmarks/r46cef1d70561/`) |

S2b (Avro & Schema Registry, 2026-12-23 trên `cdc_test`): `test_avro_contract.py` (3/3), `test_registry_stack.py` (5/5), `test_registry_ddl.py` (14/14), `registry` `restart`/`restore`/`hang` đều **PASS**; riêng kịch bản `stop` (`test_registry_stop_refuses_then_recovers`) **FAIL** (`61 committed changes missing after 300s catch-up`).
