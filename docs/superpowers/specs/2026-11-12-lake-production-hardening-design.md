# Thiết kế: gia cố lát lake (raw → events → core) theo chuẩn production

- **Ngày:** 2026-11-12
- **Trạng thái:** bản nháp, chờ người yêu cầu duyệt.
- **Nền:** lát lake theo `2026-11-07-bronze-raw-redesign-design.md` (branch `refactor/raw-events-core`). Spec đó và spec `2026-11-06-bronze-iceberg-ingest-design.md` **không bị sửa**; spec này thêm yêu cầu lên trên. Chỗ nào spec này nói khác thì spec này thắng, và được liệt kê ở §2.
- **Nguồn:** đợt rà soát 2026-11-12 theo mục "Chuẩn production" của `AGENTS.md`, chia 3 mảng (hạ tầng/sink, dbt, Dagster/monitoring/CI). Mỗi phát hiện dưới đây đã được đối chiếu với code; dòng code ghi theo commit `e2873ad`.
- **Quy ước nhãn:** **[chốt]** = người yêu cầu đã nói rõ. **[phán đoán]** = người viết spec chọn, có thể đổi. **[chưa kiểm]** = chưa có bằng chứng, builder phải kiểm trước khi dựa vào.

## 1. Mục đích

Lát lake chạy đúng trên đường thuận và không âm thầm mất dữ liệu, nhưng chưa đạt chuẩn production ở bốn chỗ: (1) có đường làm hỏng watermark của dbt mà chỉ phát hiện sau khi hỏng; (2) Dagster có thể đứng yên vĩnh viễn mà không ai được báo; (3) dữ liệu "vĩnh viễn" chỉ có một bản, và nhiều thiết lập ghi "POC" mà không nói môi trường thật phải làm gì; (4) nguồn đổi schema hoặc gửi bản ghi hỏng thì xử lý bằng tay hoặc không phát hiện.

Thứ tự làm **[chốt]** (người yêu cầu, 2026-11-12): A → B → C → D → E, đúng thứ tự các phần dưới đây.

**Mục tiêu**

- Không còn trạng thái nào cần `dbt run --full-refresh` bằng tay chỉ vì bảng ít giao dịch hoặc dbt dừng dưới 30 ngày (trần ở §3.1).
- Mọi kiểu "đứng yên" (run kẹt, job fail, check đỏ, sink dừng) đều thành alert trong Prometheus trong vòng 30 phút.
- Mỗi thiết lập chỉ dành cho local đều ghi rõ: là gì, vì sao, môi trường thật phải làm gì.
- Nguồn đổi schema thì bị phát hiện trước khi dữ liệu sai đi vào `events`; bản ghi hỏng bị bỏ qua thì vẫn còn bản sao để xử lý lại.
- Các khẳng định về tính đúng (IC) được chạy tự động ít nhất mỗi đêm.

**Không phải mục tiêu**

- Triển khai HA, xác thực (OIDC/OpenFGA), TLS, secret manager, nhiều node RustFS, Kafka RF 3. Hạ tầng production quyết định sau (`AGENTS.md`, "Giai đoạn hiện tại"); spec này chỉ **ghi yêu cầu** cho chúng (§5.2) và làm những gì không phụ thuộc vào lựa chọn hạ tầng.
- Silver đầy đủ, xử lý xoá ở `core`, đổi `core.stg_` từ view sang bảng (ghi ngưỡng ở §5.2, làm ở lát silver).
- Thêm bảng nguồn ngoài `payment_intent`, `payment_attempt`.

**Điều làm thiết kế này thất bại dù chạy được:** alert mới không bắn trong tình huống thật (chỉ bắn trong test); giữ snapshot lâu hơn làm bảng `raw` phình metadata không kiểm soát; check schema báo đỏ giả liên tục khiến người vận hành tắt nó; job CI đêm đỏ thường xuyên vì lý do ngoài code (flaky) nên bị bỏ qua.

## 2. Thay đổi so với spec 2026-11-07

| Mục spec 2026-11-07 | Thay đổi |
|---|---|
| §6 bảo trì: expire `raw` và `events` cố định 7 ngày | `raw` dùng ngưỡng thích ứng theo watermark (§3.1) |
| §6 check chạy trong `lake_dbt_job` | Check chạy ở job riêng có lịch riêng (§4.4) |
| §6 Dagster chạy `dagster dev`, SQLite | Tách webserver/daemon/code location, storage Postgres (§4.1) |
| §15 rủi ro chấp nhận "watermark hết hạn thì full-refresh" | Bỏ rủi ro này: không còn đường nào làm watermark hết hạn (§3.1) |
| Spec 2026-11-06 §5 sink: `previous-versions-max=20` | Đổi theo §5.1 |

## 3. Phần A: watermark và snapshot của dbt

### 3.1 Expire `raw` không bao giờ xoá snapshot watermark

Hiện tại `maintenance.py:84-93,123-138` expire mọi snapshot cũ hơn 7 ngày. Watermark của `events.<bảng>` là `raw_snapshot_id` của dòng mới nhất đã nạp; snapshot `replace` do `optimize` tạo không mang dữ liệu nên không đẩy watermark lên. Bảng `raw` không có commit dữ liệu trên 7 ngày (bảng ít giao dịch, CDC dừng) hoặc dbt dừng trên 7 ngày thì snapshot watermark bị xoá và mọi lần chạy sau fail.

Thiết kế **[phán đoán]**: trước khi expire bảng `raw.<bảng>`, job bảo trì đọc `raw_committed_at` của watermark trong `events.<bảng>` và dùng ngưỡng

```
retention_hours = min(720, max(168, ceil(now - watermark_committed_at) + 1))   # giờ
```

Trần 720 giờ (30 ngày) **[phán đoán]**: dbt dừng quá 30 ngày thì snapshot watermark bị xoá như cũ và phải full-refresh. Trước đó `LakeDbtStale` (30 phút) và `LakeRawRetentionExtended` (24 giờ) đã báo từ lâu. Trần này giữ metadata của `raw` có giới hạn (tối đa khoảng 8.600 snapshot ở 288 commit/ngày).

Như vậy snapshot watermark luôn trẻ hơn ngưỡng nên không bị xoá; khi dbt bắt kịp, ngưỡng tự về 7 ngày. `events` chưa có dòng nào (bảng mới) thì dùng 168 giờ. Không đọc được watermark (Trino lỗi) thì **bỏ qua expire bảng đó** và báo lỗi bảng đó (fail-closed), không dùng mặc định.

`events.<bảng>` giữ ngưỡng 7 ngày: dbt không đọc snapshot của `events`. `remove_orphan_files` giữ 7 ngày (ngưỡng là tuổi file, không liên quan watermark).

Ngưỡng thực tế được ghi vào log run và phơi ra metric (§4.5) để thấy khi nào `raw` đang giữ snapshot lâu hơn bình thường.

**[chưa kiểm]** `table_changes` của Trino 484 đi qua được dãy snapshot có xen snapshot `replace` (từ `optimize`) và trả đúng các dòng `insert` mới, không trả lại dòng đã compact. IC-09 hiện chạy optimize rồi expire nhưng chưa kiểm kịch bản "optimize, không có dữ liệu mới nhiều ngày, rồi có dữ liệu mới". Builder chạy kịch bản này đầu tiên (IC-24, §8); nếu `table_changes` sai thì dừng phần A, báo người yêu cầu trước khi chọn hướng khác, và làm tiếp B → E trong lúc chờ (các phần đó không phụ thuộc A) **[phán đoán]**.

Check `events_watermark_valid` giữ nguyên (lưới an toàn). Test `test_ic20_watermark_check_goes_red_before_expiry_breaks_dbt` đổi tên và kỳ vọng: expire bằng job bảo trì **không** làm check đỏ; chỉ expire thủ công với ngưỡng cố định mới làm đỏ.

### 3.2 Lần nạp đầu và full-refresh ghim snapshot

`events_load.sql:23-26` đọc snapshot mới nhất bằng một query rồi đọc `raw` hiện tại bằng query khác. Sink commit chen vào giữa thì các dòng mới hơn `end_id` bị nạp với nhãn `end_id`, lần sau nạp lại, `events` có bản trùng ngoài ý muốn (`core` khử được, nhưng phá khẳng định số đếm của IC-08, IC-19).

Thiết kế: nhánh `start is none` đọc `raw` qua `from_sql = <raw_relation> FOR VERSION AS OF <end_id>`. Test tích hợp IC-25 (§8): commit thêm dữ liệu vào `raw` giữa bước đọc `newest` và bước insert (hook test, builder chọn cách), rồi kiểm số dòng `events` bằng số dòng `raw` sau lần chạy kế tiếp.

## 4. Phần B: Dagster chạy được lâu dài và báo khi hỏng

### 4.1 Triển khai và storage

`Dockerfile` hiện chạy `dagster dev` với SQLite trong volume (`dagster.yaml:1-2`). Đổi **[phán đoán]**:

- Thêm service `dagster-db` (Postgres, cùng ảnh và cách ghim digest với `lakekeeper-db`, mật khẩu qua file trong `.secrets/`, `mem_limit` có ghi căn cứ).
- `dagster.yaml` dùng `storage.postgres` cho run, event log, schedule.
- Tách 3 service cùng ảnh: `dagster-code` (gRPC code location), `dagster-webserver`, `dagster-daemon`. Bỏ `dagster dev`.
- Volume `dagster-home` cũ không migrate: chưa chạy production, lịch sử run không cần giữ.

### 4.2 Run không kẹt vĩnh viễn

- `run_monitoring` bật trong `dagster.yaml`: `start_timeout_seconds: 180`, `cancel_timeout_seconds: 180`, `poll_interval_seconds: 60`. Run launcher mặc định không hỗ trợ resume nên run mất worker bị đánh FAILURE và giải phóng tag/pool.
- Tag `dagster/max_runtime`: `lake_dbt_job` 1800 giây, `maintenance` 10800 giây **[phán đoán]**.
- Trino: mỗi câu lệnh có giới hạn thời gian qua session property `query_max_run_time` (dbt: đặt trong profile; `trino.py`: tham số, mặc định 30 phút, bảo trì 2 giờ) **[phán đoán]**. Client có `request_timeout`.
- Ghi Iceberg là atomic, nên một run dbt bị huỷ giữa chừng hoặc đã ghi xong hoặc chưa ghi gì; lần chạy sau đúng. Không retry `lake_dbt_job` (tick sau là retry). `maintenance` có `dagster/max_retries: 2`.

### 4.3 Bảo trì không bỏ dở khi xung đột với dbt hoặc sink

- Bảo trì **không** dùng chung pool với dbt **[phán đoán]**: bảo trì có thể chạy hàng giờ, chung pool sẽ chặn dbt và làm `LakeDbtStale` bắn mỗi đêm. Chạy song song là đúng về dữ liệu: Iceberg commit lạc quan, câu lệnh thua xung đột thì lỗi và được chạy lại; dbt đọc khoảng snapshot cố định, `expire` không xoá watermark (§3.1) và không xoá snapshot hiện tại.
- Mỗi bảng, mỗi bước (`optimize`, `expire`, `remove_orphan_files`) bọc riêng: một bước lỗi thì ghi lỗi, chạy tiếp các bảng khác, cuối op raise nếu có lỗi (run FAILURE, retry theo §4.2).
- Xung đột commit với sink hoặc dbt là lỗi bình thường của Iceberg: retry của run xử lý (dbt thì tick sau); không thêm khoá.

### 4.4 Check chạy độc lập với dbt

Thêm job `lake_checks_job` chỉ gồm 7 asset check, lịch mỗi 10 phút lệch 5 phút với dbt, không dùng pool. Check vẫn chạy khi dbt fail, đó là lúc `raw_to_events_lag`, `sink_lag`, `events_watermark_valid` cần nhất. Builder quyết định có giữ check trong `lake_dbt_job` hay không.

### 4.4b dbt chạy khi `raw` có dữ liệu mới, không theo giờ

**[chốt]** (người yêu cầu, 2026-11-12): kích hoạt dbt theo dữ liệu, đúng mô hình asset của Dagster.

- `raw/<bảng>` là *observable source asset*: hàm observe đọc `snapshot_id` mới nhất có `operation <> 'replace'` trong `raw.<bảng>$snapshots` và trả `DataVersion(str(snapshot_id))`. Snapshot của `optimize` không đổi data version, nên compaction không kích hoạt dbt.
- Job `raw_observe_job` chạy observe mỗi phút (schedule) **[phán đoán]**.
- `lake_dbt` có `AutomationCondition.eager()`; sensor automation mặc định của Dagster bật. Bỏ `lake_dbt_schedule`. Chặn chạy chồng giữ nguyên (tag và pool); `eager()` vốn không phát run khi đang có run.
- `lake_dbt_job` vẫn còn để chạy tay.
- Alert `LakeDbtStale` đổi nghĩa: `raw` có dữ liệu mới (data version đổi) mà `events` chưa được materialize thành công sau đó quá 30 phút. Exporter tính `last_success` của dbt theo lần materialize thành công gần nhất của asset `events/<bảng>`, không theo tên job (run do automation không mang tên `lake_dbt_job`), và phơi `tohaku_lake_raw_pending_since_timestamp_seconds{table}`: thời điểm `raw` lần đầu có data version mới (khác `none`) sau lần nạp đó; không có gì chờ thì không phơi (xem §11).

### 4.5 Báo động cho phía Dagster

Monitoring hiện chỉ có Prometheus (không có Alertmanager, không có kênh thông báo), nên mọi thứ phải thành metric. Thêm exporter **[phán đoán]** theo mẫu `connect-status-exporter`: lệnh `metrics` trong package `tohaku_lake`, đọc Dagster qua GraphQL của webserver, phơi:

- `tohaku_lake_job_last_success_timestamp_seconds{job}`
- `tohaku_lake_job_last_run_failed{job}` (1 nếu run kết thúc gần nhất là FAILURE; run do người huỷ (CANCELED) không tính, run bị `run_monitoring` hoặc `max_runtime` đánh FAILURE thì tính)
- `tohaku_lake_check_failed{check, table, severity}` (theo lần đánh giá gần nhất; exporter không giữ trạng thái, điều kiện "liên tục" do `for:` của Prometheus)
- `tohaku_lake_raw_expire_retention_hours{table}` (ngưỡng thực tế ở §3.1, ghi từ op bảo trì qua metadata của run)
- `tohaku_lake_exporter_up` (đọc được Dagster hay không)

Alert mới trong `alerts.yml`, có test trong `alerts.test.yml`:

| Alert | Điều kiện | Mức |
|---|---|---|
| `LakeDbtStale` | dữ liệu mới của `raw` chờ nạp quá 30 phút (`tohaku_lake_raw_pending_since_timestamp_seconds`, §4.4b) | critical |
| `LakeMaintenanceStale` | không có `maintenance` thành công trong 26 giờ | warning |
| `LakeCheckFailed` | check severity ERROR đỏ liên tục 15 phút | critical |
| `LakeRawRetentionExtended` | ngưỡng §3.1 trên 168 giờ liên tục 24 giờ | warning |
| `LakeDagsterExporterDown` | exporter không đọc được Dagster 10 phút | warning |

Ngưỡng **[phán đoán]**, builder chỉnh nếu test cho thấy bắn giả. Không có kênh gửi thông báo vẫn là nợ, ghi ở §5.2.

## 5. Phần C: hạ tầng và yêu cầu môi trường thật

### 5.1 Sửa ngay (không phụ thuộc lựa chọn hạ tầng)

1. **Giữ metadata đủ cho khôi phục.** `cdc-oltp.json:36-37` giữ 20 phiên bản metadata (khoảng 100 phút với commit 5 phút), ngắn hơn khoảng cách giữa hai bản backup catalog. Đổi `previous-versions-max` thành 2016 (7 ngày × 288 commit/ngày) **[phán đoán]**, giữ `delete-after-commit`. Bảng đã tạo: builder áp bằng `ALTER TABLE ... SET PROPERTIES` hoặc runbook dựng lại; ghi cách đã chọn.
2. **Backup và khôi phục `lakekeeper-db`** theo mẫu `registry-backup.sh`: `infra/services/lakekeeper/scripts/backup.sh` (pg_dump định dạng custom + `.meta.json` ghi thời điểm và số bảng), `restore.sh` vào DB mới. Exporter (§4.5 hoặc exporter lake hiện có, builder chọn) phơi tuổi bản backup mới nhất; alert `LakeCatalogBackupStale` khi trên 26 giờ. Test khôi phục (IC-26, §8): backup, tạo thêm commit, khôi phục, Trino đọc được bảng ở trạng thái lúc backup.
3. **Giới hạn file đọc được qua Connect:** `worker.properties` thêm `config.providers.file.param.allowed.paths=/run/secrets` (Kafka 4.1.1 hỗ trợ). Test: đăng ký connector tham chiếu file ngoài `/run/secrets` thì bị từ chối.
4. **Endpoint qua cấu hình:** `render.sh` nhận URL registry, catalog, S3 endpoint qua biến môi trường (mặc định giá trị local hiện tại), có chỗ cho credential OAuth của REST catalog. Go-live chỉ đổi biến, không sửa template.
5. **`replay.sh` an toàn:**
   - `trap` khi lỗi sau `PUT /stop`: thử `PUT /resume` và in rõ trạng thái.
   - Đọc offset hiện tại của connector (`GET /connectors/<tên>/offsets`, chính là offset đã commit của consumer group sink); offset đích lớn hơn offset hiện tại + 1 thì từ chối, trừ khi có `--force`.
   - Trước khi bỏ qua, chép bản ghi ở offset hỏng (bytes nguyên văn, key, header, topic/partition/offset) vào `.data/lake/quarantine/<topic>/<partition>-<offset>.*` **[phán đoán: thư mục local; môi trường thật là bucket riêng, ghi ở §5.2]**. Chép không được thì không bỏ qua.

### 5.2 Ghi yêu cầu cho môi trường thật

Thêm mục "Yêu cầu môi trường thật" vào `infra/README.md`, mỗi dòng gồm: thiết lập local hiện tại, vì sao, môi trường thật phải làm gì, ai/lát nào làm. Tối thiểu gồm:

- RustFS một node, chạy root, không versioning: cần nhiều node hoặc S3 có replication, versioning/object lock cho prefix `raw`, chạy non-root.
- Một bộ khoá root RustFS cho mọi service: tách principal (sink chỉ ghi prefix lake, Trino chỉ đọc `raw`, Lakekeeper khoá riêng).
- Lakekeeper, Trino, Connect REST không xác thực; Lakekeeper `delete-profile: hard`: OIDC + phân quyền, `raw` không drop được bởi dbt/Dagster.
- Kafka 1 partition, RF 1, retention 7 ngày, PLAINTEXT; `init-topics.sh` từ chối topology khác: RF 3, min ISR 2, TLS, số partition theo tải; tham số hoá `init-topics.sh`.
- Sink `tasks.max=1`: cần test nhiều task trước khi tăng.
- Secret qua `env_file` thấy được trong `docker inspect`: secret manager.
- Backup catalog và quarantine lưu cùng máy: phải lưu ngoài máy.
- Giới hạn bộ nhớ (Trino heap 1536M, RustFS/Lakekeeper 512m, ...): ghi căn cứ hiện tại và cách tính lại theo tải.
- Không có Alertmanager: cần kênh thông báo.
- `core.stg_` là view quét toàn bộ lịch sử: ngưỡng chuyển sang bảng tăng dần (đề xuất: khi `events.<bảng>` vượt 50 triệu dòng hoặc query `stg_` quá 30 giây, **[phán đoán]**).
- Tính toán quy mô: số dòng/giây giả định, số file/ngày/bảng với commit 5 phút, kích thước sau `optimize`.
- Checksum plugin Confluent Hub tự lấy từ file tải về (trust-on-first-use).

README chính và README các module đổi chữ "POC" thành mô tả trạng thái theo `AGENTS.md`.

## 6. Phần D: hợp đồng dữ liệu với nguồn

### 6.1 Phát hiện nguồn đổi schema

Type map (`type_maps/*.yml`) hiện chỉ được so với file `.avsc` đã commit. Thêm asset check `raw_schema_matches_type_map` (mỗi bảng), chạy trong `lake_checks_job` và như bước đầu của `lake_dbt_job`:

- Đọc kiểu struct `after` (và `before`) của `raw.<bảng>` qua Trino.
- Cột trong type map **mất** khỏi `raw` hoặc **đổi kiểu** so với kiểu nguồn ghi trong type map: ERROR, và `lake_dbt_job` không chạy dbt (fail run, không nạp dữ liệu sai).
- Cột mới ở `raw` chưa có trong type map và chưa nằm trong danh sách bỏ qua có chủ đích: WARN (không chặn; cột mới mặc định không đi vào `events` là hành vi đúng cho PII).
- Kiểu cột trong `events.<bảng>` khác `target_type` của type map: ERROR.

Danh sách bỏ qua có chủ đích là một mục mới trong file type map (`ignored_columns` kèm lý do), để WARN không thành nhiễu thường trực. Test `.avsc` hiện có kiểm cả mục này (mọi cột của `.avsc` hoặc nằm trong map, hoặc nằm trong `ignored_columns`).

Khi ERROR: `LakeCheckFailed` và sau 30 phút `LakeDbtStale` bắn mức critical, đó là chủ đích (dữ liệu ngừng vào `events` cho tới khi có người xem). Cách gỡ duy nhất: sửa type map (cột mới, kiểu mới, hoặc đưa vào `ignored_columns`) qua PR rồi deploy; không có cờ bỏ qua check **[phán đoán]**. README dbt ghi runbook này.

### 6.2 Cột TOAST

`__debezium_unavailable_value` chưa được xử lý ở đâu. Hiện chưa có cột nào trong type map có thể bị TOAST, nên rủi ro mới tiềm ẩn. Thiết kế **[phán đoán]**: `gen-type-map.py` từ chối thêm cột có kiểu nguồn có thể bị TOAST (text/varchar không giới hạn, json/jsonb, bytea, mảng) trừ khi cột đó khai báo cách xử lý; cách xử lý thật (mang giá trị từ phiên bản trước) làm khi cột đầu tiên như vậy được cần, ở lát silver. Flatten thêm guard: gặp đúng chuỗi placeholder ở một cột thì fail run với tên cột, không ghi placeholder vào `events`. Có unit test cho cả hai.

### 6.3 Bản ghi hỏng

Giữ `errors.tolerance=none`: sink dừng là đúng cho dữ liệu sổ cái. Quy trình xử lý là `replay.sh` đã gia cố ở §5.1 mục 5 (chép vào quarantine trước khi bỏ qua). Alert `LakeSinkTaskNotRunning` giữ 5 phút. README sink ghi quy trình xử lý lại bản ghi trong quarantine.

## 7. Phần E: CI chạy test tích hợp

Thêm workflow `lake-integration.yml`: chạy hằng đêm và chạy tay (`workflow_dispatch`); dựng profile `lake` bằng compose, chạy `test_sink.py`, `test_dbt_events.py`, `test_fixture_registry.py`, `test_dagster_lake.py` (có `TOHAKU_ALLOW_DISRUPTIVE_TESTS=1`, runner là máy riêng của job), thu log các container khi fail.

Runner: GitHub mặc định cho repo private (2 vCPU, khoảng 7 GB RAM). Tổng `mem_limit` hiện tại của các service cần cho test là khoảng 10 GB, nhưng đó là mức trần cho máy dev chạy lâu dài, không phải mức dùng thật; dữ liệu test chỉ vài trăm đến vài nghìn dòng. **[chốt]** (2026-11-12): CI dùng file override riêng `ci.compose.yml`, chỉ dành cho CI:

- Hạ heap và `mem_limit` của các tiến trình lớn (Kafka, Connect, Trino, Dagster) về khoảng 512 MB đến 1 GB mỗi cái **[phán đoán: con số cụ thể builder chỉnh theo đo đạc]**; Trino giảm `query.max-memory` tương ứng.
- Đầu file ghi rõ: chỉ dùng cho CI với dữ liệu test nhỏ; cấu hình local và production không đổi; không dùng file này để đo hiệu năng.
- Lần chạy đầu đo RAM dùng thật của từng container (`docker stats` trong job, đẩy vào log của job) và ghi kết quả vào `infra/README.md`.
- Nếu với override vẫn không vừa runner (OOM hoặc test chậm tới mức timeout) thì builder dừng phần E và hỏi người yêu cầu về runner; không cắt bớt test để cho vừa.

Test phụ thuộc thời gian sửa trong phần này: `test_dagster_lake.py:412-421` (fail khi chạy vắt nửa đêm UTC) và các `sleep` cố định đổi thành chờ theo điều kiện có timeout.

## 8. Test mới và test đổi

| ID | Nội dung | Phần |
|---|---|---|
| IC-24 | `raw` có dữ liệu, optimize, expire bằng job bảo trì, không dữ liệu mới, rồi có dữ liệu mới: dbt nạp tăng dần đúng, không cần full-refresh, ngưỡng expire được nới | A |
| IC-25 | Commit chen giữa lần nạp đầu: `events` không có bản trùng ngoài ý muốn | A |
| IC-20 (đổi) | Job bảo trì không làm `events_watermark_valid` đỏ; expire thủ công ngưỡng cố định thì đỏ | A |
| IC-27 | Run dbt bị kill giữa chừng: run thành FAILURE trong thời gian `run_monitoring`, tick sau chạy | B |
| IC-28 | Một bảng lỗi trong bảo trì không chặn bảng khác; run FAILURE | B |
| IC-29 | dbt fail, `lake_checks_job` vẫn chạy và check phản ánh đúng | B |
| alerts.test | Mỗi alert mới có ca bắn và ca không bắn | B, C |
| IC-26 | Backup/khôi phục `lakekeeper-db` | C |
| IC-30 | `allowed.paths` từ chối file ngoài `/run/secrets` | C |
| IC-22 (đổi) | `replay.sh` chép bản ghi hỏng vào quarantine; từ chối offset nhảy tới khi thiếu `--force` | C, D |
| IC-31 | Nguồn đổi kiểu / xoá cột / thêm cột: ERROR / ERROR / WARN, dbt không chạy khi ERROR | D |
| unit | ngưỡng §3.1, guard TOAST, `render.sh` endpoint, exporter | A–D |

Số IC cụ thể builder có thể đổi cho khớp đánh số hiện có.

## 9. Việc cho builder tự quyết

- Cách chia commit, tên module/hàm, cấu trúc exporter.
- Exporter mới riêng hay mở rộng `connect-status-exporter-lake` cho tuổi backup catalog.
- Có giữ check trong `lake_dbt_job` ngoài `lake_checks_job` hay không.
- Cách tạo commit chen giữa cho IC-25.
- Áp `previous-versions-max` cho bảng cũ bằng `ALTER` hay dựng lại. Chưa có môi trường production nào giữ bảng, nên đây chỉ là bước trên stack local; lịch sử metadata đã mất trên stack local được chấp nhận.

## 10. Rủi ro

- §3.1 phụ thuộc hành vi `table_changes` qua snapshot `replace` (**[chưa kiểm]**, IC-24 làm trước).
- Giữ snapshot lâu hơn khi dbt dừng làm `raw` giữ thêm file cũ; `LakeRawRetentionExtended` báo khi kéo dài.
- Exporter đọc GraphQL của Dagster phụ thuộc phiên bản Dagster; ghim phiên bản và có test.
- CI đêm có thể không vừa runner kể cả với override (§7); heap nhỏ có thể làm lộ lỗi chỉ có ở CI, cần phân biệt với lỗi thật trước khi sửa.
- Thêm 4 container (Postgres, 3 service Dagster) và một exporter làm stack local nặng hơn; ghi tổng bộ nhớ mới vào `infra/README.md`.

## 11. Findings khi xây (2026-11-12)

**Kết quả test.** Chạy đủ 4 file tích hợp với `ci.compose.yml` trên máy dev: 37 test, khoảng 47 phút. 3 test đầu fail vì Connect chưa nạp xong plugin khi chạy (container không có healthcheck), chạy lại sau khi Connect sẵn sàng thì pass; workflow CI có thêm bước chờ. Unit 193 pass, `ruff`, `dbt parse`, promtool (25+ rule) xanh. Workflow `lake-integration.yml` chưa chạy trên GitHub (cần push lên `customer`).

**IC mới:** IC-24 (nạp tăng dần qua snapshot `replace`) pass, nên §3.1 không phải đổi hướng. IC-25, IC-26 (khôi phục catalog), IC-30 (`allowed.paths`), IC-31 (đổi schema nguồn), IC-32 (data version của `raw`), test placeholder TOAST pass. IC-20 đổi tên và kỳ vọng như §3.1; IC-29 gộp vào IC-20; IC-22 kiểm thêm quarantine và từ chối nhảy offset.

**Lệch so với chữ spec (đều đã ghi trong ledger thực thi):**

- §3.2: thêm tham số `as_of_snapshot` cho `cdc_flatten` thay vì đi qua `from_sql` (nhánh `from_sql` luôn kèm lọc `_change_type` của `table_changes`).
- §4.1: `dagster.yaml` ghi `scheme: postgresql+psycopg2` (SQLAlchemy 2.1 mặc định psycopg 3, `dagster-postgres` cài psycopg2).
- §4.2: không có test tích hợp IC-27. Run worker của code server không có health check, `max_runtime` chỉ được kiểm mỗi 60 giây, nên không dựng được run treo ổn định trong test. Phủ bằng unit test cấu hình và tag, và alert `LakeDbtStale`.
- §4.4b: sensor automation có trạng thái mặc định theo `TOHAKU_DAGSTER_SCHEDULES` như các lịch. Theo dõi `raw` mỗi phút bằng `raw_observe_job`.
- §4.5: exporter đọc `DagsterInstance` trong tiến trình (cùng Postgres) thay vì GraphQL. `last_run_failed` chỉ cho `maintenance`, `lake_checks_job`, `raw_observe_job`; run dbt do automation không có tên job, nên dbt được theo dõi qua `LakeDbtStale` (so thời điểm `raw` đổi data version với lần materialize `events` thành công gần nhất).
- §5.1 mục 1: thuộc tính `previous-versions-max` chỉ áp khi sink tạo bảng; bảng cũ trên stack local được dựng lại (README sink).
- §5.1 mục 2: IC-26 kiểm DB khôi phục (`metadata_location` lúc backup, file còn trên RustFS) thay vì dựng Lakekeeper thứ hai; Lakekeeper lưu metadata bảng trong Postgres.
- §5.1 mục 3: Kafka không báo lỗi khi đọc file ngoài `allowed.paths`; giá trị giữ nguyên chuỗi `${file:...}`. IC-30 kiểm qua một thuộc tính số: worker trả 400 với chuỗi chưa resolve.
- §5.1 mục 5: `replay.sh` chép **mọi** offset bị bỏ (không chỉ offset hỏng) và đòi `--force` khi bỏ quá 1 bản ghi. Chờ STOPPED chỉ xét trạng thái connector vì Connect còn liệt kê task FAILED ngay sau stop.
- §6.1: "cột bị xoá ở nguồn" được so với schema mới nhất trên registry (subject `<topic>.Value`), không với bảng `raw` (sink không bao giờ xoá cột). Registry không đọc được thì check lỗi và dbt bị chặn (fail closed).
- §6.2: các cột `VARCHAR` không độ dài đang có (`payment_intent.tax_status`, `payment_attempt.payment_method`, `payment_attempt.preprocessing_step_id`) được khai báo `toast: fail` trong `column_handling.yml`. Cú pháp `fail()` đã kiểm trên Trino 484.
- §7: hai `sleep` cố định trong IC-07 giữ nguyên (có chủ đích); các chỗ khác đã là vòng chờ có deadline. Bảng `README.md` "1. POC" giữ nguyên vì thuộc branch `docs/agents-production-stance`.

**Đo RAM với override CI:** tổng các đỉnh khoảng 4,7 GB (bảng ở `infra/README.md`), Trino và RustFS chạm trần do tính cả page cache, không OOM.

**Sau review toàn branch.** Reviewer không thấy lỗi Critical. Ba lỗi Important cùng nằm ở `LakeDbtStale` và đã sửa: (1) bắn trên stack mới vì data version `none` được coi là dữ liệu; (2) bắn trong một lần nạp bình thường sau quãng `raw` im lặng quá 30 phút, vì rule đo tuổi lần nạp chứ không đo thời gian dữ liệu chờ; (3) sai khi `raw` im lặng quá khoảng 16 giờ (cửa sổ quét 1000 observation). Thay metric "lần đổi gần nhất" bằng `tohaku_lake_raw_pending_since_timestamp_seconds` và một rule duy nhất `time() - min(...) > 1800`. Lần nạp cũ hơn cửa sổ quét được so với version cũ nhất trong cửa sổ; dữ liệu chờ lâu hơn nữa do check `raw_to_events_lag` bắt.

