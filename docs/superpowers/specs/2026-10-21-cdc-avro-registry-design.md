# Thiết kế: CDC dùng Avro và Schema Registry

- **Ngày:** 2026-10-21
- **Trạng thái:** đã cài đặt và chạy xanh trên stack test (2026-10-21); bằng chứng ở mục Findings của decision 008 và `.data/cdc/`.
- **Quyết định nền:** `docs/decisions/008-avro-schema-registry-cdc.md`
- **Thay thế một phần:** mục converter của `2026-10-19-cdc-slice-2-design.md`
- **Nguồn thử nghiệm:** `oltp_test` của simulator.

## 1. Mục đích

Debezium hiện ghi JSON kèm schema trong từng message: khoảng 17KB mỗi message, lặp lại cùng một schema hàng triệu lần, và không có ai kiểm tra việc đổi schema có phá downstream hay không. Lát này đổi sang **Avro với schema nằm trong registry** để message nhỏ, kiểu dữ liệu chặt, và đổi schema nguy hiểm bị chặn ngay lúc ghi. Đây cũng là bước chuẩn bị cho Iceberg sink, vốn cần record có kiểu.

**Mục tiêu**

- Mọi topic do connector ghi (bảng, `transaction`, heartbeat) dùng Avro; key cũng Avro.
- Registry chạy bền: khởi động lại không mất schema; có backup và có bài test khôi phục.
- Chế độ tương thích `FULL_TRANSITIVE` là điều kiện để đăng ký connector.
- Các công cụ hiện có (reconcile, benchmark, test) đọc Avro và vẫn cho kết quả đối soát đúng như trước.
- Toàn bộ suite hiện có chạy lại xanh trên Avro.

**Không phải mục tiêu**

- Iceberg sink, dbt, Trino (lát sau).
- Chuyển dữ liệu JSON cũ sang Avro. Lát này dựng lại từ trạng thái sạch trên nguồn thử nghiệm.
- Quy trình chuyển đổi cho môi trường có dữ liệu thật, HA nhiều bản sao của registry, xác thực cho registry.
- Đổi chính sách cột (`column-policy.yaml`) hay ngưỡng cảnh báo.

**Điều làm lát này thất bại dù chạy được:** registry lưu trong bộ nhớ hoặc cùng chỗ với nguồn; chế độ tương thích để mặc định `NONE`; message Avro không đọc lại được sau khi registry khởi động lại; test kiểm quyền riêng tư bị bỏ trống vì schema không còn nằm trong message.

## 2. Kiến trúc

```
PostgreSQL nguồn ─WAL→ Kafka Connect worker ─ Debezium connector
                              │  AvroConverter (key, value)
                              │  tra/đăng ký schema ──HTTP──► registry (Apicurio) ─► registry-db (Postgres)
                              ▼
                           Kafka (topic: 5 byte đầu = byte 0 + id schema, sau đó dữ liệu Avro)
                              ▲
        reconcile / benchmark / test (Python) ── tra schema theo id ──► registry (API tương thích Confluent)
```

Registry **nằm trên đường dữ liệu** của connector với cấu hình này. Đã đo trên stack test (AV-09): registry **treo** (`docker pause`) thì task vẫn `RUNNING`; các thay đổi dùng schema đã nằm trong cache của converter vẫn tới Kafka (100/100), nhưng sau khi task khởi động lại (cache nguội) thay đổi mới đứng im cho tới khi registry quay lại, rồi tự chạy tiếp, không mất, không trùng, đúng thứ tự. Registry **tắt hẳn** (từ chối kết nối) thì task chuyển `FAILED`, và cần restart task sau khi registry quay lại. Hai cảnh báo bắt được kiểu treo: `CdcRegistryUnavailable` và `CdcConnectorStalledWhileRunning` (đã thấy bắn thật sau 7 phút treo). Client Python tra schema theo id và giữ cache, nên phía đọc chỉ cần registry khi gặp id chưa biết.

## 3. Thành phần và cấu hình

**Đã kiểm trong spike (2026-10-21); builder dùng làm điểm xuất phát, không chép mù quáng.**

| Hạng mục | Giá trị |
|---|---|
| Registry image | `apicurio/apicurio-registry:3.3.3`, digest `sha256:c9cae4c90ce46538abf673c68eb591345f23bcc6c2aa6bfd47189adcf609d8f1`, ghim digest như các image khác |
| Converter | `io.apicurio.registry.utils.converter.AvroConverter` |
| Gói converter | `https://repo.maven.apache.org/maven2/io/apicurio/apicurio-registry-distro-connect-converter/3.3.3/apicurio-registry-distro-connect-converter-3.3.3.tar.gz`, sha256 `1c28bb0fc4e737f56bba389a936535565607d89502458d5f28bbe4c02ac4bb3a` (đã đối chiếu với `.sha256` của Maven). **Phải dùng `.tar.gz`**: file `.jar` cùng thư mục chỉ là bản rỗng 2,3KB. Giải nén vào một thư mục con của `plugin.path` (`/opt/kafka/plugins`), theo mẫu `ADD --checksum` của Dockerfile Connect hiện có |
| URL registry cho converter | `http://registry:8080/apis/registry/v3` (tên service trong Compose) |
| URL cho client Python | endpoint tương thích Confluent: `<host>/apis/ccompat/v7` |
| Thuộc tính converter (key và value, đều cần) | `apicurio.registry.url`, `apicurio.registry.auto-register=true`, `apicurio.registry.find-latest=true`, `apicurio.registry.as-confluent=true`, `apicurio.registry.headers.enabled=false`, `apicurio.registry.use-id=contentId` |
| Thuộc tính connector | `schema.name.adjustment.mode=avro`; bỏ `key.converter.schemas.enable` và `value.converter.schemas.enable` |
| Chế độ tương thích | `FULL_TRANSITIVE` qua `PUT /apis/ccompat/v7/config` (`{"compatibility":"FULL_TRANSITIVE"}`) |

**Subject và phạm vi chế độ tương thích.** Quan sát trong spike, mỗi topic bảng sinh ba nhóm subject: `<topic>-key`, `<topic>-value` (envelope Debezium, chỉ tham chiếu tới các bản ghi con) và `<topic>.Value` (schema của dòng dữ liệu, nơi cột thật sự nằm); hai bản ghi dùng chung `io.debezium.connector.postgresql.Source` và `event.block` có subject riêng. Chế độ `FULL_TRANSITIVE` đặt **toàn cục** nên áp cho tất cả các subject trên, kể cả hai subject dùng chung. Tooling không được giả định mọi subject có dạng `<topic>-key`/`<topic>-value`. Ngoại lệ theo subject chỉ làm theo runbook ở mục 5.

`apicurio.registry.auto-register=true` là lựa chọn của POC (decision 008, mục 7), không phải mặc định cho môi trường thật.

Cấu hình converter đặt **trên connector** (`connectors/payments.json`), không đặt làm mặc định của worker. Worker giữ JSON cho các topic nội bộ của Connect (config, offset, status); Kafka Connect dùng JSON cho các topic đó bất kể cấu hình.

**Registry và kho lưu.** Hai service mới trong `docker-compose.yml` gốc: `registry` và `registry-db` (PostgreSQL 17.11 ghim như nguồn, có volume riêng). Apicurio chạy với kiểu lưu SQL trên PostgreSQL; **tên biến cấu hình chính xác chưa kiểm** (hướng dẫn: kiểu lưu `sql`, loại `postgresql`, URL/user/password của datasource) — builder xác minh bằng bài test sống sót qua khởi động lại. Mật khẩu của `registry-db` theo quy ước secret hiện có (`.secrets/`, mode 600), không ghi literal trong Compose. Cổng publish chỉ trên `127.0.0.1`: bản chính 18081, stack test 28081 (biến `TOHAKU_REGISTRY_PORT`). `mem_limit` registry khởi điểm 1g, `registry-db` 256m; chỉnh theo đo.

**Bootstrap và preflight (`tohaku-cdc`).** `bootstrap` đặt chế độ tương thích (idempotent). `preflight` thất bại nếu registry không trả lời hoặc chế độ khác `FULL_TRANSITIVE`. Không đăng ký connector khi preflight đỏ.

**Python.** Thêm `confluent-kafka[avro,schemaregistry]` (giữ ghim phiên bản `2.11.1` nếu phân giải được; ghi nhận nếu không) và cập nhật `uv.lock`. Môi trường hiện tại thiếu `attrs`, `fastavro` và các phụ thuộc registry. Spike chạy với bản phân giải mới nhất, chưa với đúng bản ghim này.

## 4. Công cụ đọc: hành vi cần giữ

- `decode_event` nhận bytes Avro của key/value, tra schema qua registry (có cache), trả `Event` cùng các trường như trước (`key`, `op`, `before`, `after`, `source`, `transaction`). `raw_key`/`raw_value` giữ ý nghĩa "bản đã giải mã để kiểm tra", không còn bọc `{schema, payload}`.
- Tombstone (value `None`) vẫn là tombstone. Message sai định dạng (không có byte 0, id không tồn tại, Avro hỏng) vẫn dẫn tới lỗi `EVENT` công khai không lộ nội dung.
- `reconcile` và `benchmark` đọc topic như cũ; các con số kết quả phải giữ nguyên ngữ nghĩa: rows, ops, duplicate (key, LSN), order violations.
- Giá trị phải khớp kiểu như spike: `amount` là số nguyên minor unit, timestamp là số nguyên micro giây UTC (`time.precision.mode=adaptive`), `decimal.handling.mode=precise`. Quy tắc `normalize_pg_value` của reconcile phải được xác nhận lại với kiểu Avro, đặc biệt số thập phân và JSON.
- `transaction.id` vẫn dạng `<txid>:<lsn>` (đã quan sát trong spike); downstream vẫn nhóm theo phần `txid`.
- Test quyền riêng tư (`tests/integration/test_privacy.py`) hiện đọc schema nhúng trong message để chứng minh cột PII không có trong `before`/`after`. Sau lát này nó phải lấy schema từ registry và kiểm tra **schema đã đăng ký** cũng như nội dung message. Không được bỏ test này.

## 5. Vận hành và an toàn

- **Backup:** script `pg_dump` của `registry-db` ra `.data/cdc/registry-backup/` (gitignored). Lịch: hằng ngày; ngay trước mỗi migration của nguồn; sau mỗi lần có version schema mới. Mỗi bản backup ghi kèm id lớn nhất và số version của registry lúc dump. **Kiểm tra độ mới:** cảnh báo khi registry có id lớn hơn id lớn nhất trong bản backup mới nhất, vì khôi phục từ bản cũ hơn schema hiện hành làm message mới nhất không đọc được. **Khôi phục** vào registry mới phải giữ nguyên id (yêu cầu cứng: dựng lại từ đầu làm đổi id và biến message cũ thành vô nghĩa). Cơ chế export/import của Apicurio có giữ id hay không chưa kiểm; `pg_dump` là đường mặc định.
- **Vị trí backup (ràng buộc cho môi trường thật):** `.data/cdc/registry-backup/` nằm cùng máy với registry là chấp nhận được ở POC. Bản backup là chìa khóa để đọc toàn bộ dữ liệu trong Kafka, nên ở môi trường thật phải lưu ở nơi khác máy chạy registry, có kiểm soát truy cập tương đương secret.
- **Điểm lỗi duy nhất:** một registry và một `registry-db` (HA không phải mục tiêu). Hệ quả: hỏng cả máy thì CDC dừng và việc khôi phục phụ thuộc hoàn toàn vào bản backup; nếu backup cũng mất cùng máy thì mọi message Avro đã ghi không đọc được nữa.
- **Registry ngừng:** xem mục 2 (đứng, không `FAILED`). Phải có cảnh báo bắt được registry không trả lời **và** độ trễ connector tăng khi trạng thái task vẫn `RUNNING`. Quay lại: tự chạy tiếp, không mất hay nhân đôi dữ liệu (đã thấy với kiểu treo).
- **Nâng cấp Debezium hoặc Apicurio:** phong bì event (`Source`, `event.block`) có thể thêm trường ở phiên bản mới; `FULL_TRANSITIVE` sẽ từ chối nếu trường mới không có default, và connector `FAILED` ngay khi nâng cấp. Trước khi nâng cấp ở môi trường nào có dữ liệu: chạy phiên bản mới trên stack test với registry đã khôi phục từ môi trường đó và xác nhận schema mới tương thích với mọi version đã đăng ký; chạy lại AV-01..03.
- **Giám sát:** thêm kiểm tra registry sống (và registry-db) vào Prometheus; cảnh báo khi registry không trả lời. Chi tiết metric do builder chọn theo thứ Apicurio phơi ra. Không đổi ngưỡng cảnh báo hiện có nếu không ghi finding.
- **Dọn dẹp test:** project Compose `tohaku-cdc-test-*`, DB tên kết thúc `_test`, chỉ xóa tài nguyên do mình tạo, như các quy tắc đang có. Không `TRUNCATE` `oltp_test` ngoài lệnh `reset`.
- **Chuyển đổi:** không có migration dữ liệu. Với nguồn thử nghiệm: dựng lại stack/topic từ trạng thái sạch (đường `reset` hiện có hoặc volume Kafka mới), đăng ký connector Avro, snapshot lại. JSON và Avro không được lẫn trong cùng một topic.

### DDL ở nguồn và runbook khi bị registry chặn

Kết quả thử trong spike (Debezium 3.3.2, Apicurio 3.3.3, `FULL_TRANSITIVE`; mỗi ca một bảng và một connector; kích hoạt bằng UPDATE đổi dữ liệu đầu tiên sau DDL. Bảng thử: `id text PK`, `keep text NOT NULL` không default, `opt text`, `nn text NOT NULL DEFAULT 'd'`). Chưa thử cột enum, `jsonb`, `numeric`.

| DDL | Kết quả | Ghi chú |
|---|---|---|
| `ADD COLUMN` nullable | Qua | default null |
| `ADD COLUMN … NOT NULL DEFAULT <literal>` (text, boolean) | Qua | Debezium đưa default vào schema |
| `ADD COLUMN … NOT NULL DEFAULT now()` | Qua | default trong schema là `0` (epoch), không phải default thật: reader cũ đọc ra 1970-01-01 |
| `DROP COLUMN` nullable | Qua | |
| `DROP COLUMN` NOT NULL **có** default | Qua | |
| `DROP COLUMN` NOT NULL **không** default | **Chặn** | task `FAILED` |
| `RENAME COLUMN` nullable | Qua | registry thấy "bớt một cột, thêm một cột": downstream mất dữ liệu cột cũ mà không báo |
| `RENAME COLUMN` NOT NULL không default | **Chặn** | |
| Đổi kiểu cột | **Chặn** | |
| `SET NOT NULL` trên cột nullable | **Chặn** | |

Hai hệ quả: kiểm tra của registry chỉ ở mức cú pháp schema nên **vừa chặn nhầm vừa bỏ sót** (rename nullable qua mà vẫn phá downstream); và Debezium chỉ phát hiện DDL ở DML đầu tiên sau đó (UPDATE không đổi giá trị không phát event), nên pipeline có thể dừng muộn hơn lúc migration chạy.

**Runbook khi DDL bị chặn** (task `FAILED`, lỗi `RuleViolation`):

1. **Đồng hồ.** Slot giữ WAL từ điểm lỗi, giới hạn bởi `max_slot_wal_keep_size` do chủ nguồn đặt (simulator: 1GB). Thời gian còn lại ≈ ngân sách WAL còn lại ÷ tốc độ WAL; tốc độ này đo ở đoạn B1 của chiến dịch (plan `cdc-real-source`). Vượt ngân sách thì slot mất WAL và phải snapshot lại (ca CDC-14/CR-05).
2. **Chọn cách xử lý**, theo thứ tự ưu tiên:
   - Nguồn điều chỉnh DDL cho tương thích (ví dụ chuyển cột sang nullable hoặc thêm default trước, gỡ cột sau: hai bước). Ưu tiên nhất; migration phải được báo trước và thử trên stack test.
   - Chấp nhận thay đổi phá vỡ có chủ đích: đặt `NONE` tạm cho **cả hai** subject (`<topic>.Value` và `<topic>-value`) bằng `PUT /apis/ccompat/v7/config/<subject>`, khởi động lại connector (đã thử: task `RUNNING`, version mới được đăng ký), rồi **gỡ ngoại lệ bằng API gốc** `DELETE /apis/registry/v3/groups/default/artifacts/<subject>/rules/COMPATIBILITY`. **Cái bẫy:** `DELETE /apis/ccompat/v7/config/<subject>` trả 200 nhưng không gỡ gì, subject ở lại `NONE`. Luôn xác nhận bằng `GET …/config/<subject>?defaultToGlobal=true`. Bước này phá hợp đồng với downstream: cần chủ downstream đồng ý và ghi finding.
   - Dựng topic mới (đổi tiền tố) và snapshot lại, cho thay đổi lớn. Chưa thử; cần quyết định riêng.
3. **Sau khi xử lý:** task `RUNNING`, độ trễ về bình thường, chế độ hiệu lực của mọi subject là `FULL_TRANSITIVE`, đã ghi finding.

## 6. Kiểm thử và nghiệm thu

Mỗi dòng cần một test (unit hoặc integration), thấy đỏ trước khi xanh.

| ID | Điều phải chứng minh |
|---|---|
| AV-01 | Image Connect nạp được converter; `GET /connector-plugins?connectorsOnly=false` liệt kê `AvroConverter` |
| AV-02 | Snapshot và streaming ghi Avro; mọi topic bảng và `transaction` đọc lại được; số dòng và số op khớp nguồn |
| AV-03 | `reconcile` trên Avro cho 0 missing, 0 extra, 0 mismatched với cùng dữ liệu simulator như trước |
| AV-04 | Registry khởi động lại: schema còn, message cũ đọc được |
| AV-05 | Sao lưu rồi khôi phục vào registry mới: id giữ nguyên; **mọi id schema xuất hiện trong mọi topic CDC đều có trong registry đã khôi phục** (quét toàn bộ topic, không chỉ nhóm message của test); đối soát vẫn đúng. Kiểm tra độ mới bắt được bản backup cũ hơn version schema hiện hành |
| AV-06 | Từng dòng của bảng DDL (mục 5) cho đúng kết quả đã ghi (Qua/Chặn); với ca Qua: connector chạy tiếp, version mới xuất hiện |
| AV-07 | Với mỗi ca bị chặn: task `FAILED`, không message sai trong topic, cảnh báo bắt được; runbook mục 5 đưa pipeline về `RUNNING` và gỡ ngoại lệ (chế độ hiệu lực của cả hai subject là `FULL_TRANSITIVE`, kiểm bằng API gốc, không chỉ bằng API Confluent) |
| AV-08 | Preflight đỏ khi chế độ tương thích khác `FULL_TRANSITIVE` hoặc registry không trả lời |
| AV-09 | Registry treo và registry tắt hẳn trong lúc streaming, kể cả khi task khởi động lại lúc đó: ghi nhận hành vi (với kiểu treo đã thấy pipeline đứng, task vẫn `RUNNING`); có cảnh báo; khi quay lại tự chạy tiếp, không mất hay nhân đôi dữ liệu |
| AV-10 | Test quyền riêng tư: cột PII vắng mặt trong schema đã đăng ký và trong message |
| AV-11 | Message sai định dạng (không byte 0, id lạ, Avro hỏng) cho lỗi công khai, không lộ nội dung; tombstone vẫn đúng |
| AV-12 | Toàn bộ suite CDC hiện có (unit, source, recovery, benchmark) chạy xanh trên Avro; ghi lại kích thước message trung bình theo bảng |
| AV-13 | Nâng cấp phiên bản Debezium trên stack test với registry khôi phục từ môi trường nguồn: schema envelope mới được kiểm tương thích với mọi version đã đăng ký trước khi nâng cấp thật |

## 7. Phạm vi file (dự kiến)

Sửa: `infra/services/kafka-connect/Dockerfile`; `docker-compose.yml`; `pipelines/ingestion/debezium/connectors/payments.json`; `src/tohaku_cdc/{events,reconcile,benchmark,bootstrap,cli,settings}.py` (theo nhu cầu); `pyproject.toml`, `uv.lock`; `infra/monitoring/prometheus` (cảnh báo registry); các test dùng `schemas.enable`, `raw_value["schema"]` hoặc fixture JSON (`test_connector.py`, `test_events.py`, `test_benchmark.py`, `test_test_safety.py`, `test_privacy.py`, `test_streaming.py`); README của module và hạ tầng. Thêm: service `registry`/`registry-db`, script backup/restore, test mới theo bảng trên.

## 8. Giao cho builder

- Tên biến cấu hình Apicurio cho kho lưu Postgres, cách đưa mật khẩu vào mà không ghi literal.
- Biến môi trường chứa URL registry cho `cdc-tools` và cách đưa vào `Settings` (như `TOHAKU_CONNECT_URL`).
- Fixture Avro cho unit test (registry giả hoặc đăng ký thật trên stack test).
- Số liệu giám sát registry và dạng cảnh báo.
- Cách kiểm chế độ tương thích trong preflight, thông điệp lỗi công khai.
- Kích thước bộ nhớ các container sau khi đo.

## 9. Rủi ro và điều chưa kiểm

- **Chưa kiểm:** Iceberg sink đọc Avro (kể cả `DebeziumTransform`, đang thử nghiệm); export/import gốc của Apicurio có giữ id hay không (đường dùng là `pg_dump`, đã kiểm id giữ nguyên); kích thước message trên dữ liệu simulator đầy đủ (số trong tài liệu đo trên fixture test và trên một lượt spike).
- **Đã kiểm khi cài đặt:** Apicurio lưu trên Postgres, sống sót qua khởi động lại và khôi phục từ backup; registry tắt hẳn; cột enum/`jsonb`/`numeric` trong ma trận DDL; tombstone với key Avro; Connect khởi động lại và broker ngừng (suite `recovery` xanh); `confluent-kafka==2.11.1` với extras phân giải được.
- **Tài liệu Debezium về Avro có chỗ không nhất quán** (đường dẫn `v2`/`v3`, giá trị `use-id`, tên thuộc tính điều chỉnh tên). Cấu hình ở mục 3 là thứ đã chạy được trong spike với đúng phiên bản ghim, nhưng đổi phiên bản Debezium hoặc Apicurio phải chạy lại AV-01..AV-03.
- **Phụ thuộc mới ở đường nóng:** registry treo làm pipeline đứng mà không báo `FAILED` (đã thấy trong spike); WAL dồn trong slot trong lúc đó. Cần cảnh báo riêng (mục 5) và nằm trong danh sách rủi ro của chủ nguồn.
- **DDL phá hợp đồng nhưng vẫn qua** (rename cột nullable) hoặc **bị chặn dù hợp lệ** (drop cột NOT NULL không default): chặn của registry không thay được việc phối hợp migration với chủ nguồn.
- **Default trong schema có thể sai** với default dạng biểu thức (`now()` thành `0`).
- **Mất registry mà không có backup = mất khả năng đọc toàn bộ Kafka.** Rủi ro lớn nhất; xử lý bằng AV-05.

## 10. Ảnh hưởng tới plan `2026-10-20-cdc-real-source`

Task 1–6 đã xong trên JSON. Sau lát này cần chạy lại các suite trên Avro (AV-12). Task 7 (chiến dịch dữ liệu) làm **sau** lát này, trên định dạng cuối. Ước lượng chưa đo: trung bình khoảng 0,9KB mỗi event, một tháng (khoảng 850 nghìn event) cỡ 1GB thay vì 16GB, nên có thể chạy dữ liệu một tháng thay vì một tuần; cần đo bằng một tuần trước rồi mới quyết.
