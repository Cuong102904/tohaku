# Thiết kế lát 2 — CDC hai bảng và monitoring tùy chọn

- **Ngày:** 2026-10-19
- **Trạng thái:** Người dùng yêu cầu chuyển sang writing-plans ngày 2026-10-20; implementation plan vẫn cần review trước khi triển khai code
- **Branch thiết kế:** `feat/cdc-slice-2`
- **Cập nhật phạm vi:** Người dùng xác nhận PostgreSQL/schema và bộ sinh dữ liệu đã được người khác triển khai trên máy khác; code chưa push về repo.
- **Cập nhật giám sát 2026-10-28 (đã duyệt, xem `docs/decisions/009` và `010`):** metric slot lấy từ collector `replication_slot` có sẵn của `postgres_exporter`; trạng thái connector/task lấy từ JMX của Connect. Không viết exporter hay query tùy chỉnh. Ảnh hưởng §9.
- **Môi trường test đã chốt ngày 2026-10-20:** PostgreSQL, Kafka và Connect chạy cùng một máy. Chọn PostgreSQL 17.11 làm phiên bản mục tiêu theo plan nguồn và release chính thức; đối chiếu phiên bản thực tế khi bàn giao, không tự nâng cấp nguồn đang có dữ liệu.
- **Đọc trước:** `docs/03-data-sources.md`, `docs/04-oltp-schema-reference.md`, `docs/05-fake-data-rules.md`, decisions `006`, `007`, spec và plan simulator lát 1.

## 1. Mục tiêu và phạm vi đã thống nhất

Dựng Kafka và Kafka Connect/Debezium bằng Compose, kết nối PostgreSQL đã có để capture `public.payment_intent` và `public.payment_attempt`. Người phát triển có thể xem event, kiểm tra lịch sử thay đổi, khởi động lại mà tiếp tục đọc, và bật monitoring để quan sát nguồn/connector/broker. Nguồn có thể được nối qua endpoint mạng hoặc tích hợp cùng môi trường local sau khi code nguồn được push; không mặc định đang có quyền truy cập máy nguồn.

Phạm vi đã chốt trong hội thoại: hai bảng; monitoring tùy chọn; một repo; `pipelines/` chứa logic, `infra/` chứa cấu hình hạ tầng; môi trường Python và test theo từng module. Các lựa chọn chi tiết về dữ liệu, vận hành và ngưỡng trong bản này là thiết kế đề xuất để duyệt.

Đầu ra nghiệm thu dừng ở Kafka. Phạm vi thực hiện là nối nguồn đã có → Debezium/Kafka CDC → monitoring tùy chọn → benchmark. PostgreSQL deployment, schema/migrations và bộ sinh dữ liệu do bên làm nguồn sở hữu; không triển khai lại hoặc dựng bản thay thế trong branch này. Đợt này không triển khai Iceberg, RustFS, Lakekeeper, dbt, Dagster, ingestion CSV, simulator live/checkpoint, Kubernetes hoặc production HA. Không tạo trước folder cho các thành phần đó.

## 2. Nguồn đã có và hợp đồng bàn giao

Checkout dùng để viết spec dựa trên `origin/main` tại `acfed11`, chưa có code nguồn và Compose. Theo xác nhận của người dùng, PostgreSQL/schema và bộ sinh dữ liệu đã được người khác làm trên máy khác, chỉ chưa push. Việc chưa có code trong checkout không phải căn cứ để giao lại phần nguồn cho branch CDC. Trạng thái chạy và tương thích thực tế được xác nhận khi tích hợp.

Điều kiện để chạy nghiệm thu CDC:

- Bên nguồn cung cấp hostname/port/database truy cập được từ container Connect/exporter, phiên bản PostgreSQL, schema/PK thực tế và phương thức cấp credential qua kênh ngoài Git. `localhost` trong container không được coi là địa chỉ máy nguồn.
- Schema kỳ vọng là Hyperswitch v1 tại commit `1592793d526a62dc08e70f4480ea16eed1728301`; preflight đối chiếu hai bảng với docs/04 và schema bàn giao. Nếu lệch, báo khác biệt để phối hợp; không tự áp migrations lên nguồn.
- Bên nguồn cung cấp cấu hình logical replication và quyền cần thiết ở §5, hoặc phối hợp áp SQL bootstrap CDC do branch này cung cấp. Các thay đổi server cần restart do bên vận hành nguồn thực hiện.
- Khi code nguồn được push, tích hợp với deployment thực tế của nó. Tên service `oltp`, Compose project `tohaku-psp` và cổng `55432` trong plan lát 1 là thông tin tham chiếu, không hardcode làm điều kiện kết nối từ xa. Không tạo service/volume PostgreSQL thứ hai hoặc ghi đè deployment nguồn.
- Bên nguồn cung cấp database/schema test riêng hoặc instance test dùng được cho fault injection. Fixture CDC chỉ thêm dữ liệu giả nhỏ qua SQL trên schema test đã bàn giao, không tạo schema nghiệp vụ/migrations/generator riêng. Không import `simulator/`, không đọc `.data/answers/`.
- Để benchmark streaming, thống nhất cách yêu cầu generator hiện có tạo thêm thay đổi và các mức tải; workload SQL xác định của bộ test CDC chỉ phục vụ kiểm thử/đo kỹ thuật, không thay thế generator nghiệp vụ.

Có thể chuẩn bị cấu hình connector, Kafka/Connect, monitoring, tooling và test trước khi code nguồn được push. Chỉ thực hiện và công bố kết quả integration/benchmark khi có endpoint, credential và môi trường test đáp ứng hợp đồng trên. Nếu chưa có, ghi rõ phần chưa chạy; không dựng nguồn thay thế để coi là đã nghiệm thu. Không cần có code simulator trong checkout để kết nối CDC với một nguồn đã chạy và truy cập được.

## 3. Ranh giới và bố cục

Áp dụng decision `007`. Các đường dẫn dưới đây là file dự kiến khi triển khai, không phải scaffold tạo cùng spec.

```text
docker-compose.yml              # Service Kafka/Connect, monitoring; ghép với nguồn khi bàn giao
.env.example
pipelines/
  README.md
  ingestion/debezium/
    README.md
    pyproject.toml
    uv.lock
    .python-version
    connectors/                 # Template, chính sách capture/cột
    postgres/                   # SQL role/grant, publication, heartbeat
    scripts/                    # Preflight, bootstrap, register, status
    tests/
      conftest.py
      fixtures/
      unit/
      integration/
infra/
  README.md
  services/
    postgres/                   # Yêu cầu/patch cấu hình CDC cho nguồn đã có, không dựng DB
    kafka/                      # Broker và quy định topic local
    kafka-connect/              # Worker, plugin, JVM/JMX exporter
  monitoring/
    prometheus/                 # Scrape config và alert rules
    grafana/                    # Datasource/dashboard provisioning
```

Python project CDC dùng Python 3.12, uv và pytest. Chỉ khai báo dependency cần cho quản trị/kiểm tra PostgreSQL, Connect REST và Kafka; nhóm test tách khỏi dependency runtime. Ghim phiên bản và commit lockfile khi triển khai. Không có `pyproject.toml` ở gốc repo hay gốc `pipelines/`.

Unit test kiểm tra logic tooling; integration test kiểm tra dịch vụ thật. Không tạo test chỉ lặp lại literal trong cấu hình. Code/comment/docstring dùng tiếng Anh; tài liệu dùng tiếng Việt.

## 4. Thành phần runtime

| Thành phần | Trách nhiệm |
|---|---|
| PostgreSQL nguồn đã có | Do bên nguồn quản lý; lưu dữ liệu và WAL; kết nối bằng endpoint cấu hình |
| `kafka` | Một broker KRaft local, lưu event và các topic nội bộ Connect |
| `connect` | Một worker chạy distributed mode, cài Debezium PostgreSQL connector và JMX exporter |
| Tooling CDC | Bootstrap quyền/publication, render/validate/đăng ký connector, báo trạng thái |
| Profile `monitoring` | Prometheus, Grafana, PostgreSQL exporter; JMX exporter chạy cùng JVM Kafka/Connect |

Debezium không có kho lưu event bền vững riêng. Buffer nằm trong bộ nhớ; source offsets/config/status được Connect lưu vào Kafka. Branch này quản lý named volume Kafka và volume Prometheus/Grafana khi bật profile. Storage, backup và vòng đời PostgreSQL thuộc bên nguồn.

Ghim image/plugin ở implementation plan sau khi đối chiếu tương thích với phiên bản PostgreSQL thực tế được bàn giao và metrics. Không dùng tag `latest`. Branch CDC không nâng cấp hoặc đổi image PostgreSQL nguồn; nếu không tương thích, nêu rõ để phối hợp lựa chọn connector hoặc thay đổi bên nguồn.

## 5. PostgreSQL và quyền

Các mục sau là điều kiện CDC trên nguồn đã có. Branch này cung cấp yêu cầu cấu hình, SQL bootstrap và preflight; không triển khai PostgreSQL/schema hay tự restart database. Người vận hành nguồn áp thay đổi server; SQL bootstrap chạy bằng credential được cấp cho đúng môi trường. Thiếu cấu hình/quyền thì preflight báo rõ để bổ sung.

- Bật `wal_level=logical`. Cấp đủ `max_replication_slots` và `max_wal_senders` cho slot của CDC cùng phần dự phòng; giá trị cụ thể được ghi trong plan dựa trên topology một connector.
- User runtime CDC riêng, không superuser; có LOGIN, REPLICATION, CONNECT, USAGE schema và SELECT hai bảng để snapshot. Cấp SELECT/INSERT/UPDATE trên heartbeat table cho truy vấn heartbeat và capture. Credential bootstrap quản trị tách khỏi credential connector.
- Bootstrap bằng role có quyền quản trị để tạo publication rõ danh sách, grant và đặt `REPLICA IDENTITY FULL` cho hai bảng. Connector dùng publication có sẵn, không tự publish mọi bảng.
- Slot `tohaku_payments_cdc`, publication `tohaku_payments_pub`, connector `tohaku-payments-cdc`; mỗi môi trường/test có tên riêng. Bootstrap tạo logical slot `pgoutput` nếu chưa có; nếu đã có thì kiểm tra đúng database/plugin và không có consumer khác chiếm dụng. Connector dùng slot này, `slot.drop.on.stop=false`. Thực hiện bootstrap sát lúc đăng ký connector để tránh giữ WAL quá lâu trước khi bắt đầu đọc.
- `FULL` bảo đảm before image và các giá trị TOAST cần thiết theo `006`; đo chi phí WAL của lựa chọn này. Loại cột ở Debezium không loại dữ liệu tương ứng khỏi WAL của PostgreSQL.
- Heartbeat table `cdc.heartbeat` chỉ có khóa số và timestamp kỹ thuật, ngoài schema nghiệp vụ; publication, table include và column include bao gồm heartbeat để LSN tiến triển. Topic heartbeat/transaction/control tách khỏi hai topic nghiệp vụ. Không sửa schema hai bảng nguồn.
- `max_slot_wal_keep_size` phải có giới hạn hữu hạn. Chọn ngân sách theo tốc độ sinh WAL đo được × khoảng gián đoạn muốn chịu được, có headroom đĩa. Đây là giới hạn bảo vệ nguồn; vượt giới hạn có thể khiến slot không đọc tiếp được.

## 6. Hợp đồng event

### 6.1 Topic, key, format

| Bảng | Topic local | Key |
|---|---|---|
| `public.payment_intent` | `tohaku.oltp.public.payment_intent` | `(payment_id, merchant_id)` |
| `public.payment_attempt` | `tohaku.oltp.public.payment_attempt` | `(attempt_id, merchant_id)` |

Chọn `topic.prefix=tohaku.oltp`. JSON converter cho key/value, bật schema (`schemas.enable=true`) để người mới đọc được và giữ thông tin kiểu. Chưa thêm Schema Registry. Giữ envelope Debezium; không unwrap hay khử trùng ở source connector.

Giữ `before`, `after`, `op`, metadata `source` (schema/table/LSN/transaction/timestamp/snapshot) và timestamp xử lý. Bật transaction metadata; consumer/test phải phân biệt event nghiệp vụ với transaction/heartbeat. Giữ tombstone sau delete và xử lý riêng giá trị Kafka null.

Số tiền BIGINT giữ nguyên minor unit, không đổi sang float. TIMESTAMP nguồn giữ độ chính xác microsecond và quy ước UTC trong docs/04. Enum giữ nhãn nguồn. Null là giá trị thật; không thay bằng giá trị trước.

Mỗi topic nghiệp vụ local ban đầu có một partition, replication factor 1, retention 7 ngày, `cleanup.policy=delete` để giữ lịch sử trong cửa sổ retention. Cấu hình này phục vụ local, không chịu được mất broker/disk. Không bật compaction cho topic lịch sử nghiệp vụ. Internal topics Connect dùng compaction, config topic một partition; replication factor 1 cho topology local.

Không hứa thứ tự toàn cục giữa hai topic. Trong mỗi topic giữ thứ tự theo partition/key. Không tăng partition của topic đang chạy như một thao tác tuning tùy tiện vì có thể đổi phân bố key.

### 6.2 Chính sách cột của lát này

Mọi dòng và mọi thay đổi đã commit của hai bảng đều thuộc phạm vi capture, kể cả khi chỉ cột bị loại thay đổi. Không lọc giao dịch theo nghiệp vụ. `skip.messages.without.change=false`.

Đề xuất chính sách bảo thủ cho lát đầu: giữ các cột scalar không nhạy cảm theo docs/04; loại mọi cột BYTEA, JSON/JSONB (kể cả mảng JSON), cùng các cột scalar dưới đây. Dùng manifest rõ tên cho schema đã ghim, sinh `column.include.list` từ manifest; không tự xuất cột mới chưa được review.

| Bảng | Cột scalar loại thêm |
|---|---|
| `payment_intent` | `description`, `return_url`, `extended_return_url`, `statement_descriptor_name`, `statement_descriptor_suffix`, `client_secret`, `merchant_order_reference_id`, `created_by` |
| `payment_attempt` | `error_message`, `error_reason`, `unified_message`, `issuer_error_message`, `cancellation_reason`, `payment_token`, `encoded_data`, `connector_transaction_data`, `processor_transaction_data`, `created_by`, `payment_account_reference` |

Lý do: các trường mô tả tự do/payload/URL/token có thể chứa thông tin cá nhân hoặc bí mật; hash và mã hóa không tự biến dữ liệu thành an toàn để xuất. Key gồm ID giả lập đã quy định, không chứa tên/email/số thẻ. Kiểm tra cả key/value và log tooling; không log credential hoặc toàn bộ record lỗi.

Hệ quả cần người dùng review: `payment_method_data` bị loại cả cột trong lát này; chưa có BIN/issuer từ JSON trong Kafka. `error_code`, `unified_code`, `card_network` và các chiều scalar khác vẫn được giữ. Các KPI cần JSON/thông báo lỗi chưa được nghiệm thu ở lát CDC. Khi cần các chiều đó, bổ sung chính sách trích xuất/sanitization trước Kafka trong một thay đổi riêng; không coi chỉ loại `BYTEA` là đủ.

Đây là cách cụ thể hóa nhóm cột có nguy cơ nhạy cảm trong docs/03, đồng thời thu hẹp payload cho lát 2. Manifest phải liệt kê đủ mọi cột của hai bảng với quyết định giữ/loại và lý do; có test đối chiếu schema nguồn. Không suy ra an toàn cho dữ liệu thật chỉ từ việc fixture giả lập pass.

### 6.3 Event lặp và nhận dạng

Giữ toàn bộ event, chấp nhận delivery lặp khi recovery; delivery là at-least-once và Bronze phải khử trùng, kể cả READ trùng khi snapshot bị ngắt chạy lại. Exactly-once của Connect không được bật (decision `011`).

Consumer kiểm tra ghi lại `(topic, partition, offset)` để nhận dạng bản ghi Kafka. Tọa độ này không phải khóa khử trùng source event qua replay. Không giả định LSN đơn lẻ là ID duy nhất của mọi event, đặc biệt snapshot hoặc nhiều thay đổi trong transaction.

Phải kiểm tra nhiều update cùng key trong một transaction, giữ transaction ordering metadata và báo cáo tính duy nhất của `(table, PK, LSN)`. Lát này chưa thực hiện MERGE/khử trùng của `006`. Nếu bằng chứng không thỏa giả định khóa của `006`, phải ghi quyết định thay thế trước khi triển khai Bronze, không âm thầm bỏ event ở CDC.

## 7. Snapshot và trình tự chạy

Chọn `snapshot.mode=initial`, `plugin.name=pgoutput`, một source task. Khởi đầu với batch/queue mặc định của phiên bản được ghim; ghi giá trị hiệu lực trong README. Không tăng `tasks.max` để kỳ vọng PostgreSQL connector chạy nhiều streaming task.

**Luồng lấy trạng thái có sẵn:** nhận endpoint nguồn đã có → preflight → bootstrap CDC → khởi động Kafka/Connect → validate/register connector → đợi snapshot hoàn tất → kiểm tra READ event (`op=r`) của dữ liệu nguồn → phối hợp tạo thay đổi mới và kiểm tra streaming. Bộ test snapshot dùng fixture trong database test đã bàn giao, được ghi trước khi bật connector test.

**Luồng demo cần lịch sử mới đầy đủ:** trên nguồn đã có, bật CDC và đợi streaming sẵn sàng → bên nguồn chạy generator hiện có tạo các lần đổi trạng thái mới → xem đủ chuỗi event. Snapshot không dựng lại các trạng thái đã bị ghi đè trước lúc bật capture. Không reset nguồn để cố lấy lại lịch sử; muốn replay demo thì phối hợp bên nguồn trên môi trường riêng.

Restart thông thường dùng offset/slot đã lưu, không xóa chúng để ép snapshot. Initial snapshot bị gián đoạn được xử lý theo hành vi phiên bản đã pin và có test. Snapshot lại không được mô tả là phục hồi toàn bộ lịch sử đã mất.

Incremental snapshot cho thêm bảng là hướng mở rộng; không dựng signaling API hay mở rộng sang 13 bảng trong đợt này. Tài liệu giải thích cơ chế và ranh giới, không tạo chức năng chưa cần.

## 8. Tooling và vận hành

Các thao tác phải có giao diện CLI/script được mô tả trong README và plan:

1. **Preflight:** kiểm tra endpoint, phiên bản, schema/PK, quyền, cấu hình WAL, cấu hình topic và biến bắt buộc; lỗi trả exit code khác 0, không lộ secret.
2. **Bootstrap:** SQL được chạy lại an toàn trên nguồn đã có; không truncate/drop schema, không xóa slot; phát hiện cấu hình hiện tại không tương thích và báo lỗi rõ.
3. **Register/update:** render template, gọi Connect validate, tạo mới hoặc cập nhật bằng REST; không delete/recreate connector trong luồng thường. Từ chối đổi connector identity, slot, topic prefix hoặc database qua thao tác update thông thường; các đổi đó cần migration riêng.
4. **Status:** phân biệt worker sẵn sàng, connector/task RUNNING, snapshot đang chạy và streaming đã bắt kịp. Có timeout hữu hạn; không chỉ đợi port mở.
5. **Stop/start:** chỉ quản lý dịch vụ thuộc branch CDC, giữ Kafka volume và offsets; không dừng/reset PostgreSQL nguồn. Không tự chạy `down -v`.

Secret lấy từ file local ngoài Git, mount chỉ đọc và tham chiếu qua Kafka Connect ConfigProvider; template commit không chứa password thực. `.env.example` chỉ ghi biến mẫu không có credential dùng thật. API/UI local bind loopback khi publish ra host. Không thêm production ACL/TLS/secret manager trong lát local này.

Khi Kafka không sẵn sàng, chấp nhận backpressure và theo dõi WAL. Event processing lỗi dùng `fail`; không dùng `warn/skip` để giữ luồng xanh. Khi slot mất WAL cần thiết, không tự reset hoặc giả vờ đã thu đủ lịch sử gián đoạn: Debezium không tạo lại slot và không snapshot, nhưng cũng không tự dừng (thử lại 900 lần x 2 s, task vẫn `RUNNING`). Phát hiện bằng cảnh báo `CdcSlotWalLost` và `wait-ready` quá hạn; người vận hành dừng connector và lập kế hoạch tái tạo baseline. Chưa có watchdog tự dừng (decision `011`).

## 9. Monitoring tùy chọn

Profile `monitoring` bật Prometheus, Grafana và PostgreSQL exporter. Core CDC chạy được khi profile tắt. Grafana datasource/dashboard được provision từ Git. Prometheus đọc exporter; không yêu cầu người dùng cấu hình dashboard bằng tay.

| Nhóm | Cần nhìn thấy |
|---|---|
| Snapshot | Đang chạy/hoàn tất, số dòng/bảng đã quét, thời gian đã chạy |
| Debezium | Connected, source lag, event rate, queue usage |
| Connect/JVM | Task failure, worker health, heap và GC |
| PostgreSQL | Slot active, WAL status, dung lượng WAL còn an toàn (`safe_wal_size`), tiến độ confirmed_flush_lsn, connection |
| Kafka | Broker health, bytes/records, storage sử dụng khi metric sẵn có |

Trạng thái connector/task lấy từ chính JMX của Kafka Connect (`kafka.connect:type=connector-metrics` và `connector-task-metrics`, thuộc tính `status`) qua JMX exporter đã chạy trong worker; không viết exporter riêng gọi REST. Chuỗi trạng thái được đưa vào label, giá trị cố định 1. Worker chết thì mất scrape (`up=0`); connector hoặc task không còn series trạng thái thì phải cảnh báo, không giữ giá trị xanh cũ. Lệnh `status` và `wait-ready` của tooling vẫn dùng Connect REST. Metrics hiệu năng lấy qua JMX. Prometheus scrape health không thay thế connector/task health: phải có series trạng thái.

Ngưỡng local khởi đầu: target scrape down hoặc connector FAILED liên tục 60 giây; WAL còn an toàn (`safe_wal_size`) dưới 30% ngân sách slot trong 60 giây (tương đương WAL retained trên 70%); queue trên 80% trong 60 giây. Source lag trên 30 giây trong 2 phút chỉ đánh giá ở streaming có tải, không áp vào initial snapshot. Slot mất WAL báo ngay khi metric phát hiện. Đây là ngưỡng vận hành POC có thể cấu hình, không phải SLA production.

Metric slot lấy từ collector `replication_slot` có sẵn của `postgres_exporter` bản đã ghim (bật mặc định, nhãn `slot_name`); không viết query tùy chỉnh vì `--extend.query-path` đã deprecated upstream. Collector không có `restart_lsn`, nên không có "WAL retained" trực tiếp; dùng `wal_status` và `safe_wal_size_bytes` (PostgreSQL 13+). Plan phải nêu mapping metric → panel/rule và kiểm tra trên PostgreSQL thực tế rằng các metric này xuất hiện đúng. Alert rules được hiển thị trong Prometheus/Grafana; chưa cấu hình gửi email/chat.

Đợt này quan sát service/JVM/database. CPU/RAM/container disk của toàn host cần exporter host/container và thuộc mở rộng sau; không tuyên bố dashboard hiện tại theo dõi đầy đủ mọi hạ tầng.

Kafka consumer lag của Iceberg sink chưa có vì chưa triển khai sink. Source lag của Debezium không phải độ trễ dữ liệu đến Iceberg.

## 10. Test và bằng chứng nghiệm thu

Integration test dùng database có tên kết thúc `_test` và schema thật được bên nguồn bàn giao, connector/slot/publication/topic prefix riêng và Compose project riêng cho Kafka/Connect test. Fixture từ chối thao tác phá hủy nếu không đúng namespace test. Các thao tác ngắt Kafka/Connect chạy trên stack test, không ảnh hưởng stack demo. Cleanup chỉ xóa tài nguyên test đã tạo, không drop database hoặc schema nghiệp vụ. Case cần thay đổi cấu hình PostgreSQL cấp server, đặc biệt giới hạn WAL nhỏ, phải chạy trên instance test riêng được bên nguồn cung cấp; tên database `_test` không đủ cách ly thay đổi server khỏi database khác.

| ID | Kịch bản | Kết quả phải có |
|---|---|---|
| CDC-01 | Snapshot dữ liệu tồn tại trước | Đủ key dự kiến ở hai bảng, `op=r`, đúng kiểu/null và giá trị sau projection |
| CDC-02 | Insert/update/delete | Đúng composite key, before/after, delete và tombstone |
| CDC-03 | Hai merchant trùng payment/attempt ID | Không gộp nhầm key |
| CDC-04 | Nhiều update cùng key trong một transaction | Đủ từng thay đổi đã commit theo thứ tự; lưu LSN/transaction metadata để đánh giá identity |
| CDC-05 | Giao dịch rollback | Không phát row event của giao dịch đã rollback |
| CDC-06 | Restart worker | Tiếp tục từ progress lưu; mọi thay đổi đã commit trong phạm vi WAL còn đủ đều xuất hiện, ghi nhận duplicate |
| CDC-07 | Kafka gián đoạn rồi phục hồi | Connector bắt kịp; không âm thầm skip; đo backlog và WAL |
| CDC-08 | Snapshot đang chạy có update | Trạng thái hội tụ đúng sau snapshot/streaming; không hứa giữ thay đổi trước mốc bắt đầu capture |
| CDC-09 | Canary giả trong cột bị loại | Canary không xuất hiện trong Kafka key/value hoặc log tooling, cột cần giữ vẫn đúng |
| CDC-10 | Update nullable/TOAST và chỉ cột bị loại | Null không thành giá trị cũ; FULL cung cấp trường giữ lại; không bỏ event vì projection không đổi |
| CDC-11 | Chạy lại bootstrap/register | Không mất offset/slot, không chụp lại toàn bộ do tooling tự reset |
| CDC-12 | Bật/tắt monitoring | Core chạy cả hai trạng thái; khi bật có scrape, dashboard, rule và status kiểm chứng được |
| CDC-13 | Nguồn ít traffic, heartbeat | Slot tiến triển, heartbeat không trộn vào topic nghiệp vụ |
| CDC-14 | Slot không còn WAL hợp lệ | Trạng thái lỗi được báo; không tự reset. Phối hợp bên nguồn trên instance PostgreSQL test riêng với WAL budget nhỏ; chưa có instance thì ghi nhận chưa nghiệm thu case này |

Unit test chỉ áp dụng cho render/validation, phân loại cột, kiểm tra namespace và xử lý lỗi của tooling được viết. Dịch vụ thật là bằng chứng cho snapshot/recovery/privacy, không thay bằng mock trả sẵn event.

## 11. Đo tốc độ và khả năng mở rộng

Đo snapshot và streaming riêng. Báo cáo số dòng/event, kích thước event, thời gian, tốc độ trung bình, p50/p95 độ trễ từ nguồn tới consumer kiểm tra, heap/queue và tốc độ tăng WAL. Ghi hardware, image versions, cấu hình, kích thước transaction và tốc độ producer để tái lập.

Dùng timestamp nguồn/ghi nhận thời điểm commit của workload thực và đồng hồ đồng bộ. Không lấy `created_at` giả lập trong quá khứ để tính CDC lag. Nêu rõ phép đo tới consumer gồm thêm thời gian consumer đọc.

Workload tăng theo ba mức tốc độ ghi cố định được plan định nghĩa sau khi biết tài nguyên máy và giao diện tạo tải do bên nguồn cung cấp. Ưu tiên generator hiện có; có thể dùng workload SQL nhỏ của bộ kiểm tra CDC để đo kỹ thuật, ghi rõ nguồn workload trong báo cáo. Không viết lại generator, thêm chế độ simulator hoặc tự truncate/reset dữ liệu nguồn. Mỗi mức có pha steady-state và catch-up. Nếu nguồn và CDC ở hai máy, ghi topology, RTT và đồng bộ đồng hồ để phân biệt ảnh hưởng mạng. Báo cáo mức đạt được và nút thắt; không tự đặt cam kết throughput production từ vài triệu dòng POC.

Queue lớn giúp đệm burst, không sửa nghẽn kéo dài. Scale Kafka/consumer độc lập với giới hạn single streaming task của PostgreSQL connector. Chỉ chỉnh batch/queue sau baseline và thay một yếu tố mỗi lần.

## 12. Trình tự bàn giao

1. Duyệt bản spec và chính sách projection cột ở §6.2.
2. Viết implementation plan: ghi hợp đồng bàn giao nguồn đã có, pin phiên bản phía CDC theo nguồn, mapping metric, sizing, giao diện CLI và task/test cụ thể; không giao task triển khai lại PostgreSQL/schema/generator.
3. Người dùng review plan và chọn cách thực thi theo skill brainstorming.
4. Triển khai trên branch riêng: Kafka/Connect và tooling CDC → nối nguồn đã có qua preflight/bootstrap/register → kiểm tra CDC và recovery → monitoring → benchmark và README. Các phần không phụ thuộc endpoint nguồn có thể chuẩn bị trước; phần tích hợp cần nguồn sẵn sàng theo §2.

Giai đoạn viết spec chỉ thêm tài liệu và commit tài liệu. Chưa scaffold, cài dependency, chạy container hoặc tuyên bố integration test đã pass.

## 13. Tham khảo chính thức

- [Debezium PostgreSQL connector: snapshot, config, replica identity, metrics](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- [Debezium monitoring](https://debezium.io/documentation/reference/stable/operations/monitoring.html)
- [Kafka Connect configuration](https://kafka.apache.org/40/configuration/kafka-connect-configs/)
- [PostgreSQL replication configuration](https://www.postgresql.org/docs/17/runtime-config-replication.html)
- [Prometheus JMX Exporter](https://prometheus.github.io/jmx_exporter/)
- [PostgreSQL exporter](https://github.com/prometheus-community/postgres_exporter)
- [Compose profiles](https://docs.docker.com/compose/how-tos/profiles/)
- [uv project layout](https://docs.astral.sh/uv/guides/projects/)

Các trang `stable` có thể thay đổi. Plan cần trích tài liệu đúng phiên bản được ghim; lựa chọn giá trị trong spec là baseline thiết kế, chưa phải kết quả đo.
