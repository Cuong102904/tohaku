# 008 — CDC dùng Avro và Schema Registry thay cho JSON nhúng schema

- **Trạng thái:** Đã chấp nhận và đã cài đặt (2026-10-21)
- **Ngày:** 2026-10-21
- **Thay thế một phần:** mục converter ("JSON converter, bật schema `schemas.enable=true`, chưa thêm Schema Registry") trong spec `docs/superpowers/specs/2026-10-19-cdc-slice-2-design.md` và các dòng tương ứng trong plan `docs/superpowers/plans/2026-10-20-cdc-slice-2.md`. Quyết định `006` và các quyết định khác giữ nguyên.

## Bối cảnh

Lát 2 chọn JSON kèm schema trong từng message để người mới dễ đọc, và ghi rõ "chưa thêm Schema Registry". Lựa chọn đó chưa được khảo sát kỹ. Khi chạy CDC trên nguồn simulator, mỗi message nặng khoảng 17KB vì lặp lại toàn bộ schema, và một tháng dữ liệu không vừa ổ đĩa.

Iceberg Kafka Connect sink (decision `006`) nhận record dạng struct hoặc map qua converter của Kafka Connect và không đòi schema nhúng trong message. `DebeziumTransform` của sink mong đợi record có kiểu và hiện còn ở mức thử nghiệm. Avro kèm registry cho record có kiểu mà message không phải mang schema. Quyết định này không phụ thuộc vào việc sink hoặc `DebeziumTransform` dùng được hay không: Avro vẫn đáng chọn nhờ message nhỏ và kiểu dữ liệu chặt, không dựa vào một tính năng còn thử nghiệm.

Spike bỏ đi ngày 2026-10-21 (Debezium 3.3.2, Apicurio 3.3.3, Kafka 4.1.1, schema Hyperswitch v1 đầy đủ, 6.446 đơn từ simulator) cho kết quả:

- Debezium ghi Avro được cả snapshot lẫn streaming; Python đọc lại đúng kiểu qua API tương thích Confluent.
- Giá trị trung bình 659 B (`payment_intent`) và 1.208 B (`payment_attempt`), so với khoảng 17KB: nhỏ hơn 14–26 lần.
- Chế độ tương thích mặc định của registry là `NONE` (không chặn gì). Mọi kết quả chặn/qua dưới đây chỉ đúng **sau khi đặt `FULL_TRANSITIVE` bằng tay**.
- Dưới `FULL_TRANSITIVE`: thêm cột nullable được đăng ký thành version mới; đổi kiểu cột bị từ chối, task chuyển FAILED, không ghi gì sai vào Kafka.
- Vòng thử thứ hai (10 ca DDL kiểu migration Hyperswitch, chi tiết ở spec mục 5): thêm cột `NOT NULL DEFAULT` literal qua được vì Debezium đưa default vào schema; `DROP`/`RENAME` cột NOT NULL không default và `SET NOT NULL` bị chặn; `RENAME` cột nullable qua được dù là thay đổi phá vỡ về ngữ nghĩa. Kiểm tra của registry chỉ ở mức cú pháp schema.
- Registry treo trong lúc streaming làm pipeline **đứng** (trạng thái task vẫn `RUNNING`), và tự chạy tiếp khi registry quay lại, không mất dữ liệu.

## Quyết định

1. Debezium ghi key và value bằng **Avro** qua `io.apicurio.registry.utils.converter.AvroConverter`, định dạng message kiểu Confluent (byte 0, 4 byte id, dữ liệu). Schema nằm trong registry, không nằm trong message.
2. Registry là **Apicurio Registry**, ghim phiên bản, giấy phép Apache 2.0. Các công cụ Python đọc qua endpoint tương thích Confluent của nó.
3. Registry **lưu schema trong một PostgreSQL riêng** trong Compose của CDC. Không đặt trong database nguồn, không đặt trong Kafka, không dùng kho trong bộ nhớ.
4. Chế độ tương thích là **`FULL_TRANSITIVE`** đặt toàn cục, do bootstrap đặt và preflight kiểm tra. Registry ở chế độ khác thì không được đăng ký connector. Ngoại lệ theo subject chỉ là biện pháp tạm có quy trình và có ghi nhận (spec mục 5).
5. Backup registry là điều kiện bắt buộc: dữ liệu Avro trong Kafka chỉ đọc được khi registry còn đúng các id. Khôi phục phải giữ nguyên id. Backup chạy định kỳ, ngay trước mỗi migration của nguồn và sau mỗi version schema mới, kèm kiểm tra độ mới (spec mục 5): bản backup cũ hơn version schema hiện hành thì khôi phục xong không đọc được message mới nhất.
6. Registry thuộc hạ tầng CDC. Không dùng chung Postgres với nguồn. Việc gộp Postgres của registry với Postgres của catalog Lakekeeper để dành cho lát lakehouse.
7. `apicurio.registry.auto-register=true` là lựa chọn của **POC**, vì Debezium tự sinh schema từ bảng nguồn. Môi trường thật phải quyết định riêng (đăng ký schema qua quy trình có kiểm soát, giới hạn quyền ghi vào registry), và không được kế thừa giá trị này như mặc định.
8. Chuyển đổi sang Avro làm trên nguồn thử nghiệm bằng cách dựng lại topic từ trạng thái sạch (đường `reset` đã có). Quy trình chuyển đổi cho môi trường có dữ liệu thật cần quyết định riêng.

## Các lựa chọn đã cân nhắc

| Lựa chọn | Đánh giá |
|---|---|
| JSON với `schemas.enable=true` (giữ nguyên) | Chưa chọn: message nặng, lặp schema, không có kiểm tra tương thích khi ghi |
| JSON không schema | Không chọn: mất thông tin kiểu; sink nhận map không kiểu |
| Avro với Confluent Schema Registry | Không chọn: giấy phép Community License, và phải thêm hơn 20 file jar vào image Connect |
| **Avro với Apicurio Registry** | **Chọn:** Apache 2.0; một gói converter; có API tương thích Confluent; Debezium có tài liệu hướng dẫn |
| Protobuf hoặc JSON Schema | Chưa khảo sát trong lát này |

Nơi lưu schema của registry:

| Nơi lưu | Đánh giá |
|---|---|
| Database của simulator | Không chọn: registry bị ràng buộc với hệ thống nguồn; nguồn bị reset và dựng lại thường xuyên |
| **Postgres riêng trong Compose CDC** | **Chọn:** tài liệu Apicurio khuyến nghị PostgreSQL; backup bằng `pg_dump`; độc lập với Kafka |
| Kafka (`kafkasql`) | Không chọn: registry và dữ liệu cần nó cùng sống chết với Kafka; kịch bản mất Kafka làm hỏng cả hai |
| Trong bộ nhớ | Không chọn: mất schema khi khởi động lại, message cũ không đọc được |

## Hệ quả

- Thêm hai container (registry và database của nó) và một bài toán backup mới. Bản backup là chìa khóa đọc toàn bộ Kafka: ở môi trường thật phải lưu ở nơi khác máy chạy registry.
- Registry và `registry-db` là một điểm lỗi duy nhất (HA không phải mục tiêu): hỏng cả máy thì CDC dừng và khôi phục phụ thuộc hoàn toàn vào bản backup.
- Registry nằm trên đường dữ liệu: registry treo thì pipeline đứng mà không báo `FAILED`. Cần cảnh báo riêng.
- DDL ở nguồn trở thành việc phải phối hợp: DDL bị chặn làm task `FAILED`, WAL dồn trong slot và bị giới hạn bởi `max_slot_wal_keep_size`; quá giới hạn thì phải snapshot lại. Quy trình xử lý ở spec mục 5.
- Image Connect thêm gói converter khoảng 64MB (khoảng 105 jar).
- Module Python CDC thêm thư viện schema registry và Avro; test đọc schema từ registry thay vì từ message.
- Message nhỏ đi nhiều lần, nên chiến dịch kiểm thử một tháng dữ liệu có thể vừa ổ đĩa (cần đo, không phải cam kết).
- Phần chưa kiểm: Iceberg sink đọc Avro; registry ngừng hoặc khởi động lại; Apicurio trên Postgres; tombstone với key Avro; exactly-once khi khởi động lại.

## Nguồn

- [006 — Kiến trúc lakehouse](006-tech-stack-lakehouse.md)
- [Debezium: Avro serialization](https://debezium.io/documentation/reference/stable/configuration/avro.html)
- [Apache Iceberg: Kafka Connect](https://iceberg.apache.org/docs/latest/kafka-connect/)
- [Apicurio Registry](https://github.com/Apicurio/apicurio-registry)

## Findings khi cài đặt (2026-10-21)

- `row_digest` của reconcile lỗi trên `Decimal` (json không tuần tự hóa được); đã chuẩn hóa `Decimal` ở hai phía (Kafka và Postgres) trước khi băm.
- Decoder phải kiểm byte đầu bằng 0: deserializer còn nhận header kiểu GUID (byte 1) và sẽ hỏi registry. Message Avro hỏng ném nhiều loại lỗi (`IndexError`, ...): chỉ lỗi mạng và HTTP không phải 4xx của registry là `DEPENDENCY`, còn lại là `EVENT`.
- Registry treo (`docker pause`): task `RUNNING`; schema trong cache vẫn chạy (100/100), cache nguội (sau restart task) thì đứng im; tự chạy tiếp khi registry quay lại. Registry tắt hẳn: task `FAILED`, cần restart. Cảnh báo `CdcConnectorStalledWhileRunning` (counter event đứng 2 phút trong khi task `RUNNING`) và `CdcRegistryUnavailable` đã bắn thật.
- Ma trận DDL đã chạy đủ 13 ca: ADD COLUMN `jsonb`, `numeric`, enum đều qua. Default của cột `timestamptz NOT NULL DEFAULT now()` trong schema là chuỗi epoch `1970-01-01T00:00:00.000000Z` (số `0` với `timestamp` thường).
- Apicurio 3.3.3 trên Postgres: `APICURIO_STORAGE_KIND=sql`, `APICURIO_STORAGE_SQL_KIND=postgresql`, `APICURIO_DATASOURCE_URL/USERNAME`; mật khẩu đi qua file properties (`SMALLRYE_CONFIG_LOCATIONS`), container chạy bằng uid chủ file secret.
- Xóa schema khi topic còn message làm id biến mất: kiểm tra AV-05 (quét mọi id trong mọi topic) bắt được điều này trong lúc phát triển; bước dọn test không còn xóa subject.
- `confluent-kafka[avro,schemaregistry]==2.11.1` phân giải được, giữ ghim.
- Lỗi cũ không thuộc lát này: bootstrap nguồn có thể deadlock với autovacuum khi chạy `ALTER TABLE ... REPLICA IDENTITY FULL` ngay sau các test chèn hàng loạt (gặp 2 lần trong suite `source`, test chạy riêng thì xanh).
