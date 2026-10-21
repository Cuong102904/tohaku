# Schema Registry cho CDC: kiến thức nền và so sánh cách làm (research, 2026-10-21)

Tài liệu này gom kiến thức đã dùng khi viết `docs/decisions/008-avro-schema-registry-cdc.md` và `docs/superpowers/specs/2026-10-21-cdc-avro-registry-design.md`, đối chiếu lại với tài liệu chính thức ngày 2026-10-21.

Ký hiệu: [V] đã kiểm bằng cách mở tài liệu gốc hoặc chạy lệnh trong phiên này; [S] chỉ từ đoạn trích kết quả tìm kiếm; [R] lấy từ spike đã ghi trong decision 008; [U] chưa kiểm.

## Tóm tắt

- Tách schema khỏi message là đúng hướng: Debezium tự ghi rằng JSON nhúng schema làm mỗi record "very verbose" [V]. Spike đo được message nhỏ hơn 14–26 lần [R].
- Lý do loại Confluent Schema Registry vì giấy phép **yếu hơn decision 008 viết**: Confluent Community License cho phép dùng nội bộ, chạy production và nhúng vào sản phẩm; chỉ cấm cung cấp chính phần mềm đó như dịch vụ cạnh tranh với Confluent [V]. Lý do vận hành (phải tự thêm nhiều jar vào image Connect từ Debezium 2.0) thì đúng [V].
- **Karapace** (Aiven, Apache 2.0, API tương thích Confluent) là một lựa chọn chưa có trong bảng so sánh của 008 [V cho giấy phép; U cho mức tương thích với Debezium].
- Tài liệu hiện tại của Iceberg Kafka Connect sink **chỉ ghi `id-columns`**, không ghi cấu hình upsert hay xóa theo CDC; `DebeziumTransform` được đánh dấu Experimental [V]. Sink có áp được update/delete hay chỉ ghi nối thêm thì **chưa kiểm** [U]. Điều này ảnh hưởng tới decision 006 hơn là 008.

## 1. Schema đi kèm từng record hay nằm ngoài

| Cách | Message mang gì | Hệ quả |
|---|---|---|
| JSON, `schemas.enable=true` (lát 2) | `{schema, payload}` trong **mỗi** message | Có kiểu đầy đủ; message lớn (khoảng 17KB với schema Hyperswitch) [R]; không ai kiểm tra đổi schema |
| JSON, `schemas.enable=false` | Chỉ `payload` | Nhỏ hơn nhưng **mất kiểu**: phía nhận chỉ thấy map; Iceberg sink phải tự suy kiểu, object lồng nhau thành `Map<String, String>` [V] |
| Avro/Protobuf/JSON Schema + registry | Vài byte định danh schema + dữ liệu | Nhỏ; có kiểu; registry kiểm tra tương thích khi đăng ký version mới |

Debezium khuyến nghị Avro kèm registry chính vì kích thước và khả năng tiến hóa schema [V].

## 2. Broker, Kafka Connect, connector, converter

- **Broker** lưu topic. Broker không chạy connector.
- **Kafka Connect** là một tiến trình riêng (service `connect` trong Compose), lo vòng lặp đọc/ghi, offset, khởi động lại, REST API.
- **Connector** là plugin cài vào Connect: Debezium là source (đọc WAL, đưa record cho Connect ghi vào Kafka); Iceberg sink là sink (Connect đọc Kafka, đưa record cho plugin ghi Iceberg). Bên trong, Connect dùng producer cho source và consumer cho sink, nên với broker sink connector chỉ là một consumer group.
- **Converter** là lớp chuyển record của Connect thành bytes và ngược lại. Converter cấu hình theo từng connector hoặc mặc định theo worker. Phía ghi và phía đọc phải dùng cùng định dạng.
- Debezium cũng chạy được dạng Debezium Server hoặc nhúng (Engine). Dự án không dùng các dạng này.

## 3. Producer và consumer làm việc với registry thế nào

**Định dạng message kiểu Confluent** [V]: byte 0 là `0`; byte 1–4 là schema id (big-endian); với Protobuf có thêm chỉ số message; phần còn lại là dữ liệu đã mã hóa.

**Phía ghi (serializer/converter)** [V cho Confluent]:
- `auto.register.schemas=true` (mặc định): suy schema từ record, đăng ký nếu chưa có, nhận id rồi ghi id vào message. Đăng ký là lúc registry kiểm tra chế độ tương thích.
- `auto.register.schemas=false` + `use.latest.version=true`: không đăng ký, dùng version mới nhất đã có của subject. Đây là cách hợp với production khi schema được đăng ký qua CI.
- Tên subject mặc định theo `TopicNameStrategy`: `<topic>-key`, `<topic>-value` [V].

**Phía đọc (deserializer)** [V]: đọc id trong message, hỏi registry lấy schema theo id, giải mã. Id không còn trong registry thì giải mã lỗi. Vì vậy backup registry phải giữ nguyên id.

**Cache** [U]: client giữ cache `schema ↔ id`, nên registry chỉ bị gọi khi gặp schema hoặc id mới. Tài liệu Confluent đã đọc không mô tả cache; spec Avro ghi điều này như giả định, cần test xác nhận (AV-09).

**Riêng Apicurio** [S, theo tài liệu Red Hat bản 2.x]:
- Mặc định Apicurio ghi định danh vào **Kafka header** (`apicurio.registry.headers.enabled=true`), id dạng Long.
- `apicurio.registry.as-confluent=true` (chỉ có tác dụng khi tắt header) chuyển sang định dạng Confluent với id 4 byte. Client `confluent_kafka` của Python đọc được nhờ chế độ này cộng với endpoint tương thích Confluent `/apis/ccompat/v7` [R].
- `use-id` chọn `contentId` (định danh theo nội dung schema) hay `globalId` (tăng dần theo mỗi version) [S].
- Tài liệu Debezium ghi thuộc tính là `apicurio.use-id`, trong khi spec ghi `apicurio.registry.use-id` [V]. Spec đã ghi nhận tài liệu không nhất quán; cấu hình chạy được trong spike là nguồn tin cậy [R].

## 4. Chọn registry

| Registry | Giấy phép | Tích hợp với Debezium/Connect | Ghi chú |
|---|---|---|---|
| **Apicurio Registry** | Apache 2.0 [V] | Một gói converter `.tar.gz` [R]; Debezium có hướng dẫn [V] | Bản mới nhất 3.3.3, trùng bản ghim [V]. Có API tương thích Confluent |
| Confluent Schema Registry | Confluent Community License [V] | Từ Debezium 2.0 không còn đóng gói sẵn; phải thêm jar converter Avro cùng nhiều jar phụ thuộc (Avro, Guava, Jackson…) [V] | Giấy phép **cho phép** dùng nội bộ và production; chỉ cấm cung cấp như dịch vụ cạnh tranh với Confluent [V] |
| Karapace (Aiven) | Apache 2.0 [V] | API tương thích Confluent [S]; phía Connect vẫn cần converter Confluent [U] | Chưa có trong so sánh của 008 |
| Registry của cloud (ví dụ AWS Glue) | Theo nhà cung cấp | Không áp dụng cho POC chạy local | Bỏ qua |

Nhận xét: chọn Apicurio vẫn hợp lý, nhưng lý do chính là **một gói converter, giấy phép Apache 2.0 và tài liệu Debezium**, không phải "giấy phép Confluent cấm dùng". Nếu karapace dùng được với converter Apicurio ở chế độ Confluent thì cũng là một lựa chọn; cần thử trước khi khẳng định [U].

## 5. Nơi registry lưu schema

- Apicurio 3.x hỗ trợ `sql` (PostgreSQL), `kafkasql`, và chế độ `gitops`; chế độ dev mặc định dùng H2 [S].
- Red Hat khuyến nghị PostgreSQL cho hiệu năng, ổn định và quản lý dữ liệu; Kafka chỉ khi có yêu cầu lưu trong Kafka [S].
- Biến môi trường cho Postgres (theo README upstream): `APICURIO_STORAGE_KIND=sql`, `APICURIO_STORAGE_SQL_KIND`, `APICURIO_DATASOURCE_URL`, `APICURIO_DATASOURCE_USERNAME`, `APICURIO_DATASOURCE_PASSWORD` [S]. Spec Avro để builder xác minh; khớp với hướng này.

## 6. Iceberg Kafka Connect sink

- Sink nhận record đã được converter chuyển thành struct hoặc map [V].
- Với dữ liệu không schema, sink chuyển map thành struct của Iceberg và suy kiểu; object lồng nhau thành `Map<String, String>`, khóa có mảng/object rỗng bị bỏ [V].
- `DebeziumTransform` (Experimental) đưa `before`/`after` lên cấp trên cùng và thêm `_cdc.op`, `_cdc.ts`, `_cdc.offset`, `_cdc.source`, `_cdc.target`, `_cdc.key` [V].
- Cấu hình bảng: `iceberg.tables.default-id-columns`, `iceberg.table.<tên>.id-columns`, `auto-create-enabled`, `evolve-schema-enabled`, `schema-force-optional` [V].
- Tài liệu **không** nhắc cấu hình upsert hay áp delete theo `_cdc.op` [V]. Sink có áp update/delete hay chỉ ghi nối thêm phải được kiểm ở lát lakehouse [U].
- Tài liệu không nhắc Avro [V]; vì sink đọc qua converter của Connect nên về nguyên tắc dùng được converter Apicurio, nhưng chưa thử [U].

## 7. Phiên bản

- Debezium bản ổn định mới nhất là 3.7.0.Final; dự án ghim 3.3.2.Final [V]. Tài liệu Debezium trên web là bản 3.7 [V], nên khi đối chiếu tên thuộc tính phải kiểm lại với 3.3.2.
- Apicurio Registry bản mới nhất là 3.3.3, trùng bản ghim [V].

## 8. Việc cần làm từ research này

Theo quy ước repo, không sửa nội dung decision đã chốt; nếu cần thì viết decision mới.

1. Lý do loại Confluent trong 008 nên được diễn đạt lại (giấy phép không cấm dùng nội bộ). Không đổi kết quả chọn.
2. Cân nhắc thêm karapace vào bảng lựa chọn, hoặc ghi rõ lý do bỏ qua.
3. Đưa câu hỏi "Iceberg sink có upsert/delete theo CDC không" vào spec lát lakehouse; nó ảnh hưởng decision 006.
4. Khi nâng Debezium khỏi 3.3.2, kiểm lại tên thuộc tính (`use-id`, `schema.name.adjustment.mode` / `field.name.adjustment.mode`).

## Nguồn

- [Debezium: Avro serialization](https://debezium.io/documentation/reference/stable/configuration/avro.html) [V]
- [Confluent: Formats, Serializers, and Deserializers](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html) [V]
- [Confluent Community License FAQ](https://www.confluent.io/confluent-community-license-faq/) [V]
- [Apache Iceberg: Kafka Connect](https://iceberg.apache.org/docs/latest/kafka-connect/) [V]
- [Apicurio Registry (GitHub)](https://github.com/Apicurio/apicurio-registry) [V giấy phép, phiên bản; S cho cấu hình lưu trữ]
- [Red Hat: Apicurio Registry serdes configuration (2.x)](https://docs.redhat.com/en/documentation/red_hat_build_of_apicurio_registry/2.0/html/apicurio_registry_user_guide/configuring-kafka-client-serdes) [S]
- [Red Hat: Supported configurations for Apicurio Registry](https://access.redhat.com/node/7107880) [S]
- [Karapace (GitHub)](https://github.com/Aiven-Open/karapace) [V giấy phép]
- `docs/decisions/008-avro-schema-registry-cdc.md` (kết quả spike) [R]
