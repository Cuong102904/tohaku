# Đặc tả thiết kế: Đưa trọn bộ 11 bảng OLTP còn lại vào lake (`raw → events → core`)

- **Ngày:** 2026-12-01
- **Nhánh / worktree:** `feat/oltp-full-tables` (tách từ `customer/main` tại `a9f5971`)
- **Tài liệu liên quan:**
  - [02-business-problems.md](../../02-business-problems.md) (4 bài toán nghiệp vụ & danh mục KPI)
  - [04-oltp-schema-reference.md](../../04-oltp-schema-reference.md) (từ điển 13 bảng Hyperswitch v1, commit `1592793`)
  - [05-fake-data-rules.md](../../05-fake-data-rules.md) (luật sinh dữ liệu giả lập)
  - [decisions/006-tech-stack-lakehouse.md](../../decisions/006-tech-stack-lakehouse.md) & [decisions/009-lake-layers-raw-events-core.md](../../decisions/009-lake-layers-raw-events-core.md)

---

## 1. Mục tiêu và phạm vi

Hiện tại nền tảng mới đưa **2/13 bảng OLTP** (`payment_intent`, `payment_attempt`) đi trọn tuyến vào hồ dữ liệu (`simulator → Postgres OLTP → Debezium CDC → Kafka/Apicurio → Iceberg raw → dbt events → core`). Trước khi thiết kế tầng `marts` (Kimball Bus Matrix) và dashboard, cần hoàn thiện **toàn bộ 11 bảng OLTP còn lại trong một lượt** để có bức tranh dữ liệu OLTP đầy đủ, tránh phải sửa đi sửa lại thiết kế `marts`.

### 1.1 Trong phạm vi (11 bảng OLTP mới)

| Nhóm | Bảng | Vai trò chính |
|---|---|---|
| Cấu hình & ánh xạ lỗi (4) | `merchant_account` | Chiều merchant |
| | `business_profile` | Chiều profile, cấu hình auto-retry, MCC |
| | `merchant_connector_account` | Chiều connector, cờ `test_mode` loại trừ sandbox |
| | `gateway_status_map` | Bảng ánh xạ mã lỗi connector sang `error_category` / `decision` (KPI-PERF-04) |
| Sự kiện tiền sau capture (3) | `captures` | Từng lần capture của `manual_multiple` (đối soát & GMV) |
| | `refund` | Hoàn tiền toàn phần / một phần (KPI-DISP-01 & đối soát) |
| | `dispute` | Khiếu nại / chargeback (KPI-DISP-02…05 & đối soát) |
| Khách hàng & gian lận (4) | `customers` | Chiều khách hàng (DS-2, khách quay lại) |
| | `address` | Quốc gia khách hàng (`country`) cho phân tích nội địa / xuyên biên giới |
| | `blocklist` | Danh sách chặn theo `fingerprint_id` / BIN (`router_declined`) |
| | `fraud_check` | Kết quả kiểm tra FRM (nối đủ ống CDC/lake; simulator để 0 dòng theo `docs/05` §3.7) |

### 1.2 Ngoài phạm vi (tách sang đợt kế tiếp)

- Nguồn 2 (file settlement của Kestrel, Heron; dòng refund/dispute trong file settlement).
- Nguồn 3 (bảng tham chiếu `fx_rate`, `merchant_pricing`, `merchant_profile`, `mcc`, `connector_cost` cho Kestrel/Heron).
- Tầng `marts` và dashboard (làm sau khi đủ dữ liệu nguồn).
- Mở rộng `core/recon_capture_event.sql` để ghép thêm `stg_captures` vào bài toán đối soát đa connector / đa sự kiện (để sang đợt sau; trong lát này chỉ bổ sung lọc `test_mode = true` qua `stg_merchant_connector_account` để nhất quán với `settle/plan.py`).

---

## 2. Các quyết định kiến trúc đã chốt

1. **Chính sách PII / Secret tại Debezium (không HMAC):**
   - Áp dụng 100% cơ chế **allowlist** trong `column-policy.yaml` ngay tại Debezium: loại toàn bộ cột `BYTEA` (ciphertext AES-GCM mã hóa ngẫu nhiên của Hyperswitch), toàn bộ cột `JSON` / `JSONB` / `ARRAY`, toàn bộ khóa bí mật và trường văn bản tự do.
   - Không cần HMAC: ciphertext AES-GCM có nonce ngẫu nhiên nên HMAC trên `BYTEA` không mang tính tất định, còn các khóa phân tích cần thiết đã có sẵn dưới dạng định danh an toàn (`customer_id`, `fingerprint_id`, `address.country`).
2. **Độ phủ dữ liệu simulator:**
   - `fraud_check`: nối đủ đường ống `CDC → raw → events → core`, có integration test chèn dòng thật để kiểm tra toàn tuyến; simulator giữ 0 dòng theo `docs/05` §3.7 (`OQ-04-14`).
   - 10 bảng còn lại: simulator sinh đầy đủ vòng đời và bất thường OLTP theo `docs/05` (§3.1–§3.6, §4.6–§4.8, §5, §6), gồm cả `captures` (`manual_multiple`), `refund`, `dispute`, `blocklist` (`router_declined`), 2 merchant test, 3 tài khoản sandbox `test_mode = true`, `integrity_failure`, double charge, status rollback (Heron), zombie auth và hung attempt.
3. **Kiến trúc CDC và tầng Lake:**
   - Giữ **1 Debezium connector** (`payments`) dùng **1 replication slot** và **1 publication** PostgreSQL cho cả 13 bảng (+ `cdc.heartbeat`), và **1 Iceberg Sink connector** (`tohaku-iceberg-cdc`) định tuyến 13 topic sang 13 bảng `raw.<table>`.
   - Cả 11 bảng mới dùng đúng hợp đồng 3 tầng của `docs/decisions/009`:
     - `raw.<table>`: bảng Iceberg append-only ghi trực tiếp từ Iceberg Sink.
     - `events.<table>`: bảng Iceberg append-only đã flatten và ép kiểu theo Iceberg snapshot watermark (`events_load`), còn giữ bản trùng kỹ thuật.
     - `core.stg_<table>`: view `cdc_dedup` khử trùng kỹ thuật theo `(pk, source_lsn)` và giữ **đủ mọi phiên bản nghiệp vụ** (gồm cả `op = 'd'` với giá trị khóa lấy từ `before` nhờ `cdc_flatten`), để tầng `marts` sau này có thể lấy trạng thái mới nhất hoặc dựng lịch sử theo thời điểm (`as_of` / SCD).

---

## 3. Phát hiện quan trọng từ schema thực tế: `public.blocklist` không có `PRIMARY KEY`

Đối chiếu trực tiếp với PostgreSQL 17.11 đã áp toàn bộ 540 migration Hyperswitch v1 (`1592793`) cho thấy **12/13 bảng có `PRIMARY KEY` constraint**, riêng `public.blocklist` **không có `PRIMARY KEY`** (`pg_index.indisprimary` trả về rỗng). Thay vào đó, Hyperswitch dùng các `UNIQUE INDEX`:

- `blocklist_merchant_id_fingerprint_id_profile_id_index`: `UNIQUE (merchant_id, fingerprint_id, profile_id)`
- `blocklist_pm_fingerprint_null_profile_index`: `UNIQUE (processor_merchant_id, fingerprint_id) WHERE profile_id IS NULL`

### Giải pháp chuẩn production

Không sửa schema nguồn Hyperswitch (`docs/decisions/001`). Xử lý nhất quán qua 4 điểm:

1. **`column-policy.yaml` tách bạch khóa catalog Postgres và khóa message Kafka:**
   - `keys["public.blocklist"] = []` — khớp 100% với `pg_index.indisprimary` thật của PostgreSQL để `tohaku_cdc/source.py` tiếp tục kiểm tra chính xác catalog nguồn.
   - Bổ sung mục tùy chọn `message_keys` trong `column-policy.yaml`:
     ```json
     "message_keys": {
       "public.blocklist": ["merchant_id", "fingerprint_id", "profile_id"]
     }
     ```
   - `ColumnPolicy` thêm thuộc tính `message_keys: dict[str, tuple[str, ...]]` (mặc định `{}`) và phương thức `effective_keys(table: str) -> tuple[str, ...]` trả về `message_keys[table]` nếu có, ngược lại trả về `keys[table]`.
2. **Debezium `message.key.columns` & `REPLICA IDENTITY FULL`:**
   - `tohaku_cdc/bootstrap.py` đã tự động chạy `ALTER TABLE ... REPLICA IDENTITY FULL` cho mọi bảng trong `policy.tables` (bao gồm `blocklist`) và `tohaku_cdc/source.py` đã kiểm tra bắt buộc `relreplident == 'f'`. Do đó, mọi sự kiện `DELETE`/`UPDATE` trên `blocklist` luôn mang đủ giá trị các cột trong `before` mà không cần `REPLICA IDENTITY USING INDEX` (vốn cũng không dùng được khi `profile_id` nullable).
   - `connector.py` tự sinh thuộc tính `"message.key.columns": "public.blocklist:merchant_id,fingerprint_id,profile_id"` từ `policy.message_keys`. Nhờ đó Debezium luôn phát Avro Key có cấu trúc (không bị `null` key), bảo đảm phân vùng Kafka đúng và có khóa xóa khi `DELETE`.
   - Chọn đủ 3 cột `(merchant_id, fingerprint_id, profile_id)` thay vì chỉ 2 cột để chịu được môi trường production khi một merchant có nhiều profile cùng chặn một `fingerprint_id` (khớp `UNIQUE INDEX`). Trong Trino, `PARTITION BY merchant_id, fingerprint_id, profile_id, source_lsn` nhóm các giá trị `NULL` của `profile_id` lại với nhau bình thường.
3. **`tohaku_cdc/reconcile.py` và ranh giới với `core.stg_blocklist`:** dùng `policy.effective_keys(table)` để tạo khóa `("merchant_id", "fingerprint_id", "profile_id")` khi so sánh **Kafka với PostgreSQL**. `TopicState.apply` đã tự động xóa khóa tương ứng khỏi trạng thái hiện tại khi gặp `op == 'd'` (`self.rows.pop(key, None)`), bảo đảm so sánh chính xác với bảng `public.blocklist` hiện hành trong PostgreSQL. Ở tầng Lake / `marts` / kiểm tra E2E (tách biệt với `tohaku-cdc reconcile`), Iceberg Sink đã lọc bỏ bản ghi tombstone (`value = null`, đã kiểm ở IC-05) và `core.stg_blocklist` đã khử trùng theo `(pk, source_lsn)` (với `source_lsn` tăng đơn điệu toàn cục trên PostgreSQL, không phụ thuộc số partition Kafka); khi dựng lại trạng thái hiện hành từ `core.stg_blocklist`, chọn bản ghi mới nhất theo `(merchant_id, fingerprint_id, profile_id)` theo thứ tự `(source_lsn DESC, kafka_offset DESC)`, lọc `WHERE NOT is_deleted`, và dùng `IS NOT DISTINCT FROM` cho cột `profile_id` (nullable) khi đối chiếu 1-1 với `public.blocklist`.
4. **dbt (`column_handling.yml` & `schema.yml`):**
   - `blocklist.primary_key: [merchant_id, fingerprint_id, profile_id]`.
   - Trong `events/schema.yml` và `core/schema.yml`, kiểm tra `not_null` trên `merchant_id`, `fingerprint_id`, `source_lsn` (không gắn `not_null` cho `profile_id` vì cột này nullable ở Hyperswitch); CI uniqueness guard dùng `merchant_id || '|' || fingerprint_id || '|' || coalesce(profile_id, '') || '|' || cast(source_lsn as varchar)`.

---

## 4. Chính sách cột & Kiểm soát PII (`column-policy.yaml`)

Áp dụng nhất quán quy tắc CDC §6.2 của dự án (như `payment_intent` và `payment_attempt`):

- **Loại (`include: false`):**
  - Mọi cột kiểu `BYTEA` (PII và credential mã hóa ở tầng ứng dụng).
  - Mọi cột kiểu `JSON`, `JSONB`, `JSON[]`, `JSONB[]`, `TEXT[]`.
  - Mọi khóa bí mật / token (`payment_response_hash_key`, `fingerprint_secret`, `publishable_key`).
  - Mọi URL, văn bản tự do, payload thô từ connector/processor, metadata người tạo (`return_url`, `description`, `error_message`, `error_reason`, `refund_error_message`, `issuer_error_message`, `unified_message` trên `refund`, `connector_reason`, `frm_error`, `connector_*_data`, `processor_*_data`, `connector_label`, `user_guidance_message`, `created_by`, `last_modified_by`), và trường địa chỉ chi tiết (`address.city`, `address.country_code`, `customers.phone_country_code`).
- **Giữ (`include: true`):**
  - Mọi khóa chính / khóa nghiệp vụ, mã liên kết (`*_id`), enum trạng thái, số tiền (`BIGINT` minor unit), tiền tệ, mốc thời gian (`TIMESTAMP`), cờ cấu hình (`BOOLEAN`), mã lỗi có cấu trúc (`error_code`, `unified_code`, `refund_error_code`, `issuer_error_code`, `connector_reason_code`).
  - **Ngoại lệ có chủ đích:**
    - `gateway_status_map.message` (`VARCHAR(1024)`): **bắt buộc giữ** vì là 1 trong 5 cột khóa chính của bảng cấu hình mã lỗi; bảng này chỉ chứa danh mục mã lỗi tĩnh của connector, không chứa PII.
    - `gateway_status_map.unified_message` (`VARCHAR(1024)`): giữ vì là nhãn chuẩn hóa tĩnh của bảng cấu hình PERF-04.
    - `refund.refund_reason` (`VARCHAR(255)`): giữ vì dùng cho `KPI-DISP-01` (xem theo lý do) và là tập mã lý do có kiểm soát.
    - `refund.refund_error_code` (`TEXT`): là cột `TEXT` duy nhất được giữ trong 11 bảng mới; khai báo `toast: fail` trong `column_handling.yml`.

### 4.1 Bảng tổng hợp 11 bảng mới (đã đối chiếu trực tiếp với PostgreSQL `oltp`)

Tổng 11 bảng mới có **308 cột** (cộng 179 cột của `payment_intent`/`payment_attempt` = đúng 487 cột trong `docs/04` §5.0): **195 cột giữ**, **113 cột loại**.

| Bảng | Tổng cột | Giữ | Loại | Khóa chính PG / `message_keys` | Cột TOAST (`toast: fail`) | Nhóm cột bị loại tiêu biểu |
|---|---:|---:|---:|---|---|---|
| `address` | 20 | 7 | 13 | `address_id` | — | 10 cột `BYTEA` (`line1..3`, `state`, `zip`, `first_name`, `last_name`, `phone_number`, `email`, `origin_zip`), `city`, `country_code`, `updated_by` |
| `blocklist` | 8 | 6 | 2 | PG: `[]` · Msg: `(merchant_id, fingerprint_id, profile_id)` | — | `metadata` (`JSONB`), `created_by` |
| `business_profile` | 68 | 42 | 26 | `profile_id` | — | 4 cột `BYTEA` (khóa/chứng chỉ/header), 20 cột `JSON`/`JSONB`/`TEXT[]`, `return_url`, `payment_response_hash_key` |
| `captures` | 19 | 15 | 4 | `capture_id` | — | `error_message`, `error_reason`, `connector_capture_data`, `processor_capture_data` |
| `customers` | 21 | 9 | 12 | `(customer_id, merchant_id)` | — | 5 cột `BYTEA` (`name`, `email`, `phone`, `tax_registration_id`, `document_details`), 3 cột `JSON`/`JSONB`, `phone_country_code`, `description`, `created_by`, `last_modified_by` |
| `dispute` | 27 | 23 | 4 | `dispute_id` | — | `evidence` (`JSONB`), `additional_details` (`JSONB`), `connector_reason`, `created_by` |
| `fraud_check` | 20 | 15 | 5 | `frm_id` | — | `payment_details` (`JSONB`), `frm_reason` (`JSONB`), `metadata` (`JSONB`), `frm_error`, `created_by` |
| `gateway_status_map` | 20 | 17 | 3 | `(connector, flow, sub_flow, code, message)` | — | `feature_data` (`JSONB`), `description`, `user_guidance_message` |
| `merchant_account` | 37 | 19 | 18 | `merchant_id` | — | 5 cột `BYTEA` (`merchant_name`, `merchant_details`, credentials/certs), 9 cột `JSON`/`JSONB`, `return_url`, `payment_response_hash_key`, `publishable_key`, `fingerprint_secret` |
| `merchant_connector_account` | 29 | 15 | 14 | `merchant_connector_id` | — | 4 cột `BYTEA` (`connector_account_details`, wallets/certs), 9 cột `JSON`/`JSONB`/`TEXT[]`, `connector_label` |
| `refund` | 39 | 27 | 12 | `(merchant_id, refund_id)` | `refund_error_code` | 3 cột `JSON`/`JSONB`, `refund_error_message`, `description`, `unified_message`, `issuer_error_message`, 4 cột `connector_*/processor_*_data`, `created_by` |

Mọi cột `include: true` của từng bảng sẽ được liệt kê đầy đủ theo thứ tự `ordinal_position` trong `pipelines/ingestion/debezium/connectors/column-policy.yaml`, kèm `pg_type`, `nullable`, `reason` tham chiếu đặc tả này và commit Hyperswitch `1592793d526a62dc08e70f4480ea16eed1728301`.

---

## 5. Thiết kế đường ống CDC & Iceberg Sink

### 5.1 Debezium (`pipelines/ingestion/debezium/`)

1. **`policy.py`:**
   - Hỗ trợ đọc trường tùy chọn `message_keys` trong `column-policy.yaml`, kiểm tra mọi cột trong `message_keys[t]` đều tồn tại và có `include: true` trong `tables[t]`.
   - Thêm hàm `effective_keys(policy, table) -> tuple[str, ...]` và `message_key_columns_param(policy) -> str`.
2. **`connector.py`:**
   - Bỏ hardcode 2 bảng:
     - `output_topics(prefix, policy)`: sinh `<prefix>.<table>` cho mọi bảng trong `policy.tables` (theo thứ tự ổn định), cộng `<prefix>.cdc.heartbeat`, `<prefix>.transaction`, `__debezium-heartbeat.<prefix>`.
     - `table.include.list`: sinh động bằng regex escape từ `sorted(policy.tables)` + `cdc\.heartbeat`.
     - `message.key.columns`: gắn tự động nếu `policy.message_keys` khác rỗng (`public.blocklist:merchant_id,fingerprint_id,profile_id`).
3. **`bootstrap.py` & `source.py` (nâng cấp publication an toàn, idempotent):**
   - Trong môi trường đang chạy đã có publication cũ (chỉ chứa 2 bảng + `cdc.heartbeat`), khi thêm 11 bảng mới:
     - `publication_state()` phân biệt rõ 3 trạng thái: `missing`, `exact`, `upgradeable` (publication hiện tại hợp lệ: không `puballtables`, không `schema_publication`, đủ `INSERT/UPDATE/DELETE`, không row filter/column list, và tập bảng hiện tại là **tập con thực sự** của `expected`), hoặc `incompatible`.
     - `bootstrap_source()` vẫn từ chối (`OWNERSHIP`) nếu `incompatible`; nếu `upgradeable`, thực hiện `ALTER PUBLICATION <pub> ADD TABLE <missing_tables>` trong cùng transaction với `GRANT SELECT` và `ALTER TABLE ... REPLICA IDENTITY FULL`.
   - **Lưu ý hành vi snapshot khi nâng cấp publication:** `ALTER PUBLICATION ADD TABLE` chỉ stream các thay đổi *phát sinh sau đó*, **không** tự động snapshot lại dữ liệu cũ đã nằm sẵn trong 11 bảng mới. Đợt này **chưa** cài bảng tín hiệu `cdc.signal` (incremental snapshot không dừng máy tách sang phần vận hành production khi go-live):
     - Trên môi trường mới / local dev: luôn chạy `bootstrap` + đăng ký connector trước khi đổ dữ liệu.
     - Khi nâng cấp môi trường đã có dữ liệu sẵn trong 11 bảng mới: thực hiện đăng ký connector / re-snapshot sạch theo runbook vận hành trước khi kiểm tra `reconcile`.
4. **`reset.py`:** đọc danh sách bảng cần `TRUNCATE` và danh sách topic cần dọn từ `policy.tables` thay vì hardcode 2 bảng.
5. **Broker topic creation:** giữ nguyên quy ước không bật auto-create topic trên broker; mọi script tạo topic (`test-stack.sh`, `kafka_admin.py`, `tohaku-cdc` bootstrap/CLI) tạo đủ 13 topic dữ liệu + 3 topic hệ thống.
6. **Thứ tự triển khai (deploy) và hoàn tác (rollback) khi mở rộng từ 2 lên 13 bảng:**
   - **Thứ tự deploy:**
     1. Kiểm tra schema PostgreSQL và chạy `tohaku-cdc bootstrap` (`GRANT SELECT`, `REPLICA IDENTITY FULL`, `ALTER PUBLICATION ... ADD TABLE` hoặc tạo publication mới).
     2. Tạo trước 11 topic Kafka dữ liệu mới.
     3. Cập nhật / đăng ký Debezium connector (`table.include.list`, `column.include.list`, `message.key.columns`); nếu môi trường nâng cấp đã có dữ liệu cũ ở 11 bảng mới thì thực hiện đăng ký connector / re-snapshot sạch theo runbook vận hành trước khi chạy `reconcile` (chưa dùng `cdc.signal` trong đợt này).
     4. Cập nhật / đăng ký Iceberg Sink connector (`topics`, `iceberg.tables`, `route-regex`).
     5. Deploy dbt models (`events`, `core`) và Dagster manifest.
   - **Thứ tự rollback:** hoàn tác dbt / Dagster manifest → hoàn tác cấu hình Iceberg Sink → hoàn tác cấu hình Debezium connector (giữ nguyên publication và Kafka topic để không mất dữ liệu hay đứt gãy WAL).

### 5.2 Iceberg Sink (`pipelines/ingestion/iceberg-sink/`)

- Mở rộng `connectors/cdc-oltp.json` (và `render.sh` nếu cần) để liệt kê đầy đủ 13 topic trong `topics`, 13 bảng `{{NAMESPACE}}.<table>` trong `iceberg.tables`, và 13 quy tắc `iceberg.table.{{NAMESPACE}}.<table>.route-regex`.
- Giữ nguyên cấu hình chung: `tasks.max = 1`, `days(kafka_ts)` default partitioning, Parquet + ZSTD, `target-file-size-bytes = 128MB`, `evolve-schema-enabled = true`, `schema-force-optional = false`.
- **Ghi chú quy mô production:** Ở local dùng 1 sink connector (`tasks.max = 1`) là đủ và nhẹ tài nguyên. Khi lên production với lưu lượng lớn, có thể tăng `tasks.max` hoặc tách sink thành 2 connector (nhóm giao dịch lớn vs nhóm cấu hình) hoàn toàn bằng cấu hình, không đổi code.

---

## 6. Thiết kế tầng Lake (`raw → events → core`)

### 6.1 Type maps và hợp đồng schema

- **Không viết tay file `.avsc`:** mở rộng `pipelines/orchestration/dagster/scripts/export-avro-fixtures.sh` để xuất đủ **13 cặp** `<table>.Key.avsc` và `<table>.Value.avsc` từ Apicurio Registry sau khi chạy Debezium thật trên `oltp_test`.
- Cập nhật `pipelines/transform/dbt/type_maps/column_handling.yml` cho cả 13 bảng với `primary_key`, `ignored_columns: []`, và `toast`:
  - `payment_intent`: `tax_status: fail`
  - `payment_attempt`: `payment_method: fail`, `preprocessing_step_id: fail`
  - `refund`: `refund_error_code: fail`
  - 10 bảng còn lại: `toast: {}`
- Chạy `gen-type-map.py` sinh 11 file `pipelines/transform/dbt/type_maps/<table>.yml`.
- `tohaku_lake/sources.py` tự động nạp cả 13 bảng vào `SOURCE_TABLES` từ `type_maps/*.yml` — mọi module (`raw_observe.py`, `schema_contract.py`, `checks.py`, `maintenance.py`, `metrics.py`) tự động mở rộng theo `SOURCE_TABLES`.

### 6.2 Model dbt `events` và `core`

Tạo 11 model `models/events/<table>.sql` và 11 model `models/core/stg_<table>.sql` cùng khai báo test trong `models/events/schema.yml` và `models/core/schema.yml`:

- **Chiến lược phân vùng tầng `events` (có chủ đích theo quy mô):**
  - **Nhóm bảng giao dịch / thực thể tăng trưởng theo thời gian** (`captures`, `refund`, `dispute`, `customers`, `address`, `fraud_check`): giữ nguyên `partitioning: ARRAY['day(source_ts)']`, `format: 'PARQUET'`, `compression_codec: 'ZSTD'`, `target_max_file_size: '256MB'`.
  - **Nhóm bảng cấu hình / danh mục ít dòng** (`merchant_account`, `business_profile`, `merchant_connector_account`, `gateway_status_map`, `blocklist`): **không phân vùng** (bỏ `partitioning`, giữ `format: 'PARQUET'`, `compression_codec: 'ZSTD'`, `target_max_file_size: '256MB'`) để tránh sinh hàng trăm file nhỏ li ti mỗi khi cập nhật một vài dòng cấu hình.
- **Xử lý bảng `raw.<table>` chưa tồn tại (ví dụ `fraud_check` có 0 dòng hoặc test chỉ đổ một tập con bảng):**
  - Khi bảng nguồn có 0 dòng (như `fraud_check` trong simulator, hoặc một bảng chưa phát sinh sự kiện ngày đầu go-live), Debezium không phát message nên Iceberg Sink (`auto-create-enabled = true`) chưa tạo bảng `raw.<table>`.
  - Bổ sung vào `macros/events_load.sql`: trước khi truy vấn `raw.<table>$snapshots`, kiểm tra tồn tại qua `adapter.get_relation(database=raw_relation.database, schema=raw_relation.schema, identifier=raw_relation.identifier)`. Nếu `none`, gọi macro `cdc_empty_events(type_map)` trả về bảng rỗng (`WHERE false`) có **đủ cột và đúng kiểu Trino** từ `type_map` cộng 11 cột metadata chuẩn của `cdc_flatten` (`op`, `is_deleted`, `source_lsn`, `source_ts`, `source_txid`, `source_snapshot`, `kafka_offset`, `kafka_ts`, `raw_snapshot_id`, `raw_committed_at`, `events_loaded_at`).
  - Nhờ đó: `events.fraud_check` và `core.stg_fraud_check` luôn được tạo đúng schema contract; khi dòng đầu tiên xuất hiện ở `raw.fraud_check` sau này, lần chạy incremental kế tiếp thấy `loaded` rỗng sẽ nạp trọn bộ từ đầu; `lake_dbt`, `metrics.py:_dbt_last_success`, và bài test hiện có (`test_recon_ibis_e2e.py`) đều xanh hoàn toàn.
- **Tầng `core` (`stg_<table>.sql`):**
  - Toàn bộ 11 bảng dùng đúng 1 dòng: `{{ cdc_dedup(ref('<table>'), cdc_primary_key('raw', '<table>')) }}`.
  - Giữ nguyên cột `op` (`'r'`, `'c'`, `'u'`, `'d'`), `is_deleted`, `source_lsn`, `source_ts`, `kafka_ts`, `raw_snapshot_id`. Khi một dòng bị `DELETE` (ví dụ gỡ `blocklist` hoặc sửa `gateway_status_map`), `cdc_flatten` đã tự lấy giá trị cột từ `before`, và `stg_<table>` giữ nguyên sự kiện `op = 'd'` để tầng `marts` dễ dàng lọc hoặc dựng lịch sử.
- **Đồng bộ `core/recon_capture_event.sql` với `test_mode = true`:**
  - `recon_capture_event.sql` `LEFT JOIN` trạng thái mới nhất của `core.stg_merchant_connector_account` theo `merchant_connector_id` và loại các dòng có `coalesce(mca.test_mode, false) = true`. Khi `stg_merchant_connector_account` rỗng (như trong `test_recon_ibis_e2e.py`), điều kiện `coalesce(..., false) = false` giữ nguyên hành vi cũ.
- **Kiểm tra hợp đồng trong `schema.yml`:**
  - `events/schema.yml`: `not_null` cho các cột khóa chính không nullable, `source_lsn`, `raw_snapshot_id`.
  - `core/schema.yml`: `not_null` cho các cột khóa chính không nullable + `source_lsn`; thêm CI uniqueness guard (`enabled: "{{ var('ci_guards', false) | as_bool }}"`) theo `(pk..., source_lsn)` cho cả 11 bảng mới (riêng `stg_blocklist` dùng `coalesce(profile_id, '')` vì `profile_id` nullable).

### 6.3 Giới hạn tài nguyên ở local và CI (Trino `3g` / CI `1280m`)

- Container Trino ở local trong `docker-compose.yml` được nâng từ `2g` lên `3g` kèm `-XX:MaxMetaspaceSize=512M` trong `infra/services/trino/jvm.config` (vì mức `2g` cũ từng chạm ngưỡng OOM cgroup khi chạy các model/test đối soát nặng trên `lake_dbt`), kết hợp `TOHAKU_DBT_THREADS=1` (mặc định sẵn trong `profiles.yml`) để Trino xử lý tuần tự ổn định.
- Ở nightly CI (`ci.compose.yml` + `infra/ci/trino-jvm.config`), Trino giới hạn `1280m` với `-Xmx768M` và `-XX:MaxMetaspaceSize=256M` cho bộ test tích hợp quy mô nhỏ.
- Thiết lập tạm thời ở local: `threads: 1` và giới hạn `3g` chỉ áp cho `docker-compose.yml` local; ở môi trường production, Trino chạy cluster có đủ bộ nhớ và tăng `TOHAKU_DBT_THREADS` (ví dụ `4–8`) qua biến môi trường.

---

## 7. Mở rộng Simulator (`simulator/`)

Giữ nguyên nguyên tắc cách ly: `simulator/` chỉ ghi vào PostgreSQL OLTP và `.data/` (thư mục `answers`), không import bất kỳ module nào của `pipelines/`.

### 7.1 Thực thể khởi tạo (`world/` → phát sự kiện `INSERT` tại `window_start`)

Trước khi chạy giờ đầu tiên của cửa sổ mô phỏng (và chỉ chạy khi `world_initialized(conn)` trả về `False`, tức `NOT EXISTS (SELECT 1 FROM merchant_account)` — tách hoàn toàn khỏi `resume_point()` để vẫn đúng ngay cả khi `initial_blocklist_count = 0`), simulator phát các sự kiện `insert` cho toàn bộ thực thể nền tại mốc **`window_start - 1 giây`** (`window_start - timedelta(seconds=1)`) trong **một transaction nguyên tử duy nhất** (gọi `sink.flush()` một lần sau khi ghi xong toàn bộ thực thể init) kèm `ON CONFLICT DO NOTHING`, bảo đảm nếu crash giữa chừng khi đang init thì rollback sạch và chạy lại không bao giờ bị trùng khóa.

> **Vì sao chọn `window_start - 1 giây` (tránh lỗi biên `Hour 0`):** `resume_point()` làm tròn xuống đầu giờ rồi cộng `1h`. Nếu thực thể init mang mốc `window_start` (`00:00:00`) và simulator crash giữa giờ đầu tiên (`Hour 0`) trước khi `Hour 0` commit, `resume_point()` sẽ đọc thấy `max(created_at) = window_start` → làm tròn + `1h` ra `window_start + 1h` và **bỏ sót toàn bộ `Hour 0`**. Đặt mốc init tại `window_start - 1 giây` làm tròn xuống `window_start - 1h`, cộng `1h` sẽ trả về **đúng `window_start`**, giúp chạy lại trọn vẹn `Hour 0`.

1. **`merchant_account` (32 dòng):**
   - 30 merchant thật từ `config/default.yaml` + **2 merchant test** mới khai báo trong `config/default.yaml` (cờ `is_test: true` trong config, lưu lượng ~20 đơn/ngày mỗi merchant, hành vi như merchant nhỏ, cấu hình connector `{kestrel: 0.55, heron: 0.45}` giống nhóm merchant nhỏ nên không phát sinh dòng Ibis trước khi bảng tham chiếu `merchant_profile` có mặt ở đợt sau).
   - Điền đủ cột `NOT NULL`: `merchant_id`, `organization_id = 'default_org'`, `primary_business_details = Jsonb([{"country": "VN", "business": industry}])`, `created_at`, `modified_at`, `default_profile = profile_id`, và `merchant_name = b'synthetic_merchant_name'` (bytes giả để kiểm tra CDC loại bỏ `BYTEA`).
2. **`business_profile` (32 dòng, 1/merchant):**
   - `profile_id`, `merchant_id`, `profile_name`, `is_auto_retries_enabled = true`, `max_auto_retries_enabled = 2`, `is_manual_retry_enabled = true`, `merchant_category_code = m.mcc`, `merchant_business_country = 'VN'`, `routing_algorithm` (bọc `Jsonb(...)` tỷ trọng định tuyến), `created_at`, `modified_at`.
3. **`merchant_connector_account` (tổng chính xác = `sum(len(m.connectors)) + len(sandbox_accounts)`):**
   - 2–3 tài khoản thật mỗi merchant (`status = 'active'`, `test_mode = false`, `disabled = false`, `connector_type = 'payment_processor'`, `connector_account_details = b'synthetic_connector_secret'`).
   - **3 tài khoản sandbox** (`test_mode = true`) gắn trên 3 merchant thật đầu tiên (`docs/05` §3.2), phát sinh ~30 attempt/ngày mỗi tài khoản (đơn test đi qua `merchant_connector_id` sandbox này).
4. **`gateway_status_map` (39 dòng):**
   - Xây trực tiếp từ `world/decline_codes.py`: mọi `DeclineCode` có `group != 'unmapped'` (13 mã × 3 connector = 39 dòng), đặt `flow = 'Authorize'`, `sub_flow = 'Default'`, `status = 'failure'`, `decision = 'retry'` nếu `retryable` ngược lại `'do_default'`, điền `unified_code`, `unified_message`, `error_category`, `standardised_code`, `description`, `user_guidance_message`, `created_at`, `last_modified`.
   - 2 mã `unmapped` mỗi connector **không** nạp vào `gateway_status_map`.
5. **`blocklist` (`initial_blocklist_count: 300`, cấu hình tường minh trong `default.yaml`):**
   - Sinh tất định đúng `initial_blocklist_count` (`300`) `fingerprint_id` bị chặn rải trên các merchant thật (`data_kind = 'payment_method'`, `profile_id = merchant.profile_id`, `created_at = window_start - 1 giây`).

### 7.2 Khách hàng và địa chỉ (`customers`, `address`)

- **Quản lý trạng thái khách hàng theo merchant (tất định theo RNG):**
  - Khoảng **20%** đơn là khách vãng lai (`payment_intent.customer_id = NULL`), sinh 1 dòng `address` mới cho đơn đó (`payment_id = pay_id`, `customer_id = NULL`, gắn vào `billing_address_id`).
  - Khoảng **80%** đơn thuộc khách có tài khoản: ~60% tổng đơn là khách quay lại (chọn từ tập khách đã tạo của merchant theo phân phối đuôi dài); khi khách xuất hiện lần đầu, phát `insert` vào `address` và `customers` (`customers.address_id = address_id`).
  - Khách quay lại dùng lại thẻ cũ (`fingerprint_id`) **80%** số lần.
  - Cột `address.country`: **95%** `VN` cho merchant nội địa; tỷ lệ nước ngoài cao hơn ở 5 merchant xuyên biên giới. Các cột `BYTEA` (`customers.name/email/phone`, `address.line1/zip/first_name/last_name/phone_number`) điền bytes giả vô hại trên một tỷ lệ dòng để bảo đảm dữ liệu OLTP giống thật và luôn kiểm chứng được chính sách lọc PII.

### 7.3 Vòng đời sau capture & bất thường OLTP (`docs/05` §4.6–§6)

Tất cả sự kiện phát sinh sau khi tạo đơn đều đi qua `EventQueue` hiện có (sắp theo thời gian mô phỏng `event.at`), đảm bảo thứ tự thời gian và tương thích hoàn toàn với `write_from` / `resume`:

1. **Chặn theo `blocklist` (`router_declined`):**
   - Trước khi gửi attempt sang connector, kiểm tra `(merchant_id, card.fingerprint_id)` có trong tập `blocklist` tại thời điểm `at` không. Nếu có, attempt chuyển thẳng sang `status = 'router_declined'` (không gọi connector, không retry).
2. **`captures` (`manual_multiple` — theo `docs/05` §4.6, §17 `OQ-04-15`, §19):**
   - Trong nhóm manual capture, tách ~2% tổng đơn sang `capture_method = 'manual_multiple'`.
   - Sau khi `authorized`, lên lịch 2–3 lần capture phân mảnh **luôn có tổng bằng đúng `amount`** (không sinh `captures.status = 'failed'` và không sinh trạng thái `partial_charged` / `partial_charged_and_chargeable` trên `payment_attempt` theo đúng `OQ-04-15`): mỗi lần phát `insert` vào `captures` (`status = 'started'`, `capture_sequence = 1, 2, ...`, `authorized_attempt_id = attempt_id`), sau 1–5 giây phát `update` `captures.status = 'charged'`, đồng thời cập nhật `payment_intent.amount_captured` (cộng dồn) và `payment_intent.status = 'partially_captured'`. Khi lần capture cuối hoàn tất, `payment_attempt.status` chuyển `'charged'` và `payment_intent.status` chuyển `'succeeded'`.
3. **`refund` (`docs/05` §5):**
   - Áp cho đơn đã capture thành công với xác suất nền **3%** (biến thiên theo MCC 1%–6%, cấu hình trong `default.yaml`), cộng thêm 60% của các đơn double charge.
   - Thời điểm tạo: 70% trong 1–7 ngày, 30% trong 8–30 ngày sau capture.
   - Số tiền: 70% hoàn toàn phần, 30% hoàn một phần (20–80%); 10% số đơn hoàn một phần phát sinh thêm lần hoàn thứ 2 (tổng không vượt `amount_captured`).
   - Vòng đời: `insert` `refund` với `refund_status = 'pending'`, `refund_type = 'regular_refund'`, `internal_reference_id`, `refund_reason` (từ tập mã kiểm soát), sau 0–2 ngày `update` sang `'success'` (98%, điền `connector_refund_id`, `refund_arn`) hoặc `'failure'` (2%, điền `refund_error_code`).
4. **`dispute` (`docs/05` §6):**
   - Áp cho đơn đã capture thành công với xác suất **0,3%**, cộng thêm 15% của các đơn double charge.
   - Mở sau 15–120 ngày kể từ lúc capture; chọn `connector_reason_code` theo từng connector (mỗi mã gắn nhóm lý do: gian lận, không nhận hàng, hàng không đúng mô tả, trùng tiền, chưa hoàn tiền, hủy thuê bao — và cờ `is_fraud` xác định nhóm gian lận).
   - 25% bắt đầu ở `dispute_stage = 'pre_dispute'`, `dispute_status = 'dispute_opened'` → sau 3–10 ngày: **cập nhật tại chỗ (`UPDATE`) trên cùng một `dispute_id`** (không tạo `dispute_id` mới), trong đó 60% chuyển `dispute_stage = 'dispute'` (tiếp tục vòng đời dưới), 40% chuyển `dispute_status = 'dispute_cancelled'`. Mọi bước chuyển trạng thái tiếp theo cũng `UPDATE` trên chính `dispute_id` đó.
   - 75% vào thẳng `dispute_stage = 'dispute'`, `dispute_status = 'dispute_opened'`, đặt `challenge_required_by = open_at + 7..14 ngày`:
     - 30% → `dispute_accepted` (trước hạn).
     - 60% → `dispute_challenged` (trước hạn), sau 30–75 ngày → `dispute_won` (35/60) hoặc `dispute_lost` (25/60).
     - 10% → `dispute_expired` (quá `challenge_required_by`).
   - **Phản hồi ngược vào `blocklist` (`docs/05` §3.6 & §6):** kích hoạt sau 1–3 ngày kể từ khi một dispute thuộc nhóm lý do có cờ gian lận (`is_fraud = true`) **mở ở giai đoạn `dispute`** (không chờ tới `dispute_lost`). Để chống race condition khi có nhiều dispute gian lận cùng thẻ xảy ra trong khoảng trễ 1–3 ngày:
     - Simulator duy trì tập `known_or_scheduled` theo đầy đủ bộ khóa `(merchant_id, fingerprint_id, profile_id)` ngay tại lúc lên lịch **và** kiểm tra lại tại thời điểm emit trong `engine.py` trước khi phát `INSERT` vào `blocklist` (kết hợp `ON CONFLICT DO NOTHING` nếu cần khi insert), bảo đảm không bao giờ vi phạm `UNIQUE (merchant_id, fingerprint_id, profile_id)`.
5. **Các bất thường OLTP khác (`docs/05` §4.7–§4.8):**
   - Trong `config/default.yaml`, các tỷ lệ bất thường được khai báo dạng **xác suất trên mỗi đơn / mỗi attempt** (không phụ thuộc độ dài cửa sổ chạy, hiệu chỉnh tương ứng mục tiêu năm của `docs/05` ở quy mô ~1,095 triệu đơn/năm):
     - `integrity_failure_rate` (~`50 / 1_095_000` mỗi attempt): chuyển attempt thành `integrity_failure`.
     - `double_charge_rate` (~`500 / 1_095_000` mỗi đơn capture thành công, không bị chặn): sinh **2 `payment_intent` khác nhau** (`docs/05` §4.7 — cùng `merchant_id`, cùng khách/vãng lai, cùng `fingerprint_id`, cùng `amount` và `currency`, cách nhau 2–60 giây, cả hai đều đạt `charged`; đơn thứ hai chỉ lên lịch từ đơn đã capture không bị blocklist và đi thẳng tới kết quả `charged`, không bốc thăm decline ngẫu nhiên). Theo đúng `docs/05` §4.7, hệ quả trên đơn thứ hai là **loại trừ nhau** (tổng 100%): 60% sinh `refund` trong 1–5 ngày, 15% sinh `dispute` sau 15–60 ngày, 25% không ai phát hiện. Bộ đếm `double_charges` trong `answers` đếm theo **số cặp**.
     - `heron_rollback_rate` (~`100 / 380_000` mỗi attempt Heron đạt `charged`): sau 1–30 phút phát `UPDATE` lùi trạng thái attempt từ `charged → authorized` và `payment_intent.status → requires_capture`, giữ nguyên `amount_captured`, cập nhật `modified_at = thời điểm lùi trạng thái`; không lên lịch `refund` hoặc `dispute` trên attempt đã bị rollback.
   - Zombie auth & hung attempt: giữ nguyên hành vi đã có trong `lifecycle.py`.
6. **`fraud_check`:** không phát sự kiện từ simulator.

### 7.4 `writers/postgres.py`, `settle/plan.py`, `checks/report.py` & `writers/answers.py`

- `writers/postgres.py`:
  - `TABLES`: mở rộng đủ 13 bảng (`truncate()` và `count_rows()` bao gồm cả 13 bảng).
  - `ENUM_CASTS`: khai báo đầy đủ cặp `(table, column) -> PostgresEnum` cho cả 13 bảng (bao gồm `("captures", "currency")`, `("refund", "currency")`, `("dispute", "dispute_currency")`, và `CaptureStatus`, `RefundType`, `RefundStatus`, `DisputeStage`, `DisputeStatus`, `ConnectorType`, `ConnectorStatus`, `BlocklistDataKind`, `CountryAlpha2`, `FraudCheckType`, `FraudCheckStatus`, `ApiVersion`, `MerchantStorageScheme`, `ReconStatus`; lưu ý `fraud_check.last_step` là `VARCHAR(64)`, không phải enum PostgreSQL). Cùng với `JSON_COLUMNS` (cho các cột `JSON`/`JSONB`), cả hai bảng ánh xạ đều được test tự động đối chiếu 1-1 với `information_schema.columns` của PostgreSQL (`data_type = 'USER-DEFINED'` kèm kiểm tra guard mảng enum nếu có; và `data_type IN ('json', 'jsonb')`).
  - `_adapt()`: chỉ bọc `datetime` (UTC) và giữ nguyên xử lý kiểu Python khác (`bytes` map thẳng `BYTEA`, `list` giữ nguyên cho mảng Postgres thật nếu có); mọi giá trị `JSON`/`JSONB` như `primary_business_details` hay `routing_algorithm` phải được caller bọc tường minh bằng `Jsonb(...)` (hoặc ánh xạ qua tập `JSON_COLUMNS` tường minh).
  - `resume_point()` và tính nhất quán theo giờ mô phỏng:
    - `engine.py` thực thi toàn bộ bảng trong một giờ mô phỏng `[H:00, H+1:00)` trên **cùng một transaction PostgreSQL** duy nhất và chỉ `sink.flush()` (`commit`) một lần ở cuối giờ; `resume_point()` tính `greatest(...)` trên **tất cả 8 bảng có ghi theo thời gian mô phỏng** (`max(modified_at)` của `payment_intent`, `payment_attempt`, `captures`, `refund`, `dispute`, `customers`, `address`, và `max(created_at)` của `blocklist`), làm tròn xuống đầu giờ rồi `+ 1h` — nhờ đó triệt tiêu hoàn toàn rủi ro trùng khóa giữa các sự kiện cùng mili-giây hoặc lệch timestamp giữa các bảng khi crash.
    - Hai bất biến bắt buộc phải giữ:
      1. Mọi `sink.write()` trên 8 bảng ghi theo thời gian **phải** đặt `modified_at = event.at` (và `created_at = event.at` cho `blocklist`).
      2. Toàn bộ state sinh dữ liệu / chống trùng lặp (`known_or_scheduled` của `blocklist`, trạng thái `customers`) **phải** được dựng 100% trong bộ nhớ khi replay từ `start` với cùng `seed`, **tuyệt đối không query DB** trong lúc replay (nên mọi sự kiện tương lai trong `EventQueue` được tái tạo y nguyên, chỉ bỏ qua `sink.write()` cho sự kiện có `at < write_from`; khối `world init` kiểm tra độc lập bằng `world_initialized(conn)` chứ không phụ thuộc `write_from is None`).
- `settle/plan.py`: loại các attempt thuộc tài khoản sandbox (`merchant_connector_account.test_mode = true`) khi lập kế hoạch settlement Ibis (khớp với `core/recon_capture_event.sql`). Giả định các merchant `is_test` không dùng connector `ibis` phải được biến thành **assert tường minh** trong `settle/plan.py` và `test_config.py` để báo lỗi ngay nếu cấu hình thay đổi về sau.
- `checks/report.py`: loại các đơn thuộc `is_test` merchant và tài khoản sandbox `test_mode = true` khi kiểm tra các chỉ số sản xuất (`orders`, `connector_first_share`, `approve_rate`, `network_shares`, `currency_shares`), xác nhận dữ liệu `is_test` / `test_mode` có phát sinh (`> 0`), và tách việc kiểm tra các bảng/bộ đếm mới thành **2 lớp độc lập**:
  - **Lớp 1 (toàn vẹn ghi xuống DB):** số đếm đọc từ PostgreSQL so với bộ đếm thực tế trong `expected_stats.json` phải **khớp chính xác (`tolerance = 0`)**.
  - **Lớp 2 (độ đúng phân phối theo cấu hình):** tỷ lệ `manual_multiple`, `refund`, `dispute`, `double_charge` đọc từ PostgreSQL phải so với tham số xác suất của **`cfg` đang chạy** (hỗ trợ đồng thời cấu hình chuẩn lẫn cấu hình test profile nhanh); riêng các sự kiện hiếm (`dispute`, `double_charge`) dùng ngưỡng theo độ lệch chuẩn Poisson `max(abs_floor, 4 * sqrt(expected))` thay vì tolerance tương đối `5%`.
- `writers/answers.py`:
  - `EventCounter` tự động ghi đủ mọi bảng vào `event_counts.csv`.
  - `expected_stats.json` phản ánh nhóm đơn sản xuất (loại trừ `is_test` và `test_mode`), bổ sung bộ đếm `captures`, `refunds`, `disputes`, `double_charges` (đếm cặp), và `blocklist_added` (chỉ đếm các dòng thêm động sau init, tách riêng với `initial_blocklist_count = 300`).

---

## 8. Kế hoạch kiểm thử và tiêu chí nghiệm thu

### 8.1 Unit tests

- **Debezium (`pipelines/ingestion/debezium/tests/unit/`):**
  - `test_policy.py`: xác nhận đủ 13 bảng (+ `cdc.heartbeat`), tổng số cột khớp `docs/04` (487 cột), kiểm tra `blocklist` có `keys == ()` và `message_keys == ('merchant_id', 'fingerprint_id', 'profile_id')`, không có cột `BYTEA`/`JSON`/`JSONB`/secret nào `include: true`.
  - `test_connector.py`: `table.include.list`, `output_topics`, và `message.key.columns` tự sinh đúng cho 13 bảng; đồng thời xác nhận `payments.json` không ghi đè `unavailable.value.placeholder` (giữ nhất quán với hằng số `'__debezium_unavailable_value'` trong `cdc_flatten.sql`).
  - `test_source.py`: kiểm tra 3 trạng thái publication (`exact`, `upgradeable`, `incompatible`).
- **Lake / Dagster (`pipelines/orchestration/dagster/tests/unit/`):**
  - `test_sources.py`: `SOURCE_TABLES` nạp đủ 13 bảng với đúng khóa chính.
  - `test_type_map.py`: chạy `gen-type-map.py` trên đủ 13 file `.avsc`, xác nhận `refund.refund_error_code` có `toast: fail`, không có cột TOAST nào bị bỏ sót.
  - `test_sink_template.py`: `render.sh` sinh đủ 13 topic, 13 `iceberg.tables` và 13 `route-regex`.
- **Simulator (`simulator/tests/unit/`):**
  - Khởi tạo tất định đúng `32` `merchant_account`, `32` `business_profile`, đúng `sum(len(m.connectors)) + len(sandbox_accounts)` `merchant_connector_account` (gồm 3 `test_mode=true`), `39` dòng `gateway_status_map`, và đúng `300` (`initial_blocklist_count`) dòng `blocklist`.
  - Kiểm tra vòng đời `customers`/`address`, `captures` (`manual_multiple`), `refund` (full/partial/2nd/failure), `dispute` (`pre_dispute` → `dispute` trên cùng `dispute_id` → các trạng thái kết thúc + phản hồi `blocklist` không trùng lặp khi hai dispute gần nhau), `router_declined`, double charge, status rollback Heron, và tính tất định cùng `seed`.
  - Test đối chiếu cả `ENUM_CASTS` (`data_type = 'USER-DEFINED'` kèm kiểm tra mảng enum nếu có, đồng thời xác nhận `fraud_check.last_step` không nằm trong `ENUM_CASTS`) và `JSON_COLUMNS` (`data_type IN ('json', 'jsonb')`) với `information_schema.columns` của PostgreSQL cho cả 13 bảng; kèm assert cấu hình `is_test` merchant không dùng `ibis`.
  - **Test tương đương khi `resume`**: so sánh chạy liền một mạch với chạy có crash rồi `resume` cùng `seed` ở cả **3 kịch bản bắt buộc**: (a) crash ngay sau khi commit init (giữa `Hour 0`, trước khi commit `Hour 0`, gồm cả trường hợp `initial_blocklist_count = 0`), (b) crash giữa một giờ mô phỏng bất kỳ ngay giữa các sự kiện trùng timestamp (rollback transaction dở dang), và (c) **crash giữa lúc đang init** (trước khi transaction init commit → rollback sạch, `world_initialized(conn) == False`, lần chạy tiếp theo hoàn tất init và cửa sổ giống hệt); kết quả DB toàn bộ 12 bảng (gồm `customers`, `address`, `blocklist` và sự kiện tương lai) phải giống hệt nhau.

### 8.2 Integration tests & Nghiệm thu toàn tuyến

1. **Privacy canary test (`test_privacy.py` — chạy trên fixture `streaming` cô lập riêng, không dùng chung topic, replication slot, publication hay namespace với Lake E2E):** sinh canary **tự động từ `policy.tables` trên toàn bộ 13 bảng** (bao gồm cả `payment_intent` và `payment_attempt` để chống regression), thực hiện đủ chuỗi **`INSERT → UPDATE → DELETE`** trên dòng canary để kiểm chứng `column.include.list` lọc sạch cả **`before` image** (phát sinh do `REPLICA IDENTITY FULL`) lẫn `after` image; phân nhánh cách tạo payload canary theo `pg_type` (`BYTEA`, `JSON`/`JSONB`, `ARRAY`, `VARCHAR`/`TEXT`; mọi cột kiểu khác đều chỉ kiểm tra vắng mặt trong schema), quét raw wire bytes, hex, **cả 3 vị trí căn lề base64** (hoặc decode trước khi tìm) trong Kafka, Avro payload, Apicurio Registry schema và logs; trong bài test Lake E2E xác nhận schema các bảng `raw.*` trên Iceberg không chứa bất kỳ cột `include: false` nào.
2. **Debezium bootstrap upgrade, snapshot, streaming, `DELETE`, TOAST & `fraud_check` smoke test:**
   - **Bootstrap upgrade (`test_source_bootstrap.py`):** tạo trước publication cũ chỉ gồm 2 bảng (`payment_intent`, `payment_attempt`, `cdc.heartbeat`), chạy `tohaku-cdc bootstrap` với policy 13 bảng → xác nhận nâng publication thành công (`ALTER PUBLICATION ... ADD TABLE`), đủ `GRANT SELECT` và `REPLICA IDENTITY FULL` (`relreplident = 'f'`) trên cả 13 bảng.
   - Xác nhận cả 13 bảng đều đi qua Debezium vào Kafka đúng schema Avro.
   - Chèn 1 dòng thật vào `fraud_check` để xác minh đường ống `CDC → raw → events → core` hoạt động dù simulator để 0 dòng.
   - Thực hiện `DELETE` trên `blocklist` và xác nhận `events.blocklist` + `core.stg_blocklist` giữ đúng sự kiện `op = 'd'` với đủ khóa `(merchant_id, fingerprint_id, profile_id)` lấy từ `before`; đồng thời trong bài test Lake E2E xác nhận trạng thái hiện hành dựng từ `core.stg_blocklist` (`ORDER BY source_lsn DESC, kafka_offset DESC`, `WHERE NOT is_deleted`) khớp 1-1 với bảng `public.blocklist` trong PostgreSQL (dùng `IS NOT DISTINCT FROM` cho cột `profile_id` nullable).
   - **TOAST test trên `refund.refund_error_code` tách 2 ca tất định:**
     - *Ca 1 (CDC integration với `REPLICA IDENTITY FULL`):* `UPDATE` một cột khác của dòng `refund` có `refund_error_code` kích thước lớn (> TOAST threshold) mà không chạm vào `refund_error_code` → bắt buộc giá trị thật đi qua đầy đủ tới Kafka → `raw` → `events.refund` và **không** được xuất hiện `__debezium_unavailable_value`.
     - *Ca 2 (dbt / Trino `toast: fail` contract test trên namespace cô lập):* chạy trong **namespace Iceberg cô lập (`schema_prefix = test_<run_id>_`)** (`dbt` source đọc raw theo `{{ var('schema_prefix', '') }}raw` và fixture tự động drop/dọn toàn bộ namespace `test_<run_id>_*` sau khi teardown để không bao giờ chạm bảng E2E), đưa trực tiếp giá trị `'__debezium_unavailable_value'` vào `test_<run_id>_raw.refund` → model `events.refund` **bắt buộc fail** rõ ràng với thông báo `refund.refund_error_code: unavailable TOAST value`.
3. **E2E toàn tuyến ở local với cấu hình test nhanh:**
   - Dùng một cấu hình test profile riêng với **`seed` cố định** (nén độ trễ: refund 0–1 ngày, dispute mở 1–2 ngày, `pre_dispute` 1 ngày, challenge 1–2 ngày, blocklist feedback 0–1 ngày; tăng tỷ lệ bất thường) chạy trên cửa sổ 7–10 ngày trên `oltp_test` (kích hoạt init entities + post-capture events) → Debezium → Kafka → Iceberg Sink → `raw.*` (13 bảng) → `lake_dbt` (`dbt build --vars '{ci_guards: true}'`) → `events.*` và `core.stg_*` (13 bảng).
   - Assert số dòng tối thiểu `> 0` (tất định theo `seed` cố định, không flaky) cho toàn bộ 12 bảng simulator (và `0` dòng hoặc smoke row riêng cho `fraud_check`) cùng đầy đủ trạng thái vòng đời (`captures`, `refund`, chuyển trạng thái `dispute`, `blocklist` thêm động, `router_declined`, `integrity_failure`, `double_charge`, `status_rollback`).
   - Chạy `tohaku-cdc reconcile` xác nhận `missing = 0, extra = 0, mismatched = 0` trên cả 13 bảng (bao gồm so khớp `blocklist` sau `DELETE`).
   - Xác nhận `ruff check` và `ruff format --check` sạch trên toàn bộ code thay đổi.
