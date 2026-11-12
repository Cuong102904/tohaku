# Thiết kế: tổ chức lại lớp ingest thành raw → events → core, khử trùng chuyển sang core

- **Ngày:** 2026-11-07
- **Trạng thái:** bản nháp, chờ người yêu cầu duyệt. Đã chốt 2026-11-07: `raw` giữ vĩnh viễn; tên lớp `raw → events → core → marts`; cách nạp tăng dần D (đọc theo snapshot Iceberg, §4.2); chưa chạy production nên **dựng lại hoàn toàn**, không migrate dữ liệu (§14). Spike S1, S2, S3 đã chạy (§8).
- **Quyết định nền:** `docs/decisions/006-tech-stack-lakehouse.md`, phần thay thế ở `docs/decisions/009-lake-layers-raw-events-core.md` (lúc đầu sửa tại chỗ trong 006 ngày 2026-11-07, tách ra 009 ngày 2026-11-13), `008`.
- **Thay thế một phần:** `2026-11-06-bronze-iceberg-ingest-design.md`. Spec cũ **không bị sửa**; các mục nó bị thay được liệt kê ở §2. Mọi thứ không nằm trong §2 vẫn theo spec cũ.
- **Quy ước nhãn:** **[chốt]** = người yêu cầu đã nói rõ. **[phán đoán]** = tôi (người viết spec) chọn, có thể đổi. **[chưa kiểm]** = chưa có bằng chứng, cần spike (§8).

## 1. Mục đích

Thiết kế bronze hiện tại chạy đúng nhưng mang nhiều cơ chế chỉ để bù cho một lựa chọn: `_raw` chỉ giữ 3 ngày, còn bảng `cdc_<bảng>` vừa là nơi lưu lịch sử vĩnh viễn vừa là nơi khử trùng. Hệ quả đã ghi trong "Findings" của spec cũ:

- Khử trùng bằng anti-join giới hạn theo `source_ts_ms` (`insert_only.sql`) và cửa sổ lịch 3 ngày.
- `full_refresh` bị khóa vì `_raw` không còn đủ lịch sử để dựng lại.
- Xóa `_raw` phải qua anti-join và hai chốt chặn (fail-closed khi dbt cũ).
- Các check `raw_to_bronze_lag`, `raw_unloaded` (quét không giới hạn) tồn tại chủ yếu để canh khoảng hở giữa hai bảng.
- Lỗi flatten hoặc ép kiểu phát hiện sau hơn 3 ngày thì không sửa được phần cũ.

Hướng mới: **`raw` là nguồn sự thật bất biến giữ vĩnh viễn; `events` chỉ là bản flatten dựng lại được; khử trùng kỹ thuật là bước đầu của `core`.** Mục tiêu là bỏ các cơ chế bù trừ ở trên mà vẫn đúng một lần ở đầu ra, và chạy lại được khi logic sai. **[chốt]** (hướng chung, qua trao đổi 2026-11-07; chi tiết bên dưới là phán đoán trừ khi ghi khác.)

**Mục tiêu**

- Giữ được **một bản envelope bất biến** đủ lâu để chạy lại bất kỳ bước nào phía sau mà không cần Kafka.
- Bronze flatten và ép kiểu, **không mất sự kiện, không khử trùng**; dựng lại hoàn toàn từ `_raw` bằng một lệnh.
- Khử trùng kỹ thuật theo `(pk, source_lsn)` ở đầu silver, có tính xác định, tách khỏi việc chọn phiên bản.
- Giảm số cơ chế vận hành: bỏ anti-join incremental, cửa sổ lịch, fail-closed expire, check bù khoảng hở.
- Đồng bộ với 009 mục 4 (thay 006 mục 3.7): định danh cần dùng được tokenization thay vì xóa (§7).

**Không phải mục tiêu**

- Silver đầy đủ (trạng thái hiện tại, lịch sử, SCD2): lát sau. Chỉ định nghĩa **hợp đồng** của bước khử trùng đầu tiên (§5).
- Triển khai tokenization: cần tài liệu kiểm kê PII và spec riêng (§7 chỉ chốt ranh giới và ghi những gì đã biết).
- Đổi sink, đổi Debezium, đổi `time.precision.mode`, thêm bảng ngoài hai bảng hiện có.
- Real-time dưới phút, HA, phân quyền theo cột.

**Điều làm thiết kế này thất bại dù chạy được:** bronze mất hoặc nhân đôi sự kiện so với `_raw`; silver nhận dòng trùng; sửa logic flatten mà không dựng lại được phần cũ; `_raw` bị xóa trước khi có ai nhận ra logic sai; định danh dạng rõ (chưa tokenization) nằm trong lake khi 009 mục 4 yêu cầu khác.

## 2. Quan hệ với spec cũ

| Mục spec cũ | Thay đổi |
|---|---|
| §2 kiến trúc (3 vai trò, `_raw` ngắn ngày) | Thay bằng §3 dưới đây |
| §4.1 "Retention dữ liệu: 3 ngày" | Thay bằng §4.1 dưới đây |
| §4.2 khóa duy nhất `(pk, source_lsn)`, chiến lược insert-only, watermark | `events` không còn khóa duy nhất; nạp theo D (§4.2) |
| Tên `bronze`, `silver`, `gold`, `cdc_<bảng>`, `cdc_<bảng>_raw`, cột `received_at`, `source_ts_ms` (006, spec cũ) | `raw`, `events`, `core`, `marts`; bảng `<bảng>`; cột `kafka_ts`, `source_ts` (§3.1) |
| §6 lịch 10 phút trên 3 partition, `optimize_raw/bronze`, `expire` fail-closed | Thay bằng §6 dưới đây |
| §6 asset check `no_duplicate_key`, `raw_to_bronze_lag`, `raw_unloaded` | Đổi chỗ hoặc bỏ, xem §6 |
| §7 IC-06, IC-08, IC-11, IC-14 | Đổi kỳ vọng, xem §9 |
| Findings: "Full refresh mâu thuẫn với retention", "Lịch dbt chạy 3 ngày", "Insert-only không dùng MERGE", "Anti-join giới hạn theo `source_ts_ms`" | Không còn áp dụng sau khi triển khai spec này |
| §3 thành phần, §4.1 cột `_raw`, §5 sink, §10 rủi ro RustFS | **Giữ nguyên** |

## 3. Kiến trúc

```
Kafka (Avro)
   │  Iceberg Kafka Connect sink (cấu hình spec cũ §5, đổi tên bảng đích)
   ▼
raw.<bảng>      envelope Debezium nguyên văn, append-only, BẤT BIẾN, giữ vĩnh viễn;
   │            có thể chứa bản trùng kỹ thuật; partition days(kafka_ts)
   │  dbt: flatten + ép kiểu, KHÔNG khử trùng; nạp tăng dần theo snapshot của raw (D)
   ▼
events.<bảng>   phẳng, mỗi sự kiện một dòng, vẫn chứa bản trùng; partition days(source_ts)
   │  dbt: bước 1 = khử trùng kỹ thuật (pk, source_lsn); bước 2 = trạng thái hiện tại (lát sau)
   ▼
core.stg_<bảng> → core (lát sau) → marts (lát sau)
```

| Lớp (schema) | Chức năng | Thành phần | Không làm gì |
|---|---|---|---|
| `raw` | Nguồn sự thật bất biến | sink → `raw.<bảng>` | Không biến đổi, không khử trùng, không bị sửa |
| `events` | Cấu trúc hóa: mỗi thay đổi một dòng, đã ép kiểu | dbt → `events.<bảng>` | Không khử trùng, không lọc, không đổi tên theo nghiệp vụ |
| `core` | Dữ liệu tin được: khử trùng, trạng thái hiện tại, lịch sử, SCD2, settlement | dbt → `core.stg_<bảng>` (lát này) | Không chọn phiên bản theo nghiệp vụ ở bước `stg_` |
| `marts` | Phục vụ dashboard, đối soát, DS (lát sau); semantic layer, nếu có, đứng trên `marts`, không phải một schema bảng | | |

`dq` và `ml` giữ nguyên. Tương ứng thuật ngữ medallion khi giải thích với khách: raw+events ≈ bronze, core ≈ silver, marts ≈ gold. **[chốt]** (tên lớp).

### 3.1 Quy ước tên

| Đối tượng | Tên | Ai đóng dấu |
|---|---|---|
| Bảng | tên bảng nguồn, không hậu tố: `raw.payment_intent`, `events.payment_intent`, `core.stg_payment_intent` | |
| `kafka_ts` (thay `received_at`) | timestamp của record Kafka, sink gắn bằng `InsertField$Value`; cột partition của `raw` | Kafka |
| `source_ts` (thay `source_ts_ms`) | thời điểm giao dịch commit ở Postgres, kiểu `timestamp(6)`; cột partition của `events` | Postgres |
| `raw_snapshot_id`, `raw_committed_at` | snapshot của `raw` mà dòng đến từ và lúc snapshot đó commit; mốc đọc của bước raw → events | Iceberg (sink commit) |
| `events_loaded_at` (thay `loaded_at`) | lúc dbt ghi dòng vào `events` | dbt |
| `kafka_offset`, `source_lsn`, `source_txid`, `source_snapshot`, `op`, `is_deleted` | giữ nguyên | |

Quy tắc: tiền tố là bảng nguồn của mốc (`raw_…`) hoặc bảng đang ghi (`events_loaded_at`); lớp sau lọc theo `<lớp ngay trên>_loaded_at`. **[phán đoán]** (tên cột; tên lớp đã chốt). Test tách namespace theo run: `test_<run_id>_raw`, `test_<run_id>_events`, `test_<run_id>_core` (biến dbt `schema_prefix`, §6).

## 4. Mô hình bảng

### 4.1 `raw.<bảng>`

Cột (`before`, `after`, `source`, `op`, `_kafka`, ...), kiểu, `read_committed`, xử lý tombstone: **giữ nguyên spec cũ §4.1 và §5**, trừ tên bảng, tên cột `received_at` → `kafka_ts`, và retention:

- **Giữ vĩnh viễn thay vì 3 ngày.** Không có job `DELETE` nào trên `raw`, không anti-join, không fail-closed. **[chốt]**
- Bảo trì chỉ gồm optimize file và expire **snapshot/metadata**, không đụng dữ liệu hiện hành.
- **Thời gian giữ snapshot của `raw` và `events`: 7 ngày**, bằng mức tối thiểu mặc định của Trino (`iceberg.expire-snapshots.min-retention`), nên bỏ hai dòng `SET SESSION` trong `maintenance.py`. Con số phải lớn hơn độ trễ tệ nhất của dbt, vì mốc nạp (§4.2) là một snapshot: snapshot bị expire thì lần nạp sau lỗi. **[phán đoán]**
- **Không bao giờ có delete file trong `raw`.** Hàm `table_changes` của Trino không hỗ trợ snapshot chứa delete file (tài liệu Trino 484). Sink append-only và ta không xóa `raw` nên điều này đúng hôm nay; một check (§6) giữ nó đúng. Hệ quả cho PII: xóa theo yêu cầu quyền riêng tư trên `raw` sẽ phá cách nạp D, nên xử lý PII đứng **trước** `raw` (§7).
- Dữ liệu bất biến và vĩnh viễn nghĩa là bất cứ thứ gì lọt vào `raw` đều ở lại, kể cả định danh cá nhân; xóa sẽ phải viết lại file. Đây là lý do của §7.
- Chi phí lưu trữ tăng không giới hạn: theo dõi dung lượng RustFS; zstd và optimize partition cũ là cách giảm.
- Sink append-only (issue 17542), giao hàng at-least-once (bug khôi phục 17637, 18067, 15293 còn mở): `raw` có thể chứa bản trùng, chấp nhận được.

### 4.2 `events.<bảng>`

| Điểm | Quy định |
|---|---|
| Nội dung | Mỗi dòng `raw` thành đúng một dòng `events`. `op = d` lấy cột từ `before`, các `op` khác từ `after`. Cột nguồn giữ tên gốc Hyperswitch. |
| Cột phụ | `op`, `is_deleted`, `source_lsn`, `source_ts`, `source_txid`, `source_snapshot`, `kafka_offset`, `kafka_ts`, `raw_snapshot_id`, `raw_committed_at`, `events_loaded_at`. |
| Ép kiểu | Giữ bảng ánh xạ cột → kiểu đích sinh từ registry (`cdc_type_map`) cộng test so với registry. `MicroTimestamp` → `timestamp(6)`, decimal đúng scale. **[chốt]** |
| Khử trùng | **Không.** Bản trùng ở `raw` thì cũng trùng ở `events`. |
| Partition | `days(source_ts)`. |
| Dựng lại | `full_refresh` luôn hợp lệ vì `raw` vĩnh viễn; bỏ khóa `allow_full_refresh`. |

**Cách nạp tăng dần: D (đọc theo snapshot Iceberg).** **[chốt]** Mỗi lần chạy:

1. `end_id` = snapshot mới nhất của `raw.<bảng>` (bảng `"<bảng>$snapshots"`, mới nhất theo `committed_at`).
2. Lần đầu hoặc `--full-refresh`: đọc toàn bộ `raw`, mọi dòng mang `raw_snapshot_id = end_id` và `raw_committed_at` = lúc `end_id` commit.
3. Lần sau: `start_id` = `raw_snapshot_id` của dòng có `raw_committed_at` lớn nhất trong `events`; đọc `TABLE(iceberg.system.table_changes(schema_name, table_name, start_snapshot_id => start_id, end_snapshot_id => end_id))`, mỗi dòng mang `_change_version_id` làm `raw_snapshot_id` và `_change_timestamp` làm `raw_committed_at`; flatten rồi append. Không có snapshot mới thì thêm 0 dòng, không lỗi.
4. Mốc nằm trong chính `events`, ghi cùng câu `INSERT` với dữ liệu nên nguyên tử. Nếu `start_id` không còn trong `$snapshots` của `raw`, dừng với thông báo rõ và hướng dẫn chạy `dbt run --full-refresh` (không tự full refresh).

Mốc theo thứ tự commit chứ không theo giá trị trong dòng, nên dòng sink commit muộn với `kafka_ts` cũ vẫn được nạp. Bằng chứng ở §8 (S1). Id snapshot của Iceberg là số ngẫu nhiên không tăng dần, vì thế cần cả `raw_committed_at` để sắp thứ tự.

Không dùng `DebeziumTransform` của sink và không đặt `time.precision.mode=connect` (lý do ở spec cũ §4.1).

**Flatten chịu cột mới (S2).** Khi nguồn thêm cột nullable, sink thêm cột vào `after` ngay, nhưng vào `before` chỉ khi có event có `before` khác null. `cdc_flatten` phải đọc `before."<cột>"` chỉ khi cột có trong struct `before` của `raw` (kiểm bằng `information_schema`/`DESCRIBE` lúc chạy), nếu không thì `NULL`. Nếu không, dbt lỗi `INVALID_COLUMN_REFERENCE`.

## 5. Khử trùng kỹ thuật và hợp đồng core

**Khử trùng kỹ thuật** loại các dòng giống hệt do at-least-once (Debezium restart, retry của sink, replay `replay.sh`). Khác với chọn phiên bản:

| | Khử trùng kỹ thuật | Chọn phiên bản / trạng thái hiện tại |
|---|---|---|
| Khóa | `(pk kép, source_lsn)` | `pk kép`, lấy `source_lsn` lớn nhất |
| Tính chất | Xác định, chạy lại cho cùng kết quả, không cần hiểu nghiệp vụ | Gần nghiệp vụ, xử lý `op = d`, snapshot |
| Chỗ làm | **Bước đầu của `core`** | `core` (lát sau) |

- Model `core.stg_<bảng>`: `row_number() OVER (PARTITION BY pk..., source_lsn ORDER BY kafka_ts, kafka_offset) = 1` trên `events.<bảng>`. **[chốt]** (nơi đặt); dạng `view` hay `table` là **[phán đoán]**: giữ `view` theo số đo S3 (§8), đổi sang `table` khi một lần đọc view vượt ~10 giây.
- Pk kép bắt buộc (`payment_id, merchant_id` và `attempt_id, merchant_id`), vì các dòng `op = 'r'` của snapshot dùng chung một `source_lsn`.
- Spec này chỉ làm `stg_` và test của nó, **không** làm trạng thái hiện tại hay SCD2.
- Lớp sau đọc `events` theo `events_loaded_at` của lớp ngay trên kèm cửa sổ lùi nhỏ (thực hành phổ biến, nguồn ở phần trao đổi 2026-11-08); chưa làm ở lát này vì `stg_` là view.
- **`duplicate_rate`** (`events` so với `stg_`): chỉ cảnh báo, không fail.

## 6. Dagster và vận hành

**Giữ:** cấu hình sink (`read_committed`, `errors.tolerance=none`, `topics` liệt kê rõ), `replay.sh`, check `sink_lag`, `delete_has_payload`, generator `cdc_type_map`, preflight `REPLICA IDENTITY FULL`, guard một run dbt tại một thời điểm (hai run chồng nhau đều đọc cùng `start_id` và nạp đôi).

**Bỏ hoặc đổi:**

| Hiện tại | Thay bằng | Lý do |
|---|---|---|
| Partition ngày Dagster, biến `received_window_*`, lịch 3 ngày | Một asset không partition, lịch `*/10`; nạp theo D | Mốc là snapshot, không có cửa sổ |
| `insert_only.sql` | Bỏ | Khử trùng đã chuyển về `core` |
| `optimize_raw`, `optimize_bronze`, `expire` | **Một job `maintenance`**: optimize partition ngày cũ của `raw` và `events`, rồi expire snapshot 7 ngày | Cùng thao tác Iceberg |
| Xóa `raw` quá 3 ngày, `check_raw_retention`, `RawRetentionBlocked`, `unloaded_raw_sql`, `newest_doomed_sql` | Bỏ | `raw` vĩnh viễn |
| `raw_to_bronze_lag`, `raw_unloaded` | `raw_to_events_lag`: lúc commit của snapshot mới nhất của `raw` trừ `max(raw_committed_at)` của `events` < 20 phút. Bỏ `raw_unloaded` | Snapshot đã đảm bảo không bỏ sót |
| `no_duplicate_key` trên bảng sạch | Chuyển sang `core.stg_<bảng>` | `events` giữ trùng có chủ đích |
| (mới) | `events_watermark_valid`: `max(raw_snapshot_id theo raw_committed_at)` còn trong `"<bảng>$snapshots"` của `raw` | Báo trước khi lần nạp sau lỗi vì snapshot bị expire |
| (mới) | `raw_has_no_delete_files`: `"<bảng>$files"` của `raw` không có dòng `content <> 0` | `table_changes` không hỗ trợ delete file |
| (mới) | `duplicate_rate` (chỉ cảnh báo) | §5 |

Biến dbt `schema_prefix` thay biến `schema`: schema của model/source = `schema_prefix` + `raw`/`events`/`core`; sản xuất để trống, test đặt `test_<run_id>_`. Khóa asset Dagster: `raw/<bảng>` (source ngoài), `events/<bảng>`, `core/stg_<bảng>`.

## 7. PII: ranh giới của spec này

009 mục 4 (thay 006 mục 3.7) yêu cầu tokenization xác định cho **định danh cần dùng** (gian lận, đối soát), loại hẳn cột bí mật, không tokenization cột đã mã hóa ở tầng ứng dụng. Câu hỏi "cần tokenization cái gì, và dữ liệu vào lake đã mã hóa chưa" **chưa trả lời được từ tài liệu hiện có**, nên spec này **không triển khai tokenization** mà đòi một tài liệu kiểm kê riêng (người yêu cầu xác nhận 2026-11-07: cần docs cho phần này).

**Đã biết từ repo (kiểm ngày 2026-11-07, `column-policy.yaml` và `docs/04` §5.0):**

- Chỉ **hai bảng** có chính sách cột: `payment_intent` (57/82 cột được giữ) và `payment_attempt` (69/97 cột được giữ). 11 bảng còn lại chưa có.
- Cột `BYTEA` của Hyperswitch là **dữ liệu mã hóa ở tầng ứng dụng** (kiểu `Encryption`, đã kiểm trong model của `address`, `customers`, `merchant_account`, `merchant_connector_account`, `payment_intent`, `business_profile`). Ở hai bảng hiện có chúng **đều bị loại** khỏi lake (ví dụ `customer_details`, `billing_details`, `shipping_details`, `recipient_details`, `encrypted_payment_method_data`), cùng `payment_method_data`, `payment_token`, `client_secret`, `metadata`, `browser_info`.
- Cột được giữ chỉ gồm giá trị bất thấu (mã đơn, mã merchant, số tiền, trạng thái, thời gian) và các **mã tham chiếu** `customer_id`, `shipping_address_id`, `billing_address_id`. Chúng là mã nội bộ, chưa phải tên, email hay số thẻ. Việc merchant có dùng email hoặc số điện thoại làm `customer_id` hay không **chưa kiểm**.

**Hệ quả cho câu hỏi của người yêu cầu:**

- Với **dữ liệu đã mã hóa ở tầng ứng dụng (BYTEA)**: tokenization không có ích. Ciphertext (thường ngẫu nhiên hóa theo từng lần mã hóa) không so sánh hay nối được, và nền tảng dữ liệu không có khóa giải mã. Hướng đúng là loại như hiện nay, hoặc xin sản phẩm cung cấp một định danh tách riêng (đã tokenization ở phía OLTP) nếu gian lận cần nối.
- Với **cột không mã hóa mà cần để nối** (nếu có): đó mới là chỗ tokenization xác định hợp lý. Hiện chưa có cột nào ở hai bảng đã làm thuộc loại này, nên **cho hai bảng hiện tại, chưa cần tokenization**. Câu hỏi mở thật sự nằm ở 11 bảng chưa làm và ở nguồn 3 (file settlement của acquirer, có thể chứa mã tài khoản hay PAN che).
- Hyperswitch chỉ là **mẫu tham khảo** (`AGENTS.md`). OLTP thật của khách có mã hóa cột theo cách đó hay không **chưa biết**, cần hỏi khách.

**Tài liệu kiểm kê PII (việc kèm theo spec này, chưa làm):** `docs/` mới (tên gợi ý `docs/NN-pii-inventory.md`, tiếng Việt), liệt kê cho cả 13 bảng và nguồn 3, từng cột theo lớp: (A) bí mật → loại; (B) mã hóa tầng ứng dụng → loại hoặc xin định danh tách riêng; (C) định danh trực tiếp dạng rõ (tên, email, số điện thoại, số tài khoản) → loại hoặc tokenization; (D) mã tham chiếu bất thấu → giữ; (E) bán định danh (địa chỉ, IP, thiết bị) → quyết định theo mục đích. Mỗi dòng ghi nguồn (nguồn/diễn giải) và ai cần xác nhận.

**Hai ràng buộc cho spec này (phán đoán):**

1. Mọi xử lý PII phải đứng **trước `raw`**. `raw` vĩnh viễn và bất biến, nên định danh rõ lọt vào đó thì xóa theo yêu cầu quyền riêng tư phải viết lại file.
2. Chốt xong tài liệu kiểm kê (và quyết định cho lớp C nếu có) **trước khi `raw` nhận dữ liệu thật**. Hiện chỉ có dữ liệu giả, nên không chặn các bước kỹ thuật ở §13.

Để dành cho spec PII, chưa quyết: tokenization ở Debezium SMT hay sink SMT, quản lý và xoay khóa, mở rộng canary `test_privacy.py` ra file lake, pháp chế xác nhận dữ liệu tokenization vẫn là dữ liệu cá nhân.

## 8. Kết quả spike (chạy 2026-11-07, stack dùng chung, một partition, một task sink, 200–900 dòng)

Mã spike nằm ở worktree `spike-bronze-s1-s2`, chưa commit, nhánh bỏ đi; số liệu thô ở scratchpad phiên làm việc (không nằm trong repo). Dữ liệu rất nhỏ nên **không có thông tin về hiệu năng khi lớn**.

**S1: cách nạp tăng dần.** Sau lần chạy cuối (`raw` = 850 dòng), số **khóa** mất và số dòng thừa so với `raw`:

| Cách | Mất khóa | Dòng thừa | Incremental = full refresh |
|---|---|---|---|
| A0: watermark `kafka_ts` | 60 | 0 | không |
| A1: watermark lùi 1 giờ | 50 | 2840 | không |
| B: cửa sổ ngày, append | 10 | 2920 | không |
| B2: delete+insert theo `partition:offset`, hôm qua+hôm nay | 10 (ngoài cửa sổ) | 0 | không |
| C: microbatch theo ngày, lookback 1 | 10 (ngoài cửa sổ) | 0 | không |
| **D: `table_changes`, mốc snapshot** | **0** | 0 | **có** |

D chịu commit muộn tới 3 ngày, replay, `optimize` (snapshot kiểu thay thế) và nửa đêm UTC. Khi snapshot mốc bị expire D lỗi to (`Snapshot not found in Iceberg table history`). Không tái hiện được commit muộn tự nhiên (một partition, một task); dòng muộn là dòng gán `kafka_ts` cũ. Không có giá trị lookback an toàn cho cách A (1 giờ phủ nhóm trễ 10 phút, trượt nhóm trễ 3 giờ). **Chưa kiểm:** `raw` có delete file, nhiều task sink, dữ liệu lớn, các bản Trino khác 484 (tài liệu ghi release 467 đổi tên tham số và release 469 sửa lỗi kết quả thiếu).

**S2: sink khi schema nguồn đổi** (registry `FULL_TRANSITIVE`):

| Thay đổi | Kết quả |
|---|---|
| Thêm field nullable vào `before`/`after` | Sink chạy, 0 mất. Cột vào `after` ngay, vào `before` khi có event `before` khác null |
| Thêm field cấp trên cùng | Chạy |
| Bỏ field tùy chọn | Chạy; cột còn trong `raw`, dòng mới NULL |
| int→long | Registry production chặn (HTTP 409); nới tạm trên subject thử thì sink chạy, cột thành `bigint` |
| long→string, giá trị không phải số | Task **FAILED** (`NumberFormatException`); restart không cứu; `replay.sh` qua offset ngay sau bản ghi lỗi thì chạy, bản ghi lỗi **không vào `raw`** nhưng còn trong Kafka |
| flatten khi `before` chưa có cột mới | `INVALID_COLUMN_REFERENCE` (xử lý ở §4.2) |

**Chưa kiểm:** DDL thật từ Debezium (không có Postgres nguồn), nhiều partition. Không tách được khẳng định của issue 17555 (lỗi `put()` bỏ qua `errors.tolerance`) vì cấu hình đã là `none`.

**S3: khối lượng lớn hơn, `view` hay `table`** (chạy 2026-11-08; dữ liệu fixture rất nén được: 180.000 dòng `payment_attempt` chỉ 2,4 MB Parquet, nên số đo **thời gian** có ý nghĩa còn **kích thước tệp** thì không). Một partition Kafka, một task sink, Trino 484 với container 2 GB (heap 1,5 GB). 20% dòng là bản trùng kỹ thuật (cùng pk và lsn).

| `raw` (attempt / intent) | 24.000 / 5.000 | 180.000 / 30.000 | 720.000 / 100.000 |
|---|---|---|---|
| `dbt run --full-refresh` của `events` | 15 giây | 27 giây | **Trino bị OOM-kill (exit 137), run lỗi sau 22 giây** |
| `dbt run` khi không có snapshot mới | 13 giây | 16 giây | không đo |
| `SELECT count(*)` trên `events` | 0,07 giây | 0,22 giây | không đo |
| `SELECT count(*)` trên `core.stg_` dạng **view** | 0,28 giây | 1,68 giây | không đo |
| cùng truy vấn trên `stg_` dạng **bảng** | 0,07 giây | 0,21 giây | không đo |
| truy vấn tổng hợp có lọc: view / bảng | 0,34 / 0,14 giây | 1,62 / 0,45 giây | không đo |
| dựng bảng `stg_` (CTAS) | 1,7 giây | 5,0 giây | không đo |

Đọc số: chi phí mỗi lần đọc view tăng theo tổng số dòng của `events` (cửa sổ `row_number` trên cả bảng): gấp 7,5 lần dòng thì gấp ~6 lần thời gian. Bảng rẻ hơn 4 đến 8 lần mỗi lần đọc nhưng phải dựng lại (cũng tuyến tính) và có thể cũ. **Quyết định (phán đoán, theo số đo): giữ `view`.** Người đọc `core.stg_` ở lớp sau (silver) là model dbt dạng bảng, nên chỉ trả chi phí cửa sổ một lần mỗi lần chạy, không mỗi truy vấn; chỉ người đọc tự do trực tiếp view mới thấy nó chậm dần. Đổi sang `table` khi một lần đọc view vượt ~10 giây (khoảng 1 triệu dòng `events` trên cấu hình này) hoặc khi có người đọc tự do `core.stg_`. `dbt_project.yml` không đổi.

**Giá trị không ép kiểu được** (`created_at` = 9·10^18 làm `x * 1000` tràn bigint): sink vẫn ghi vào `raw` (bản ghi hợp lệ về Avro), nhưng `dbt run` của `events` lỗi `NUMERIC_VALUE_OUT_OF_RANGE: bigint multiplication overflow` cho **cả bảng đó** (model kia vẫn chạy); `events` giữ nguyên số dòng, mốc không tiến, nên mọi lần chạy sau lỗi lại cho đến khi sửa. Phát hiện: run Dagster đỏ ngay, và `raw_to_events_lag` đỏ sau 20 phút. `raw` bất biến nên không "bỏ qua" được bản ghi đó; cách gỡ cần quyết (câu hỏi mở): dùng `try(...)` trong biểu thức `cast` của type map để giá trị hỏng thành NULL (mất thông tin ở `events`, còn nguyên ở `raw`), hoặc sửa biểu thức rồi chạy lại.

**Phát hiện về bộ nhớ:** full refresh `events` ở 720.000 dòng `payment_attempt` (97 cột) làm container Trino 2 GB bị OOM-kill (lần thứ hai, lần đầu trong lúc chạy test song song). Vậy ở giới hạn hiện tại một lần dựng lại toàn bộ `events` không chứa nổi vài trăm nghìn dòng; trước khi dựng lại thật ở quy mô lớn phải tăng bộ nhớ Trino (`infra/services/trino/jvm.config` `-Xmx1536M`, `mem_limit`), hoặc chia full refresh theo khoảng `raw_committed_at`/ngày (chưa làm). Lần nạp tăng dần chỉ đọc phần mới nên không bị ảnh hưởng ở cỡ này (hai số "không có snapshot mới" ở trên).

**Kết quả phụ:** view dbt tạo và đọc được trên Lakekeeper REST với Trino 484.

## 9. Test

Giữ các IC của spec cũ, đổi tên bảng và namespace. Thay đổi kỳ vọng:

| ID | Kiểm gì | Kỳ vọng mới |
|---|---|---|
| IC-06 | Sinh lại cùng 50 event | `raw` 150, `events` 150, `core.stg_` 100 |
| IC-08 | Full refresh | bằng incremental, không còn khóa `allow_full_refresh` |
| IC-11 | Check Dagster | `no_duplicate_key` chạy trên `core.stg_<bảng>` và xanh với dữ liệu sạch; hàm SQL của check nhận tên bảng, test trỏ nó vào một bảng test có dòng trùng để thấy đỏ |

> Cập nhật 2026-11-13 (review `refactor/raw-events-core`): bỏ check Dagster `no_duplicate_key`. Với `cdc_dedup` check này không bao giờ đỏ ở production mà vẫn quét cả bảng mỗi 10 phút. IC-11 giờ kiểm tính duy nhất bằng test `unique` của dbt trên `stg_`, chỉ bật khi `ci_guards: true` (chạy trong CI), vẫn đỏ khi thay `stg_` bằng bảng có dòng trùng.
| IC-14 | Replay từ Kafka | `events` có thêm bản trùng, `core.stg_` không đổi số dòng |
| IC-16 (mới) | Logic flatten sai rồi sửa | Cố tình đặt sai một kiểu trong `cdc_type_map`, build, sửa, `--full-refresh`; `events` đúng và đủ dòng so với `raw` |
| IC-17 (mới) | `duplicate_rate` | Sinh bản trùng đã biết, chỉ số khớp |
| IC-18 (mới) | Commit muộn (D) | Dừng sink, sinh event, chạy dbt, cho sink commit event có `kafka_ts` cũ 3 giờ; lần chạy sau nạp đủ, `events` = `raw` (đa tập khóa) |
| IC-19 (mới) | Không có snapshot mới | Chạy dbt hai lần liên tiếp: lần hai thêm 0 dòng, không lỗi |
| IC-20 (mới) | Snapshot mốc bị expire | Expire snapshot rồi chạy dbt: lỗi rõ ràng; `events_watermark_valid` đỏ trước đó; `--full-refresh` khôi phục |
| IC-21 (mới) | Cột nullable mới ở nguồn | Sinh event với schema có cột mới, chưa có `before`: dbt flatten không lỗi sau khi cập nhật type map; sau đó có `before` thì cột xuất hiện |
| IC-22 (mới) | Bản ghi hỏng làm sink FAILED | Runbook: `replay.sh` qua offset hỏng; sink chạy; số bản ghi thiếu đối chiếu được với Kafka |
| IC-23 (mới) | `raw_has_no_delete_files` | Xanh khi sạch; đỏ khi có delete file (tạo bằng `DELETE` trên bảng test) |

Các IC khác giữ nguyên. Test đơn vị: `cdc_flatten` (render SQL cho nhánh đầu, nhánh tăng dần, `before` thiếu cột), tên bảng và namespace, cấu hình sink (bảng đích mới), `schema_prefix`; bỏ test `insert_only`, `window`, `retention`, `unloaded`, partition Dagster.

## 10. Câu hỏi và trạng thái

1. **Thời hạn `raw`:** vĩnh viễn (chốt).
2. **Tokenization:** chưa quyết; cần tài liệu kiểm kê PII (§7). Hai câu cần khách trả lời: OLTP thật mã hóa cột nhạy cảm thế nào; `customer_id` có phải mã bất thấu không.
3. **Nơi làm:** làm trên một branch riêng tách từ `feat/bronze-iceberg-ingest`, merge lại vào đó trước khi review PR #4, để PR hiển thị thiết kế cuối. Mô tả PR viết sau, cho thiết kế cuối.
4. **Dữ liệu cũ:** chưa chạy production, dựng lại hoàn toàn (§14).

## 11. Việc cho builder tự quyết

- `core.stg_<bảng>` là `view` hay `table`: đã quyết `view` theo S3 (§8).
- Cách phát hiện cột có trong struct `before` lúc chạy (§4.2).
- Gộp job bảo trì thế nào (một op hay hai bước trong một job).
- Phần spec cũ §9 chưa bị §2 thay.

## 12. Rủi ro

| Rủi ro | Giảm bằng |
|---|---|
| Phụ thuộc `table_changes` của Trino, từng đổi tham số (467) và từng trả kết quả thiếu (469) | Ghim Trino 484; chạy lại IC-18..20 khi nâng Trino |
| Snapshot mốc bị expire | Giữ 7 ngày; `events_watermark_valid`; IC-20 |
| Mốc là snapshot của dòng nạp mới nhất, nên snapshot "replace" của compaction (không thêm dòng) không đẩy mốc đi; `raw` im lặng hơn 7 ngày mà vẫn có compaction thì mốc bị expire dù không mất dữ liệu | Lỗi to và gỡ được bằng `--full-refresh` (`raw` giữ đủ); `events_watermark_valid` đỏ trước đó. Chưa làm quy tắc đi theo `parent_id` qua snapshot replace (xem §15); IC-09 |
| Delete file lọt vào `raw` làm `table_changes` hỏng | `raw_has_no_delete_files`; PII xử lý trước `raw` (§7) |
| Hai run dbt chồng nhau nạp đôi | Tag và pool một run (giữ) |
| `raw` vĩnh viễn làm dung lượng tăng | zstd, optimize; theo dõi RustFS (đang 508/512 MiB, đĩa host 97%); S3 chưa đo được kích thước thật vì fixture quá nén |
| Full refresh `events` làm Trino 2 GB hết bộ nhớ ở ~700.000 dòng | Tăng bộ nhớ Trino hoặc chia full refresh theo khoảng (§8, S3) |
| Một giá trị không ép kiểu được chặn nạp cả bảng `events` | Run Dagster đỏ, `raw_to_events_lag`; quyết `try(...)` trong cast hoặc sửa biểu thức (§8, S3) |
| Định danh rõ nằm vĩnh viễn trong `raw` | Ràng buộc §7 |
| Sink FAILED vì bản ghi hỏng | Runbook IC-22; `sink_lag` |
| Silver đọc bản trùng khi bỏ qua `stg_` | `no_duplicate_key` trên `stg_`; quy ước core chỉ đọc qua `stg_` |
| Bằng chứng yếu về "ít cơ chế hơn là tốt hơn" | Một phần từ hai subagent cùng mô hình; phần nạp tăng dần đã có số liệu spike (§8), phần còn lại chưa đo |

## 13. Thứ tự gợi ý

Xem plan `docs/superpowers/plans/2026-11-07-raw-events-core.md`.

## 14. Dựng lại hoàn toàn

Chưa chạy production, dữ liệu trong stack là dữ liệu giả, nên **không có migration**. Triển khai = xóa connector `tohaku-iceberg-cdc`, xóa namespace `bronze` (kèm bảng, purge) trên Lakekeeper, tạo namespace `raw`, `events`, `core`, đăng ký lại connector với bảng đích mới, rồi chạy dbt. Dữ liệu cũ hơn 7 ngày trong Kafka (retention topic) không dựng lại được và không cần, vì chỉ là dữ liệu giả. Runbook ghi ở README module.

## 15. Findings khi xây (2026-11-08)

Kết quả chạy trên stack dùng chung, một partition, một task sink; số liệu dưới là thời gian thật của một lần chạy, không phải benchmark.

| Tập test | Kết quả | Thời gian |
|---|---|---|
| Unit (`tests/unit`) | 121 xanh | ~10 giây |
| `test_sink.py`, `test_fixture_registry.py` (IC-01..03, 05, 13, 15) | 8 xanh | ~7 phút |
| `test_dbt_events.py` (IC-04, 06, 08, 10, 16, 18, 19, 20, 21 và hai test giữ lại) | 11 xanh | ~9 phút |
| `test_dagster_lake.py` (IC-09 hai ca, 11, 14, 17, 20, 22, 23) | 8 xanh, 2 bỏ qua (gián đoạn) | ~17 phút |
| `test_dagster_lake.py -k "ic07 or ic12"` với `TOHAKU_ALLOW_DISRUPTIVE_TESTS=1` | 2 xanh | ~6 phút |
| `ruff check`, `ruff format --check`, `dbt parse` offline | sạch | |

Điểm lệch so với chữ spec và plan (mỗi điểm đã ghi `Ruling` trong sổ của lần chạy):

1. **Mốc nạp là snapshot của dòng nạp mới nhất, không phải snapshot cuối của lần chạy trước.** Compaction của `raw` ghi snapshot "replace" không thêm dòng vào `events`, nên mốc đứng nguyên. Hệ quả: expire mọi snapshot cũ hơn snapshot hiện tại (ngưỡng 0 giây trong IC-09) làm mất mốc và lần dbt sau lỗi to có hướng dẫn `--full-refresh`. Với ngưỡng 7 ngày điều này chỉ xảy ra khi `raw` không có commit dữ liệu nào hơn 7 ngày mà compaction vẫn chạy. Chưa làm quy tắc đi theo `parent_id` qua các snapshot replace (muốn làm thì sửa spec §4.2); đã ghi vào §12.
2. **`target_type` trong type map chỉ có tác dụng khi có `cast`.** Cột `cast: null` đọc nguyên giá trị raw, không `CAST`. IC-16 vì vậy đổi cả `target_type` và `cast` để mô phỏng "đặt sai một kiểu".
3. **`cdc_before_fields` trả chuỗi JSON** đọc bằng `fromjson` thay vì danh sách: macro dbt không trả danh sách được cho caller là Jinja thuần trong test đơn vị.
4. **IC-18 không dừng sink** (không có helper tạm dừng): sau lần dbt thứ nhất ghi record có `kafka_ts` cách 3 giờ, sink commit nó, lần dbt thứ hai phải nạp. Cùng hiệu ứng với commit muộn.
5. **IC-09 kiểm hai việc tách nhau:** job `maintenance` bị Trino từ chối khi retention < 7 ngày (không có `SET SESSION`), còn ngữ nghĩa của câu `expire_snapshots` được kiểm bằng câu lệnh trực tiếp với session hạ ngưỡng chỉ trong test.
6. **`core.stg_<bảng>` đọc danh sách cột của `events` lúc chạy** (`adapter.get_columns_in_relation`) để không lộ cột xếp hạng; `dbt compile` trên stack chưa có `events` vì vậy lỗi. `dbt parse` vẫn chạy offline.
7. **Nhiều bản copy project dbt dùng chung một `--target-path`** (IC-16, IC-21) làm partial parse dùng lại manifest của bản kia và biên dịch sai type map; test dùng `--no-partial-parse`. Production có một project dir nên không gặp.
8. **Container Trino bị OOM-kill một lần** (exit 137, giới hạn 2 GB, heap 1,5 GB) giữa một lần chạy `test_dagster_lake.py` lúc stack còn tải từ các lần chạy trước; khởi động lại bằng `docker compose --profile lake start trino`, chạy lại xanh. RustFS lúc đó dùng 508/512 MiB. Chưa đổi giới hạn nào; khi dữ liệu lớn hơn cần xem lại (spike S3).
9. **Dựng lại stack** (spec §14) đã chạy thật: DELETE connector 204, xoá consumer group `connect-tohaku-iceberg-cdc`, xoá và tạo lại control topic, xoá namespace `bronze` (rỗng) 204, `lakekeeper-init` (ba namespace, 409 vì đã có), `register.sh` 201, `smoke.sh` ok. CLI Kafka trong container cần `-e KAFKA_OPTS=` vì agent JMX của broker giữ cổng 9404. Topic production còn rỗng (chưa có nguồn) nên `raw.<bảng>` chưa tồn tại và bước `dbt build` trên tên production **chưa chạy**; luồng đó được các test tích hợp kiểm trên namespace theo `run_id`.
10. **Kết quả theo test mới:** IC-18 (commit muộn vẫn vào), IC-19 (không snapshot mới thì thêm 0 dòng, hai lần chạy liền), IC-20 (check đỏ trước, dbt lỗi có `--full-refresh`, khôi phục), IC-21 (cột mới ở `after` chưa có ở `before` không gây `INVALID_COLUMN_REFERENCE`; sau update có `before` thì cột có giá trị), IC-22 (sink FAILED, `replay.sh` qua offset hỏng, `raw` thiếu đúng số bản hỏng), IC-23 (delete file trong `raw` làm check đỏ), IC-17 (`duplicate_rate` cảnh báo, run vẫn thành công) đều xanh.
