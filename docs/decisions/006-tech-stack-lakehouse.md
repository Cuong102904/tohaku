# 006 — Công nghệ và kiến trúc: lakehouse tự host, xây dần từng lát cắt

- **Trạng thái:** Đã chốt
- **Ngày:** 2026-10-09
- **Cập nhật:** 2026-11-07 và 2026-11-08 (đặt lại tên các tầng) — đổi cách tổ chức `_raw`/bronze, nơi khử trùng và xử lý PII (mục 2, 3.2, 3.3, 3.7). Sửa tại chỗ theo yêu cầu, không tạo file quyết định mới.

## Bối cảnh

Đã có đủ nghiệp vụ (`02`), nguồn dữ liệu (`03`) và schema OLTP (`04`). Trước khi viết code cần chốt kiến trúc và bộ công cụ cho luồng OLTP → OLAP.

Đã cân nhắc ba hướng:

| Hướng | Mô tả | Lý do không chọn / chọn |
|---|---|---|
| A. Warehouse gọn | Postgres → ClickHouse + dbt → BI | Nhanh nhất, nhưng dữ liệu bị khóa trong một engine. Muốn thêm governance, ML thì phải chuyển dữ liệu sang định dạng mở |
| **B. Lakehouse lõi nhỏ** | Dữ liệu lưu dạng Iceberg trên object storage, nhiều engine cùng đọc | **Chọn.** Đúng kiến trúc đích từ đầu; governance, OLAP serving, ML về sau chỉ là cắm thêm engine |
| C. Nền tảng đầy đủ ngay | B + ClickHouse + OpenMetadata + MLflow + Spark | Quá nặng cho giai đoạn học và POC |

Khối lượng dữ liệu không phải lý do chọn lakehouse: dữ liệu POC chỉ vài triệu dòng. Lý do là **nhiều nơi dùng chung một bản dữ liệu** (dashboard, đối soát, DS, ghi ngược OLTP) và hệ thống thật dự kiến tự host (dữ liệu thẻ và dữ liệu cá nhân của PSP Việt Nam).

## Quyết định

### 1. Công nghệ theo vai trò

| Vai trò | Chọn | Đã loại | Lý do |
|---|---|---|---|
| CDC từ Postgres | **Debezium** | Batch theo `modified_at` | Batch mất các trạng thái trung gian; cần lịch sử trạng thái |
| Hàng đợi sự kiện | **Kafka** (KRaft, không ZooKeeper) | Redpanda | Debezium chạy trên Kafka Connect; real-time về sau đọc từ đây |
| Object storage | **RustFS** | MinIO | MinIO bản cộng đồng đã ngừng phát hành image (10/2025) và ngừng bảo trì (2026). RustFS: Apache 2.0, tương thích S3 |
| Định dạng bảng | **Apache Iceberg** | Delta Lake | Được nhiều engine hỗ trợ nhất (Trino, ClickHouse, DuckDB, Spark, PyIceberg) |
| Catalog Iceberg | **Lakekeeper** (REST catalog) | JDBC catalog, Hive Metastore, Polaris, Nessie | Giao thức REST chuẩn, nhẹ, Apache 2.0, có sẵn phân quyền cho giai đoạn governance |
| Nạp Kafka → Iceberg | **Iceberg Kafka Connect sink** | Spark Structured Streaming | Không cần thêm engine |
| Nạp file và CSV → Iceberg | **PyIceberg** (trong Dagster) | Spark, Trino | Đơn giản, ít thành phần |
| Engine SQL | **Trino** | Spark, DuckDB | Hỗ trợ `MERGE` trên Iceberg, dbt-trino ổn định. DuckDB chỉ một người dùng; Spark quá nặng ở quy mô này |
| Biến đổi | **dbt** (dbt-trino) | — | Chuẩn ngành; SQL có test, docs, lineage; đổi engine mà giữ phần lớn SQL |
| Điều phối | **Dagster** | Airflow, Prefect | Điều phối theo bảng (asset): có sẵn lineage, kiểm tra chất lượng, sensor chờ file, partition theo ngày. Logic nằm trong dbt nên đổi sang Airflow vẫn được nếu khách hàng yêu cầu |
| Dashboard | **Metabase** | Superset | Dựng demo nhanh nhất |

**Không dùng Spark** ở giai đoạn này. Chỉ cân nhắc khi backfill rất lớn, streaming phức tạp hoặc train ML trên dữ liệu lớn.

### 2. Các tầng dữ liệu

Các tầng là namespace trong catalog, đặt tên theo chức năng: `raw`, `events`, `core`, `marts`, `dq`, và về sau là `ml` (chốt 2026-11-08). Khi giải thích với khách: raw + events ≈ bronze, core ≈ silver, marts ≈ gold. Semantic layer, nếu có, đứng trên `marts` và không phải một schema bảng.

- **raw** và **events**: dữ liệu "đã nhận gì", chưa có logic nghiệp vụ.
  - CDC đi qua hai bảng:
    - `raw.<bảng>`: envelope Debezium nguyên bản do sink ghi, bất biến, **giữ vĩnh viễn** (khách xác nhận 2026-11-07) để chạy lại khi logic flatten sai. Hệ quả: định danh cá nhân không được lọt vào đây ở dạng rõ (mục 3.7).
    - `events.<bảng>`: bảng dbt đã flatten và ép kiểu, append-only, mỗi dòng là một thay đổi, kèm `op`, `lsn`, thời điểm nguồn và vị trí Kafka, partition theo thời điểm nguồn. **Vẫn giữ các dòng trùng kỹ thuật.**
  - File nạp nguyên văn, kèm tên file, `file_hash` và số dòng.
- **core**: "trạng thái đúng là gì". Gồm trạng thái hiện tại, lịch sử trạng thái, settlement theo format chung (`03` §3.3) và bảng tham chiếu SCD2.
- **marts**: phục vụ dashboard, đối soát, DS. **Thiết kế để tài liệu sau.**

### 3. Nguyên tắc dữ liệu

1. **Mọi bước idempotent:** chạy lại bao nhiêu lần, nhận trùng hay nhận muộn, kết quả vẫn như nhau.
2. **Khử trùng kỹ thuật ở bước đầu của core** (`core.stg_<bảng>`):
   - Bản trùng do at-least-once (Debezium restart, retry của sink, replay) bị loại theo khóa `(bảng, khóa chính, lsn)`. Bước này có tính xác định và tách khỏi việc chọn phiên bản (mục 3). `events` giữ nguyên bản trùng để đo được tỷ lệ trùng.
   - Flatten (gỡ `before`/`after` theo `op`, ép kiểu) làm một lần ở bước `raw` → `events` bằng dbt, không làm ở sink (`DebeziumTransform` làm mất `before` và `source.lsn`) và không làm ở core.
   - Bật exactly-once ở Kafka Connect nếu phiên bản hỗ trợ, nhưng tính đúng không phụ thuộc vào nó.
   - File trùng `file_hash` thì bị bỏ qua ngay khi nạp.
3. **Chọn phiên bản ở core:**
   - Lấy bản có `lsn` lớn nhất trong tập "dòng mới + dòng hiện có của cùng khóa", để event cũ đến muộn không ghi đè bản mới.
   - Không dùng kiểu "giá trị không null mới hơn thì ghi đè", vì với CDC, null là giá trị thật.
   - Đặt `REPLICA IDENTITY FULL` để Postgres luôn gửi đủ dòng.
4. **Bản sửa file settlement:** file mới nhất của mỗi `(connector, batch_id)` thay trọn batch đó.
5. **Bảng tham chiếu (phí, tỷ giá, merchant):** không upsert, giữ lịch sử theo SCD2.
6. **Tách ba loại sự cố:**
   - lỗi pipeline: retry, cảnh báo;
   - lỗi chất lượng dữ liệu: cô lập vào `dq`, đo, hiện trên dashboard "Data trust";
   - ngoại lệ nghiệp vụ (break đối soát, attempt kẹt, dispute sắp hết hạn): là đầu ra của sản phẩm, không phải lỗi.
7. **Dữ liệu nhạy cảm vào lake theo từng loại cột, không loại hết:**
   - Cột bí mật (khóa, mật khẩu, dữ liệu thẻ đầy đủ) bị loại ngay tại Debezium.
   - Định danh cần cho phát hiện gian lận và đối soát được **tokenization** xác định (keyed HMAC, khóa nằm ngoài lake) thay vì xóa. Dữ liệu đã tokenization vẫn là dữ liệu cá nhân, cần pháp chế xác nhận.
   - Cột đã mã hóa ở tầng ứng dụng (BYTEA) thì không tokenization lại.
   - Phân loại chi tiết từng cột và cách quản lý khóa chốt trong spec.

### 4. Cách xây

- **Từng lát cắt mỏng.** Mỗi bước kéo luồng dữ liệu đi thêm một đoạn, chỉ thêm 1–2 thành phần, và có test chạy được trước khi sang bước sau. Thứ tự dự kiến:
  1. Postgres với 2 bảng;
  2. Kafka + Debezium;
  3. RustFS + Lakekeeper + sink (cũng là bước kiểm tra RustFS);
  4. Trino + dbt (`events` flatten, một bảng `core`);
  5. Dagster;
  6. luồng file của một connector;
  7. Metabase với một biểu đồ;
  8. sau đó mới mở rộng theo chiều ngang.
- **Mỗi bước có spec và plan ngắn của riêng nó** trong `docs/superpowers/`. Không viết một spec kiến trúc lớn.
- **Một repo `tohaku`, lớn dần.** Không tạo trước thư mục hay service nào khi bước hiện tại chưa cần. `docker-compose.yml` cũng thêm service theo từng bước.
- **Ranh giới simulator ↔ nền tảng.**
  - Code sinh dữ liệu (đóng vai PSP và acquirer, là hệ thống bên ngoài) và code nền tảng dữ liệu không import lẫn nhau. Hai bên chỉ gặp nhau qua Postgres OLTP và bucket `landing/`.
  - Khi simulator ổn định có thể tách sang repo riêng.
- **Chạy local bằng docker compose.** Không dùng gì riêng của một nhà cung cấp cloud. Lên cloud thì đổi endpoint S3.
- **Ghim phiên bản** từng công cụ ở bước dùng tới nó, không ghim cả loạt trước.

## Chưa quyết (để tài liệu sau)

- Mô hình gold (Kimball: bus matrix, grain, khóa, SCD) và cách tính từng KPI của `02`.
- Semantic layer (nơi định nghĩa metric theo KPI ID).
- DS/ML: feature, model, ghi kết quả chấm điểm ngược về OLTP.
- Governance đầy đủ (catalog dữ liệu, nhãn PII, phân quyền theo cột, lineage xuyên hệ thống).
- OLAP serving tốc độ cao, real-time (bài toán 5).
- Triển khai thật ngoài máy local.

Kiến trúc trên đã chừa chỗ cho các phần này: tất cả đều đọc từ Iceberg qua catalog.

## Rủi ro

| Rủi ro | Cách giảm |
|---|---|
| RustFS còn trẻ; tương thích với Trino và Iceberg sink chưa được kiểm chứng | Bước 3 kiểm tra trước. Nếu hỏng thì đổi sang SeaweedFS hoặc Garage; chỉ sửa cấu hình S3 |
| Sink commit thường xuyên sinh nhiều file nhỏ, truy vấn chậm dần | Gộp file và dọn snapshot định kỳ bằng Trino (`optimize`, `expire_snapshots`) |
| Debezium dừng lâu làm WAL của Postgres phình | `max_slot_wal_keep_size`, heartbeat, cảnh báo khi replication slot trễ |
| Nhiều thành phần mới cùng lúc khó học | Xây từng lát cắt, mỗi bước 1–2 thành phần |

## Hệ quả

- Bước tiếp theo về công nghệ là spec của **lát cắt 1**. Theo `CLAUDE.md`, code chỉ bắt đầu sau khi `05` được duyệt, trừ khi có quyết định khác.
- Mô hình gold và semantic layer cần một tài liệu thiết kế riêng trước khi xây tầng gold.

## Nguồn

- RustFS: https://github.com/rustfs/rustfs
- Tình trạng MinIO bản cộng đồng: https://glukhov.org/data-infrastructure/object-storage/minio-dead/
