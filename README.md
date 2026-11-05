# tohaku — Digital Payments Data Platform

Nền tảng dữ liệu cho một **PSP / payment gateway / payment orchestrator**.

- **Đầu vào:** DB giao dịch (OLTP) dùng schema của [Juspay Hyperswitch](https://github.com/juspay/hyperswitch), file settlement của acquirer và bảng biểu phí. Hiện chưa có dữ liệu thật nên cả ba nguồn đều là dữ liệu giả lập.
- **Trọng tâm:** luồng ETL/ELT đầy đủ từ OLTP sang OLAP, phục vụ các bài toán nghiệp vụ thực tế của PSP.
- **Mở rộng:** phân tích (DA), mô hình dự đoán như cảnh báo gian lận (DS), và ghi kết quả ngược lại OLTP.

## Lộ trình

| Giai đoạn | Nội dung |
|---|---|
| **0. Nghiệp vụ** | Tìm hiểu nghiệp vụ, chốt bài toán và dữ liệu (`docs/01`–`05`) |
| **1. POC** | Dựng nguồn dữ liệu giả lập và luồng OLAP cho các bài toán lõi, đủ để demo và làm đề xuất cho khách hàng |
| **2. Hoàn thiện** | Mở rộng các bài toán, tăng độ tin cậy và vận hành của pipeline |
| **3. DA / DS** | Phân tích, mô hình gian lận, ghi kết quả ngược lại OLTP |

## Trạng thái

Đang ở **giai đoạn 1: POC**, xây từng lát cắt theo [decisions/006](docs/decisions/006-tech-stack-lakehouse.md). Đã có generator dữ liệu giả cho lát 1 ([simulator/](simulator/README.md)): `payment_intent` và `payment_attempt` của 12 tháng.

Lát CDC 2 (PostgreSQL → Kafka) đã có code,
unit test và kiểm tra runtime/monitoring trên stack cô lập. **Nghiệm thu với nguồn thật và benchmark
đang BLOCKED** vì nguồn OLTP chưa được bàn giao; xem
[pipelines/ingestion/debezium/README.md](pipelines/ingestion/debezium/README.md#trạng-thái-nghiệm-thu).

Lát bronze (Kafka → Iceberg, profile `lake`) đã có code và test xanh trên stack local, theo
[spec](docs/superpowers/specs/2026-11-06-bronze-iceberg-ingest-design.md): sink Iceberg ghi `bronze.cdc_<bảng>_raw`,
dbt dựng `bronze.cdc_<bảng>` (mỗi thay đổi một dòng, không trùng), Dagster lên lịch, bảo trì và kiểm tra. **Nghiệm thu
với nguồn thật vẫn BLOCKED cho CDC; lát lake đã test bằng fixture Avro** (schema export từ Debezium thật, event tự sinh).

```mermaid
flowchart LR
  PG[(PostgreSQL nguồn<br/>bên nguồn bàn giao)] -- pgoutput / slot --> CX[Kafka Connect<br/>Debezium 3.3.2]
  CX --> K[(Kafka 4.1.1<br/>topic tohaku.oltp.*)]
  K --> SK[Iceberg sink 1.9.2<br/>cùng worker Connect]
  SK -- commit snapshot --> LK[Lakekeeper<br/>catalog REST]
  SK -- Parquet --> S3[(RustFS<br/>bucket tohaku-lake)]
  LK --- S3
  subgraph bronze [namespace bronze]
    RAW[cdc_bảng_raw<br/>envelope nguyên văn, 3 ngày]
    CLEAN[cdc_bảng<br/>phẳng, vĩnh viễn]
  end
  SK --> RAW
  T[Trino 484] --> LK
  T --> S3
  DBT[dbt-trino] -- insert-only --> T
  RAW -. dbt .-> CLEAN
  D[Dagster] -- lịch 10 phút, backfill --> DBT
  D -- optimize, expire, check --> T
  CX -- JMX --> P[Prometheus]
  SE[connect-status-exporter<br/>CDC + sink] --> P
  PE[postgres-exporter] --> P
  LK -- /metrics --> P
  T -- /metrics --> P
  P --> G[Grafana]
```

| Thành phần | Vị trí | Trạng thái |
|---|---|---|
| Kafka KRaft + Connect + Debezium, topic bootstrap | `docker-compose.yml`, `infra/services/` | Đã làm, smoke runtime pass |
| Tooling CDC: preflight, bootstrap, register, status, wait-ready | `pipelines/ingestion/debezium/` | Đã làm, chờ nguồn để nghiệm thu |
| Test CDC-01..14, recovery, mất WAL | `pipelines/ingestion/debezium/tests/` | Đã viết; phần cần nguồn BLOCKED |
| Monitoring (profile `monitoring`), alert rules | `infra/monitoring/` | Đã làm; promtool + runtime pass; metric Debezium/slot chờ nguồn |
| Benchmark snapshot/stream | `tohaku-cdc benchmark`, `scripts/benchmark.sh` | Đã làm; **chưa đo** |
| PostgreSQL nguồn, schema, generator | bên nguồn | Không thuộc repo này |
| RustFS, Lakekeeper (+ `lakekeeper-db`), Trino, bootstrap warehouse `tohaku`/namespace `bronze` | `infra/services/{rustfs,lakekeeper,trino}/` | Đã làm, test xanh (smoke, IC-02, IC-12). Nợ: RustFS chạy root; secret Lakekeeper qua `env_file` (thấy trong `docker inspect`); không dùng credential vending; một instance mỗi thành phần, chưa có backup `lakekeeper-db` |
| Iceberg sink `tohaku-iceberg-cdc` → `bronze.cdc_<bảng>_raw` | `pipelines/ingestion/iceberg-sink/` | Đã làm, test xanh (IC-01/02/03/05/13/15; IC-07 SIGKILL, IC-09 multipart, IC-14 replay). Connect phải tạo lại kèm overlay `lake.compose.yml`; `received_at` là timestamp record Kafka |
| dbt bronze `cdc_payment_intent`, `cdc_payment_attempt` | `pipelines/transform/dbt/` | Đã làm, test xanh (IC-04/06/08/10, hai test Review Focus). Replay muộn hơn cửa sổ vẫn bị chặn trùng; cột `MicroTime` chưa gặp trên dữ liệu |
| Dagster: asset dbt, 4 lịch, bảo trì, 5 asset check, runbook replay | `pipelines/orchestration/dagster/` | Đã làm, test xanh (IC-07/09/11/12/14, ~12 phút). Lịch mặc định STOPPED; lịch nạp 3 ngày gần nhất, dòng cũ hơn cần backfill tay (check `raw_unloaded` báo) |
| Monitoring lát lake: alert sink/Lakekeeper/Trino, dashboard `Tohaku Lake (bronze)` | `infra/monitoring/` | Đã làm; promtool pass, target up. Alert "không commit" chỉ thấy lag fetch, lag đã commit do check Dagster `sink_lag` |
| CI lát lake: ruff, unit, `dbt parse` | `.github/workflows/lake.yml` | Đã làm; chạy tương đương local xanh. Test tích hợp chạy tay |

## Đọc gì trước

Đọc theo thứ tự số:

| # | Tài liệu | Nội dung | Trạng thái |
|---|---|---|---|
| 01 | [docs/01-payment-basics.md](docs/01-payment-basics.md) | Thanh toán online hoạt động thế nào: các bên, dòng tiền, vòng đời giao dịch, phí, thuật ngữ | Bản nháp |
| 02 | [docs/02-business-problems.md](docs/02-business-problems.md) | Các bài toán PSP cần giải, KPI, bài toán DS về sau | Đã duyệt |
| 03 | [docs/03-data-sources.md](docs/03-data-sources.md) | Dữ liệu lấy từ đâu: OLTP, file settlement 3 connector, tỷ giá, biểu phí, danh mục merchant, MCC | Đã duyệt |
| 04 | [docs/04-oltp-schema-reference.md](docs/04-oltp-schema-reference.md) | Tham chiếu các bảng và cột OLTP của Hyperswitch (13 bảng, từ điển cột, ánh xạ KPI) | Bản nháp, chờ duyệt |
| 05 | [docs/05-fake-data-rules.md](docs/05-fake-data-rules.md) | Luật sinh dữ liệu giả: quy mô, hành vi, vòng đời, settlement, câu chuyện demo, lỗi cài sẵn, đáp án | Đã duyệt (cả phần bổ sung 2026-10-12) |

Các quyết định quan trọng (chọn gì, vì sao) nằm trong [docs/decisions/](docs/decisions/).

## Phạm vi bài toán

| Mức | Bài toán |
|---|---|
| **Lõi** | 1. Hiệu suất thanh toán · 2. Đối soát · 3. Phí & biên lợi nhuận |
| **Mở rộng** | 4. Refund & dispute/chargeback |
| **Để sau** | 5. Sức khỏe connector (realtime) · 6. Gian lận (DS) |
