# tohaku — Digital Payments Data Platform

Nền tảng dữ liệu cho một **PSP / payment gateway / payment orchestrator**.

- **Đầu vào:** DB giao dịch (OLTP) dùng schema của [Juspay Hyperswitch](https://github.com/juspay/hyperswitch), file settlement của acquirer và bảng biểu phí. Hiện chưa có dữ liệu thật nên cả ba nguồn đều là dữ liệu giả lập.
- **Trọng tâm:** luồng ETL/ELT đầy đủ từ OLTP sang OLAP, phục vụ các bài toán nghiệp vụ thực tế của PSP.
- **Mở rộng:** phân tích (DA), mô hình dự đoán như cảnh báo gian lận (DS), và ghi kết quả ngược lại OLTP.

## Lộ trình

| Giai đoạn | Nội dung |
|---|---|
| **0. Nghiệp vụ** | Tìm hiểu nghiệp vụ, chốt bài toán và dữ liệu (`docs/01`–`05`) |
| **1. Giai đoạn đầu** (hiện tại) | Dựng nguồn dữ liệu giả lập, hoàn thiện nghiệp vụ và luồng OLAP cho các bài toán lõi, test toàn tuyến ở local trước khi triển khai production |
| **2. Hoàn thiện** | Mở rộng các bài toán, tăng độ tin cậy và vận hành của pipeline |
| **3. DA / DS** | Phân tích, mô hình gian lận, ghi kết quả ngược lại OLTP |

## Trạng thái

Bảng trạng thái từng lát cắt (trạng thái, lệnh verify, bằng chứng, phần còn BLOCKED) nằm ở [docs/STATUS.md](docs/STATUS.md). Chạy `scripts/init.sh` để kiểm tra baseline offline của repo (lock, unit test của simulator, debezium, dagster). Các mô tả bên dưới là tóm tắt; khi lệch nhau thì `docs/STATUS.md` đúng hơn.

Đang ở giai đoạn đầu của dự án thật: hoàn thiện nghiệp vụ và test toàn tuyến ở local trước khi lên production; xây từng lát cắt theo [decisions/006](docs/decisions/006-tech-stack-lakehouse.md). Bộ sinh dữ liệu giả ([simulator/](simulator/README.md)) đã phủ toàn bộ **13 bảng OLTP** (12 bảng có dữ liệu + `fraud_check` 0 dòng: thực thể khởi tạo, khách hàng/địa chỉ, post-capture `captures`/`refund`/`dispute`, `blocklist`, bất thường, checkpoint resume `sim_progress`, và tự kiểm 2 lớp `tohaku-sim check`).

Lát CDC 2 (PostgreSQL → Kafka) đã mở rộng từ 2 lên đủ **13 bảng / 487 cột** (`column-policy.yaml`, `blocklist` keyless theo `message_keys`, runbook nâng cấp/rollback), kèm unit test và kiểm tra runtime/monitoring trên stack cô lập. **Nghiệm thu với nguồn thật và benchmark đang BLOCKED** vì nguồn OLTP chưa được bàn giao; xem [pipelines/ingestion/debezium/README.md](pipelines/ingestion/debezium/README.md#trạng-thái-nghiệm-thu).

Lát ingest (Kafka → Iceberg, profile `lake`) và mở rộng toàn bộ 13 bảng đã có code và test xanh trên stack local, theo [spec bronze/raw](docs/superpowers/specs/2026-11-07-bronze-raw-redesign-design.md) và [spec mở rộng 13 bảng](docs/superpowers/specs/2026-12-01-oltp-full-tables-design.md): ba lớp đặt tên theo chức năng `raw` → `events` → `core` (≈ bronze, bronze, silver; `marts` sau này ≈ gold): sink Iceberg ghi `raw.<bảng>` (nguyên văn, vĩnh viễn), dbt nạp `events.<bảng>` theo snapshot của `raw` (phẳng, còn bản trùng kỹ thuật, xử lý an toàn cả bảng nguồn 0 dòng qua `cdc_empty_events`) và dựng view `core.stg_<bảng>` (khử trùng `(pk..., source_lsn)`), Dagster lên lịch, bảo trì và kiểm tra. **Nghiệm thu với nguồn thật vẫn BLOCKED cho CDC; luồng E2E toàn tuyến 13 bảng đã chạy xanh trên `sim_test` (`tohaku-cdc reconcile` đạt `0/0/0`), và lát lake được kiểm chứng bằng fixture Avro** (schema export từ Debezium thật cho đủ 13 bảng).

Lát đối soát Ibis (chỉ giao dịch thanh toán — capture) đã có đủ generator (`tohaku-sim settle`), nạp file landing bằng PyIceberg (`landing_ingest`, `landing_sensor`), chuẩn hoá và đối soát incremental theo khoá trên dbt (`recon_dbt`, `core.settlement_line`, `core.recon_internal`, `core.recon_file_line`, `core.recon_run`, `core.recon_status_history`), cùng lưới an toàn đối chiếu full-refresh (`recon_verify_job`), theo [spec](docs/superpowers/specs/2026-11-13-recon-ibis-capture-design.md) và [decisions/010](docs/decisions/010-recon-incremental-and-status-history.md). Test toàn tuyến A10 chạy qua fixture Avro từ OLTP giả lập; nghiệm thu CDC với Postgres nguồn thật vẫn BLOCKED.

```mermaid
flowchart LR
  PG[(PostgreSQL nguồn<br/>bên nguồn bàn giao)] -- pgoutput / slot --> CX[Kafka Connect<br/>Debezium 3.3.2]
  CX --> K[(Kafka 4.1.1<br/>topic tohaku.oltp.*)]
  K --> SK[Iceberg sink 1.9.2<br/>cùng worker Connect]
  SK -- commit snapshot --> LK[Lakekeeper<br/>catalog REST]
  SK -- Parquet --> S3[(RustFS<br/>bucket tohaku-lake)]
  LK --- S3
  subgraph lake [namespace raw, events, core]
    RAW[raw.bảng<br/>envelope nguyên văn, vĩnh viễn]
    EV[events.bảng<br/>phẳng, còn bản trùng]
    STG[core.stg_bảng<br/>view khử trùng]
  end
  SK --> RAW
  T[Trino 484] --> LK
  T --> S3
  DBT[dbt-trino] -- nạp theo snapshot --> T
  RAW -. table_changes .-> EV
  EV -. view .-> STG
  D[Dagster] -- lịch 10 phút --> DBT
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
| Tooling CDC: preflight, bootstrap (nâng cấp/rollback), register, status, wait-ready, reconcile | `pipelines/ingestion/debezium/` | Đã làm đủ 13 bảng / 487 cột (`column-policy.yaml`, `blocklist` theo `message_keys`), chờ nguồn thật để nghiệm thu |
| Test CDC-01..14, recovery, mất WAL, privacy canary, TOAST | `pipelines/ingestion/debezium/tests/` | Đã viết và chạy xanh trên `sim_test`/cô lập; phần nguồn thật BLOCKED |
| Monitoring (profile `monitoring`), alert rules | `infra/monitoring/` | Đã làm; promtool + runtime pass; metric Debezium/slot chờ nguồn |
| Benchmark snapshot/stream | `tohaku-cdc benchmark`, `scripts/benchmark.sh` | Đã làm; **chưa đo** |
| PostgreSQL nguồn, schema, generator | bên nguồn | Không thuộc repo này |
| RustFS, Lakekeeper (+ `lakekeeper-db`), Trino, bootstrap warehouse `tohaku`/namespace `raw`, `events`, `core` | `infra/services/{rustfs,lakekeeper,trino}/` | Đã làm, test xanh (smoke, IC-02, IC-12). Nợ: RustFS chạy root; secret Lakekeeper qua `env_file` (thấy trong `docker inspect`); không dùng credential vending; một instance mỗi thành phần, chưa có backup `lakekeeper-db` |
| Iceberg sink `tohaku-iceberg-cdc` → `raw.<bảng>` (13 bảng) | `pipelines/ingestion/iceberg-sink/` | Đã làm đủ 13 bảng, test xanh (IC-01/02/03/05/13/15/30; IC-07 SIGKILL, IC-09 multipart, IC-14 replay, IC-22 quarantine). Endpoint và credential catalog qua biến môi trường; giữ 20 phiên bản metadata; `replay.sh` chép bản ghi bị bỏ vào quarantine và đòi `--force` khi bỏ quá 1 bản ghi. Connect chỉ đọc secret trong `/run/secrets`. `raw` giữ vĩnh viễn, không `DELETE` |
| dbt `events.<bảng>` (13 bảng: 8 phân vùng `day(source_ts)`, 5 không phân vùng, `cdc_empty_events` cho bảng 0 dòng) và `core.stg_<bảng>` (13 view khử trùng) | `pipelines/transform/dbt/` | Đã làm, test xanh (IC-04/06/08/10/16/18/19/20/21/25, placeholder TOAST trên `refund.refund_error_code`). Lần nạp đầu ghim snapshot; cột TOAST khai báo `toast: fail`; dựng lại bằng `--full-refresh` từ `raw` |
| Dagster: `lake_dbt` chạy khi `raw` có snapshot dữ liệu mới (observable source + `AutomationCondition.eager()`), `landing_ingest`/`landing_sensor` nạp file landing vào `raw.*`, `recon_dbt` chạy đối soát theo file và lịch ngày (`06:15` VN), `recon_verify_job` đối chiếu full-refresh hằng tuần, bảo trì hằng ngày, 10 asset check (94 check spec), 53 assets, Postgres + `run_monitoring` | `pipelines/orchestration/dagster/` | Đã làm, test xanh. Lịch và sensor mặc định STOPPED; check `landing_fresh_*` đỏ ở local vì dữ liệu giả lập dừng ở quá khứ |
| Simulator `settle`, chuẩn hoá `settlement_line`/`connector_cost`/`business_calendar` và đối soát incremental Ibis (`recon_*`, `recon_run`, `recon_status_history`) | `simulator/`, `pipelines/transform/dbt/` | Đã làm, test xanh (đối soát toàn tuyến A10 qua fixture Avro, khớp `full-refresh`); Kestrel/Heron và refund/chargeback là lát tiếp theo |
| Nguồn 3 (reference data & FX): `tohaku-sim reference`, nạp `raw.ref_*` (job `fx_rate_daily_job`, lịch `00:30` VN), chuẩn hoá `core.fx_rate`/`mcc`/`merchant_profile`/`merchant_pricing` (SCD2), 3 alert FX | `simulator/`, `pipelines/orchestration/dagster/`, `pipelines/transform/dbt/` | Đã làm, đã chạy thật trên stack local (dbt test 31/31, PR #11 xanh); test tích hợp CI chưa chạy, xem `docs/STATUS.md` (UNVERIFIED) |
| Monitoring lát lake: alert sink/Lakekeeper/Trino/landing/recon-verify, exporter trạng thái Dagster (dbt, landing, bảo trì, check, ngưỡng giữ snapshot, tuổi backup catalog), dashboard `Tohaku Lake` | `infra/monitoring/`, `tohaku_lake/metrics.py` | Đã làm; promtool pass. Chưa có Alertmanager |
| CI: `cdc.yml`, `lake.yml`, `simulator.yml` (mỗi PR); test tích hợp hằng đêm `lake-integration.yml` với `ci.compose.yml` và Postgres test `sim_test` (gồm `test_oltp_13_tables_lake.py`) | `.github/workflows/` | Đã làm; PR checks chạy xanh trên GitHub, `lake-integration` chạy trên stack local với override CI |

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

Trạng thái hiện tại của từng lát cắt: [docs/STATUS.md](docs/STATUS.md).

## Phạm vi bài toán

| Mức | Bài toán |
|---|---|
| **Lõi** | 1. Hiệu suất thanh toán · 2. Đối soát · 3. Phí & biên lợi nhuận |
| **Mở rộng** | 4. Refund & dispute/chargeback |
| **Để sau** | 5. Sức khỏe connector (realtime) · 6. Gian lận (DS) |
