# tohaku — Digital Payments Data Platform

Nền tảng dữ liệu cho một **PSP / payment gateway / payment orchestrator**: đưa dữ liệu giao dịch từ OLTP sang một lakehouse và trả lời các câu hỏi nghiệp vụ của PSP bằng KPI có định nghĩa rõ, kiểm chứng được. Trọng tâm là **OLAP**; OLTP chỉ là nguồn đầu vào.

- **Đầu vào:** DB giao dịch (OLTP) dùng schema [Juspay Hyperswitch](https://github.com/juspay/hyperswitch), file settlement và sao kê của acquirer, bảng biểu phí và tỷ giá.
- **Đầu ra:** các bảng `marts` và view KPI trong Iceberg, đọc bằng Trino.
- **Dữ liệu hiện là giả lập.** Nguồn thật chưa được bàn giao; `simulator/` sinh dữ liệu kèm đáp án cài sẵn để kiểm tra độ đúng của pipeline. Khi go-live chỉ đổi nguồn bằng cấu hình, không viết lại code.

## Bài toán giải quyết

Bốn bài toán, định nghĩa và KPI đầy đủ ở [docs/02](docs/02-business-problems.md). Mỗi KPI có ID dạng `KPI-<NHÓM>-NN`.

| Bài toán | Câu hỏi | Kết quả trong lake |
|---|---|---|
| **Hiệu suất thanh toán** | Tỷ lệ duyệt, lý do từ chối, 3DS, connector nào tốt hơn? | `marts.fct_payment_attempt`, `fct_payment_order`, `kpi_perf_01..06` |
| **Đối soát** | Tiền PSP ghi nhận có khớp file settlement và sao kê ngân hàng không? Giao dịch nào lệch? | `core.recon_*`, `marts.fct_recon_*`, `kpi_recon_01..05`, `recon_break_list` |
| **Phí và biên lợi nhuận** | Phí connector thực tế so với biểu phí hợp đồng, lệch bao nhiêu? | `marts.fee_cost`, `marts.fee_variance` |
| **Refund, dispute, chargeback** | (mở rộng, chưa làm) | — |

Để sau: sức khỏe connector theo thời gian thực, mô hình phát hiện gian lận (DS).

## Kiến trúc

```mermaid
flowchart LR
  SIM[simulator<br/>PSP và acquirer giả lập] --> PG[(PostgreSQL OLTP<br/>schema Hyperswitch)]
  SIM --> LAND[/file settlement,<br/>tỷ giá, biểu phí/]
  PG -- CDC --> K[(Kafka)]
  K --> RAW
  LAND --> RAW
  subgraph lake [Iceberg lakehouse, đọc bằng Trino]
    RAW[raw<br/>nguyên văn, giữ vĩnh viễn] --> EV[events<br/>phẳng, còn bản trùng] --> CORE[core<br/>khử trùng, trạng thái hiện tại, đối soát] --> MARTS[marts<br/>fact, KPI]
  end
  DAG[Dagster<br/>lịch, bảo trì, kiểm tra] -. điều phối dbt .-> lake
```

- **Sơ đồ này là bản rút gọn, chưa đủ các lớp** (còn thiếu monitoring, data governance và một số thành phần khác); sẽ cập nhật khi hai phần đó xong.
- **Ba lớp trước `marts`** đặt tên theo chức năng: `raw` (≈ bronze), `events` (≈ bronze), `core` (≈ silver), `marts` (≈ gold). Lý do ở [decisions/009](docs/decisions/009-lake-layers-raw-events-core.md).
- **CDC:** PostgreSQL → Debezium → Kafka → Iceberg sink. Chi tiết ở [pipelines/ingestion/debezium](pipelines/ingestion/debezium/README.md) và [pipelines/ingestion/iceberg-sink](pipelines/ingestion/iceberg-sink/README.md).
- **Biến đổi:** dbt-trino. **Điều phối:** Dagster (lịch, bảo trì Iceberg, asset check). **Hạ tầng:** Lakekeeper (catalog), RustFS (object store), Trino, Prometheus/Grafana.
- Simulator và nền tảng **không import lẫn nhau**; nền tảng chỉ đọc nguồn qua hợp đồng dữ liệu (CDC, file landing, bảng tham chiếu).

## Cấu trúc thư mục

| Thư mục | Nội dung |
|---|---|
| [simulator/](simulator/README.md) | Sinh dữ liệu giả vào Postgres và landing, kèm đáp án để kiểm tra |
| [pipelines/ingestion/](pipelines/README.md) | `debezium` (CDC), `iceberg-sink` (Kafka → Iceberg `raw`) |
| [pipelines/transform/dbt/](pipelines/transform/dbt/README.md) | Model dbt: `events`, `core`, `marts` |
| [pipelines/orchestration/dagster/](pipelines/orchestration/dagster/README.md) | Dagster (package `tohaku_lake`): job, lịch, sensor, bảo trì, nạp file landing |
| [infra/](infra/services) | Cấu hình dịch vụ (Kafka Connect, Trino, Lakekeeper, RustFS), monitoring |
| [docs/](docs) | Nghiệp vụ, nguồn dữ liệu, quyết định, spec và plan |
| [scripts/](scripts) | `init.sh` (baseline offline), `check-gates.sh` (cổng trước khi bàn giao) |

## Chạy thử

Yêu cầu: Docker Compose, [uv](https://docs.astral.sh/uv/).

```bash
scripts/init.sh              # kiểm tra offline: lock, unit test simulator, debezium, dagster
scripts/check-gates.sh       # lint và kiểm tra quy tắc repo (chạy trước khi bàn giao)
```

- Sinh dữ liệu giả: [simulator/README.md](simulator/README.md) (dựng Postgres, `tohaku-sim backfill`, `tohaku-sim check`).
- Dựng lake (Kafka, Iceberg sink, Lakekeeper, RustFS, Trino, Dagster): [pipelines/orchestration/dagster/README.md](pipelines/orchestration/dagster/README.md) và [pipelines/ingestion/iceberg-sink/README.md](pipelines/ingestion/iceberg-sink/README.md).
- Test tích hợp cần stack `lake`: chạy ở CI `lake-integration.yml` hoặc tay.

## Đọc gì trước

| # | Tài liệu | Nội dung |
|---|---|---|
| 01 | [payment-basics](docs/01-payment-basics.md) | Thanh toán online hoạt động thế nào: các bên, dòng tiền, vòng đời giao dịch, từ điển |
| 02 | [business-problems](docs/02-business-problems.md) | Các bài toán PSP, KPI |
| 03 | [data-sources](docs/03-data-sources.md) | Dữ liệu lấy từ đâu |
| 04 | [oltp-schema-reference](docs/04-oltp-schema-reference.md) | 13 bảng OLTP, từ điển cột, ánh xạ KPI |
| 05 | [fake-data-rules](docs/05-fake-data-rules.md) | Luật sinh dữ liệu giả và đáp án |
| 06 | [fee-margin-rules](docs/06-fee-margin-rules.md) | Quy tắc phí và biên |

Các quyết định (chọn gì, vì sao): [docs/decisions/](docs/decisions/). Thiết kế từng lát cắt: [docs/superpowers/specs/](docs/superpowers/specs/).

## Phạm vi và giới hạn

- Dữ liệu là giả lập; nghiệm thu CDC với PostgreSQL nguồn thật và benchmark còn chờ nguồn được bàn giao.
- Dự án xây từng lát cắt theo [decisions/006](docs/decisions/006-tech-stack-lakehouse.md), mỗi lát có spec và plan riêng.
- **Tiến độ, bằng chứng và phần còn BLOCKED của từng lát nằm ở [docs/STATUS.md](docs/STATUS.md)** (nguồn duy nhất, đừng sao chép sang đây). Quy ước code và git cho người và agent: [AGENTS.md](AGENTS.md).
