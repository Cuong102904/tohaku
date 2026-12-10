# Trạng thái các lát cắt

Đây là bảng trạng thái duy nhất mà agent và người đọc đầu tiên mỗi session. Mọi thay đổi trạng thái của một lát phải cập nhật file này trong cùng PR với thay đổi code.

**Cập nhật lần cuối:** 2026-12-03, trên nhánh `feat/oltp-full-tables` (đồng bộ `customer/main` `bc2f461`). Cột Bằng chứng chỉ ghi những gì đã chạy thật; phần còn lại ghi rõ là chưa kiểm hoặc đang `BLOCKED`.

## Cách dùng trong một session

1. Đọc `AGENTS.md`, rồi file này.
2. Chạy `scripts/init.sh`. Nếu kết quả RED thì sửa trước khi làm việc mới.
3. Chọn **một** lát đang `IN PROGRESS` hoặc `NOT STARTED`. Không mở lát thứ hai khi lát đầu chưa có bằng chứng xong.
4. Làm theo spec và plan của lát đó trong `docs/superpowers/`.
5. Chạy lệnh verify của lát; ghi kết quả thật vào cột Bằng chứng.
6. Cập nhật file này, ghi phần còn BLOCKED, rồi bàn giao theo mục "Phối hợp nhiều agent" của `AGENTS.md`.

## Quy ước trạng thái

| Trạng thái | Nghĩa |
|---|---|
| `DONE` | Mọi tiêu chí xong đều có bằng chứng chạy thật, ghi ngày và lệnh |
| `IN PROGRESS` | Đang làm, chưa đủ bằng chứng |
| `BLOCKED` | Phần còn lại cần thứ bên ngoài repo (ghi rõ thứ gì) |
| `NOT STARTED` | Chưa có code |
| `UNVERIFIED` | Có code, test hoặc tài liệu nói là xong, nhưng chưa ai chạy lại để có bằng chứng. Không được hiểu là xong |

Một lát chỉ được `DONE` khi cột Bằng chứng có output của lệnh verify. "Đã viết code" hay "đã viết test" không đủ. Test chạy bằng fixture không thay được nghiệm thu trên nguồn thật khi tiêu chí xong yêu cầu nguồn thật.

## Lát cắt

Spec nằm ở `docs/superpowers/specs/`, plan ở `docs/superpowers/plans/`.

| Lát | Spec, plan | Trạng thái | Lệnh verify | Bằng chứng và phần còn thiếu |
|---|---|---|---|---|
| **S1. Simulator** (dữ liệu giả OLTP, đáp án cài sẵn; có thêm `settle` cho file landing) | `2026-10-09-data-generator-design`, plan `2026-10-09-simulator-slice-1` | `UNVERIFIED` | `scripts/init.sh` (unit); `uv run --project simulator tohaku-sim check` (cần Postgres, xem `simulator/README.md`) | Unit: 179 passed; integration Postgres + resume (`test_postgres_sink`, `test_resume_equivalence`): 10 passed (2026-12-03); `tohaku-sim check` profile `e2e_fast.yaml`: 26/26 PASS (2026-12-02). Thiếu bằng chứng `tohaku-sim check` trên 12 tháng cấu hình chuẩn; chạy và ghi lại thì đổi thành `DONE` |
| **S2. CDC PostgreSQL → Kafka** (Debezium) | `2026-10-19-cdc-slice-2-design`, plans `2026-10-20-cdc-slice-2` và `2026-10-20-cdc-real-source` | `BLOCKED` | `pipelines/ingestion/debezium/scripts/test-stack.sh unit\|source\|recovery\|wal-loss\|benchmark` | Unit: 261 passed (2026-12-02); `reconcile` 13 bảng trên `sim_test` đạt `0/0/0` (2026-12-03). CDC-01..14 và benchmark cần nguồn OLTP thật, chưa được bàn giao. Bảng chi tiết: `pipelines/ingestion/debezium/README.md#trạng-thái-nghiệm-thu` |
| **S2b. Avro và Schema Registry cho CDC** | `2026-10-21-cdc-avro-registry-design`, plan cùng tên, `decisions/008` | `BLOCKED` | `test-stack.sh registry` | Code, 41 fixture Avro và unit test xanh; `test_fixture_registry.py`: 3/3 passed (2026-12-03). Test tích hợp trên nguồn thật BLOCKED cùng S2 |
| **S3. Ingest Kafka → Iceberg** (Lakekeeper, RustFS, Trino, profile `lake`) | `2026-11-06-bronze-iceberg-ingest-design`, plan cùng tên; thiết kế lại ở `2026-11-07-bronze-raw-redesign-design` | `UNVERIFIED` | `.github/workflows/lake-integration.yml` (chạy stack Docker, nightly trên CI) | Đã chạy local `test_sink.py` (8/8 qua 2 lượt: 7/8 + `test_ic26` 1/1 với `.secrets`), `test_oltp_13_tables_lake.py` (3/3) (2026-12-03). Chưa chạy lại `ic07`/`ic12` (`TOHAKU_ALLOW_DISRUPTIVE_TESTS=1`) và bản nightly CI trên GitHub; nghiệm thu nguồn thật BLOCKED cùng S2 |
| **S4. Ba lớp `raw` → `events` → `core`** (dbt, Dagster lên lịch và bảo trì) | `2026-11-07-bronze-raw-redesign-design`, plan `2026-11-07-raw-events-core`, `decisions/009` | `UNVERIFIED` | `scripts/init.sh` (unit Dagster); `lake.yml` (dbt parse); `lake-integration.yml` | Unit Dagster: 369 passed, `dbt parse` exit 0, `test_dbt_events.py`: 13/13 passed, `test_dagster_lake.py`: 12 passed / 2 disruptive skipped (2026-12-03). Đã materialize 13 bảng vào namespace mặc định qua Dagster UI + RustFS + Trino (`docs/superpowers/evidence/2026-12-02-oltp-full-tables/`). Thiếu lượt chạy `lake-integration.yml` đầy đủ kèm `ic07`/`ic12` |
| **S5. Củng cố lake cho production** | `2026-11-12-lake-production-hardening-design`, plan cùng tên | `UNVERIFIED` | như S4 | Chưa đọc spec để đối chiếu từng hạng mục với code; cần làm trước khi đổi trạng thái |
| **S6. Đối soát giao dịch capture** (Ibis, landing ingest, dbt recon) | `2026-11-13-recon-ibis-capture-design`, plan cùng tên, `decisions/010` | `UNVERIFIED` | như S4, thêm `tohaku-sim settle` | Đã chạy local `test_dbt_recon.py`: 22/22 passed (3 batch trước nâng Trino `3g`) và `test_recon_ibis_e2e.py`: 1/1 passed với Trino `3g` (2026-12-02). Chưa chạy lại `test_dbt_settlement.py`, `test_dbt_recon_history.py`, `test_recon_verify_lake.py` trong đợt này. Ảnh cũ: `docs/superpowers/evidence/2026-12-01-recon-ibis/` |
| **S7. Mở rộng toàn bộ 13 bảng OLTP** (CDC, Iceberg raw → events → core, simulator, runbook) | `2026-12-01-oltp-full-tables-design`, plan `2026-12-02-oltp-full-tables` | `BLOCKED` | `scripts/init.sh`; `test_oltp_13_tables_lake.py`; `test_oltp_13_tables_e2e.py`; `test_postgres_sink.py` + `test_resume_equivalence.py` | Offline unit (`simulator` 179, `debezium` 261, `dagster` 369, `dbt parse` exit 0), `test_oltp_13_tables_lake.py` (3/3), `test_oltp_13_tables_e2e.py` (1/1, 157.48s), `test_postgres_sink` + `test_resume_equivalence` (10/10) và namespace mặc định (12 `raw` / 13 `events` / 13 `core`, `reconcile` 0/0/0) đều xanh trên `sim_test` (2026-12-03). Ảnh mới: `docs/superpowers/evidence/2026-12-02-oltp-full-tables/`. Phần nghiệm thu trên Postgres nguồn thật vẫn BLOCKED cùng S2 |
| **S8. Nguồn 3: Dữ liệu tham chiếu & tỷ giá** (`fx_rate`, `mcc`, `merchant_profile`, `merchant_pricing`, `fx_rate_daily_job`) | `2026-12-03-reference-data-source-3-design`, plan `2026-12-05-reference-data-source-3` | `UNVERIFIED` | `pytest` unit (`test_mcc`, `test_merchant_ref`, `test_fx_rate`, `test_landing_reference`, `test_landing_ingest`, `test_fx_rate_daily`, `test_metrics`); `dbt parse`; `dbt test`; `promtool test rules`; `lake-integration.yml` | Code, unit test (`simulator` 18 passed, `dagster` 64 passed), `ruff check`, `dbt parse` (exit 0) và `promtool` (`SUCCESS`) pass (2026-12-05). Đã chạy thật trên stack local (Lakekeeper + RustFS + Trino): nạp `375 fx_rate`, `981 mcc`, `33 merchant_profile`, `504 merchant_pricing`, `2 pricing_exceptions`, và `dbt test --select fx_rate mcc merchant_profile merchant_pricing assert_source3_dq --vars '{"ci_guards": true}'` đạt **31/31 PASS**. Ảnh chụp: `docs/superpowers/evidence/2026-12-05-source-3-reference-data/`. Chưa chạy `lake-integration.yml` đầy đủ trên CI |
| **Lát A. Money event, đối soát Ibis, fraud report** | `2026-12-10-money-event-recon-ibis-fraud-design`, plan `2026-12-10-money-event-recon-ibis-fraud` | `UNVERIFIED` | `scripts/check-gates.sh`; `uv run --project pipelines/orchestration/dagster pytest tests/integration/test_dbt_recon.py test_dbt_connector_cost.py test_landing_lake.py test_reference_source_3_lake.py test_dbt_fraud_report.py test_dbt_money_event.py`; test dài `TOHAKU_RUN_LONG_E2E=1 ... test_money_event_recon_e2e.py` | Đã chạy (2026-12-10, nhánh Lát A): unit simulator 211, pipeline 381 passed; lake: `test_dbt_recon` 22/22, `test_dbt_connector_cost` 1/1, `test_landing_lake` 2/2, `test_reference_source_3_lake` 1/1, `test_dbt_fraud_report` 1/1, `test_dbt_money_event` 4/5 (1 test chưa xanh, chưa điều tra trong đợt này). **Chưa kiểm chứng:** `test_dbt_settlement`, `test_dbt_recon_history`, `test_recon_verify_lake`, `test_recon_ibis_e2e` và e2e 9 tháng `test_money_event_recon_e2e`, vì stack lake dùng chung (`tohaku-fee`) bị một phiên khác dỡ nhiều lần giữa các lượt chạy. S6 vì vậy vẫn `UNVERIFIED` (spec Lát A §6): phần `recon_affected_keys`, `as_of` và landing ingest chưa có bằng chứng chạy lại |
| **Lát B. Kestrel, Heron, sao kê ngân hàng, đối soát batch** | `2026-12-10-kestrel-heron-bank-statement-design`, plan `2026-12-10-kestrel-heron-bank-statement` | `UNVERIFIED` | `scripts/check-gates.sh`; `.../tests/integration/test_settlement_three_connectors_e2e.py` (`TOHAKU_RUN_LONG_E2E=1`) | Đã chạy (2026-12-10, nhánh `feat/lat-b`): unit simulator 250, pipeline 412 passed, `scripts/check-gates.sh` xanh. **Chưa kiểm chứng (đã viết, chưa chạy):** mọi test dbt/lake của Lát B (`test_dbt_settlement`, `test_dbt_recon_history`, `test_dbt_bank_recon`, `test_recon_verify_lake`, `test_recon_ibis_e2e`) và cả hai e2e dài (`test_money_event_recon_e2e`, `test_settlement_three_connectors_e2e`), vì stack lake dùng chung bị dỡ nhiều lần; chưa có số recall, báo nhầm, số batch khớp sao kê, thời gian `recon_dbt` ba connector (Task 15). **BLOCKED:** Task 2 (spike), 4, 5 (`region_type` vào lake, điền ngược) vì thiếu `TOHAKU_SOURCE_HANDOFF_FILE`; trong e2e `region_type` là NULL nên biểu phí khớp qua dòng wildcard. Nhánh converter `feat/planb-task2-converter` chưa merge. **Cần duyệt:** giá trị biểu phí Kestrel và Heron là giả định của ta, chưa có nguồn |

## Chưa bắt đầu

Theo `docs/02`: phí và biên lợi nhuận, refund và dispute/chargeback, sức khỏe connector realtime, gian lận (DS). Chưa có spec.

## Việc để đưa các lát `UNVERIFIED` về `DONE`

1. Chạy `tohaku-sim check` trên 12 tháng (S1).
2. Chạy `lake-integration` một lần đầy đủ, local hoặc xem lần chạy gần nhất trên CI, rồi ghi ngày và kết quả vào S3, S4, S6.
3. Đọc spec S5 và đối chiếu từng hạng mục với code.
4. Cập nhật `README.md` và `pipelines/README.md`: bảng thành phần trong `pipelines/README.md` mới chỉ có `ingestion/debezium`, chưa liệt kê `iceberg-sink`, `orchestration/dagster`, `transform/dbt`.
