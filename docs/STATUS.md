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
| **S8. Nguồn 3: Dữ liệu tham chiếu & tỷ giá** (`fx_rate`, `mcc`, `merchant_profile`, `merchant_pricing`, `fx_rate_daily_job`) | `2026-12-03-reference-data-source-3-design`, plan `2026-12-05-reference-data-source-3` | `UNVERIFIED` | `pytest` unit (`test_mcc`, `test_merchant_ref`, `test_fx_rate`, `test_landing_reference`, `test_landing_ingest`, `test_fx_rate_daily`, `test_metrics`); `dbt parse`; `dbt test`; `promtool test rules`; `lake-integration.yml` | Code, unit test (`simulator` 18 passed, `dagster` 64 passed), `ruff check`, `dbt parse` (exit 0) và `promtool` (`SUCCESS`) pass (2026-12-05). Đã chạy thật trên stack local (Lakekeeper + RustFS + Trino): nạp `375 fx_rate`, `981 mcc`, `33 merchant_profile`, `504 merchant_pricing`, `2 pricing_exceptions`, và `dbt test --select fx_rate mcc merchant_profile merchant_pricing assert_source3_dq --vars '{"ci_guards": true}'` đạt **31/31 PASS**. Ảnh chụp: `docs/superpowers/evidence/2026-12-05-source-3-reference-data/`. 2026-12-10: `test_dbt_source3_dq.py` (simulator `reference` + merchant_account nạp qua Kafka, `lake_dbt`, `dbt seed`) chạy `dbt test --select fx_rate mcc merchant_profile merchant_pricing assert_source3_dq` với `ci_guards`: 1 passed (14 phút 51 giây), có đối chứng âm (MCC sai làm check fail). Chưa chạy `lake-integration.yml` đầy đủ trên CI |
| **S9a. Phí và biên: chi phí connector** (`marts.fee_cost`, `marts.fee_variance`, `recon_fee_dbt_job`) | `2026-12-08-fee-margin-design`, plan `2026-12-08-fee-margin` (S9a: Task 0-6, mục "Định nghĩa hoàn thành") | `DONE` | `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_fee.py pipelines/orchestration/dagster/tests/integration/test_dbt_fee_answers.py -q` (cần `TOHAKU_TEST_OLTP_DSN`); unit Dagster | 2026-12-10, CHẠY THẬT qua Dagster (bằng chứng và ảnh: `docs/superpowers/evidence/2026-12-10-fee-margin/`): world 14 ngày (48.523 intent, 52.194 attempt) nạp vào namespace thật qua sink thật; `landing_ingest_job` 37,9 giây, `lake_dbt_job` 118,5 giây, `recon_fee_dbt_job` 99,1 giây (lần 2 không input mới: 120,4 giây, kết quả giống từng byte); `fee_cost` 37.655 dòng (`actual` 7.303, `estimated_missing_in_file` 11, `no_cost_source` 30.341), khớp `fee_expected.csv` 1.188/1.188 nhóm, 0 lệch; `fee_variance` 6 dòng bằng đúng 6 chênh phí cài sẵn; nạp bằng DebeziumFixtureProducer vào topic thật, chưa phải CDC Debezium thật. Trước đó 2026-12-10, stack `lake` đầy đủ cộng Postgres OLTP với migration Hyperswitch như `lake-integration.yml`: `test_dbt_fee_answers.py` 1 passed (`fee_cost` khớp `fee_expected.csv` từng nhóm ngày x merchant x network x tiền tệ, `fee_variance` khớp lỗi phí cài trong `recon_breaks.csv`); `test_recon_ibis_e2e.py` 1 passed; `test_dbt_fee.py` 8 passed (gồm `dbt test --select marts` với `ci_guards`). 2026-12-09: `test_dbt_recon.py` 22 passed; `test_dbt_recon_history.py`, `test_dbt_settlement.py`, `test_recon_verify_lake.py` 19 passed; unit Dagster 384, unit simulator 192; `scripts/check-gates.sh` exit 0. Chủ repo đã xác nhận §8.7/§8.8 (2026-12-10). Đo tải 2026-12-10 (spec §7.1, `test_fee_load.py`): full-recompute chịu khoảng 1 triệu attempt lịch sử ở Trino cỡ dev (S6 gãy trước, ở 2,2 triệu), 11 triệu ở 5 GB/node; giới hạn là bộ nhớ của view `stg_payment_attempt`, cần task riêng trước go-live. 2026-12-10 (sau rà soát, sửa lỗi `fee_cost` trùng dòng khi attempt có nhiều phiên bản `charged` và `recon_as_of` chỉ nhận run recon đã commit): `test_dbt_fee.py` 9 passed (1045 giây; test thứ 10 `recon_as_of` chạy riêng: 1 passed, 103 giây), `test_dbt_fee_answers.py` 1 passed (906 giây), `test_dbt_source3_dq.py` 1 passed (891 giây), `test_dbt_recon.py` 22 passed (1476 giây), unit Dagster 385, unit simulator 192, ruff, `check-gates.sh` exit 0. Không chạy lại `test_dbt_recon_history`, `test_dbt_settlement`, `test_recon_verify_lake`, `test_recon_ibis_e2e` (không đổi model recon; kết quả 2026-12-09 và 2026-12-10 ở trên). S3/S4/S5 vẫn `UNVERIFIED`, chưa chạy các test sink/events/13 bảng; S9a phụ thuộc phần đó. Giới hạn đã biết ở spec §9.9. S9b chưa bắt đầu, phụ thuộc SMT của S2 đang BLOCKED |

## Chưa bắt đầu

Theo `docs/02`: phí và biên lợi nhuận, refund và dispute/chargeback, sức khỏe connector realtime, gian lận (DS). Chưa có spec.

## Việc để đưa các lát `UNVERIFIED` về `DONE`

1. Chạy `tohaku-sim check` trên 12 tháng (S1).
2. Chạy `lake-integration` một lần đầy đủ, local hoặc xem lần chạy gần nhất trên CI, rồi ghi ngày và kết quả vào S3, S4, S6.
3. Đọc spec S5 và đối chiếu từng hạng mục với code.
4. Cập nhật `README.md` và `pipelines/README.md`: bảng thành phần trong `pipelines/README.md` mới chỉ có `ingestion/debezium`, chưa liệt kê `iceberg-sink`, `orchestration/dagster`, `transform/dbt`.
