# Bằng chứng chạy thật S12 (tầng phân tích: refund và dispute/chargeback)

Ngày chạy: 2026-12-16, nhánh `feat/disp-analytics`. Spec: `docs/superpowers/specs/2026-12-15-disp-analytics-design.md`; plan: `docs/superpowers/plans/2026-12-16-disp-analytics.md` (Task 7).

## Môi trường và giới hạn

- Stack `lake` local dùng chung (project `tohaku-recon`: Trino, Lakekeeper, RustFS, Kafka, Connect, Schema Registry), Postgres `tohaku-psp-oltp-1` database `oltp_test`. Dữ liệu nằm trong namespace riêng `test_tff20f09e05_raw|events|core|marts`, do `test_dbt_disp.py::test_disp_marts_match_the_simulator_answers` nạp và giữ lại (`TOHAKU_TEST_KEEP_NAMESPACES=1`).
- World simulator 45 ngày (2026-03-16 đến 2026-04-30), ba connector, file settlement và tham chiếu. Dữ liệu giả lập. World 14 ngày như S11 **không có dispute nào**, vì dispute mở 15–120 ngày sau capture (`docs/05`), nên test dùng cửa sổ 45 ngày của e2e recon.
- Đường nạp CDC dùng `DebeziumFixtureProducer`, chưa phải Debezium thật (S2 BLOCKED). Harness đọc Postgres, nơi chỉ còn dòng cuối của mỗi khóa. Vì vậy `refund` và `dispute` được phát lại **từng phiên bản** theo `disp_refund_versions.csv` và `disp_dispute_versions.csv` của simulator: cột theo dõi và thời điểm lấy từ file phiên bản, các cột khác lấy từ dòng OLTP cuối. Test khẳng định phiên bản cuối trùng dòng OLTP. Các mốc thời gian (`opened_at`, `dispute_stage_at`, `closed_at`, ngày refund `success`) cần history mà CDC thật mang theo.
- Dagster: `dagster dev` (cổng 3110) với `../2026-12-13-recon-analytics/demo_defs.py`, gồm đúng assets, jobs, schedules của `tohaku_lake.definitions` và chỉ đổi resource `lake` sang prefix trên. Job chạy qua GraphQL bằng `../2026-12-13-recon-analytics/launch_job.py`, ảnh chụp bằng `../2026-12-13-recon-analytics/shoot.py`. Ba script của S11 dùng lại nguyên vẹn, không chép.
- Khóa S3: `TOHAKU_S3_CREDENTIALS_FILE` trỏ tới file mà stack mount (worktree `lat-b`). Không đọc và không chép nội dung file này.

## Lệnh và kết quả

```
# từ gốc repo
TOHAKU_RUN_LAKE_INTEGRATION=1 TOHAKU_TEST_OLTP_DSN=postgresql://…/oltp_test TOHAKU_S3_CREDENTIALS_FILE=… TOHAKU_TEST_KEEP_NAMESPACES=1 \
  uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_disp.py -q -s -k simulator_answers
#   1 passed, 1409 giây (23 phút 29 giây)
uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_disp.py -q -k "not simulator_answers"
#   10 passed, 717 giây
# từ pipelines/orchestration/dagster
DAGSTER_HOME=<tmp> DEMO_PREFIX=test_tff20f09e05_ DEMO_LANDING=<pytest tmp>/landing \
  uv run dagster dev -f ../../../docs/superpowers/evidence/2026-12-13-recon-analytics/demo_defs.py -h 127.0.0.1 -p 3110
python3 launch_job.py disp_dbt_job   # lần 1: SUCCESS 40,5 giây; lần 2: SUCCESS 40,0 giây
```

Sau hai lần chạy, 8 bảng/view (`fct_refund`, `fct_dispute`, `kpi_disp_01..05`, `dispute_work_list`) giống nhau từng dòng (so hash của các dòng đã sắp xếp): `fct_refund` 3.200, `fct_dispute` 42, `kpi_disp_01` 1.620, `kpi_disp_02` 228, `kpi_disp_03` 14, `kpi_disp_04` 1, `kpi_disp_05` 9, `dispute_work_list` 0.

Trong Dagster, `disp_dbt` lấy `as_of` = ngày VN đầy đủ gần nhất (2026-12-15). Vì vậy `dispute_work_list` rỗng: mọi hạn phản hồi của world tháng 4 đã qua, và đó là hành vi production. Ảnh Trino (4, 5) chụp sau một lần `dbt build --select tag:disp` với `as_of=2026-04-30`, cùng `as_of` của test: PASS=27, 22,4 giây.

## Test toàn tuyến (`test_disp_marts_match_the_simulator_answers`)

Với mỗi `as_of` (2026-04-25 = ngày cuối trừ 5, rồi 2026-04-30 = ngày cuối), test build `tag:recon` (để có `core.money_event` và `core.settlement_line`), rồi build `tag:disp` hai lần. Sau đó test khẳng định:

1. Hai lần build cho cùng nội dung ở cả 8 bảng/view.
2. `fct_refund` và `fct_dispute` khớp `expected_facts` từng dòng, mọi ô của 5 view KPI và `dispute_work_list` khớp `expected_kpis` (Python thuần từ file đáp án simulator, `tests/support/disp_expected.py`). Kết quả: 0 dòng lệch.
3. Có ít nhất 1 vụ trong `dispute_work_list` (mỗi `as_of` có 2 vụ), có cả `fee_status = 'from_file'` và `'pending_file'`.

| `as_of` | fct_refund | fct_dispute | kpi_01 | kpi_02 | kpi_03 | kpi_04 | kpi_05 | work_list |
|---|---|---|---|---|---|---|---|---|
| 2026-04-25 | 2.836 | 31 | 1.456 | 228 | 9 | 1 | 6 | 2 |
| 2026-04-30 | 3.200 | 42 | 1.620 | 228 | 14 | 1 | 9 | 2 |

Ở `as_of` 2026-04-30, `fee_status` của 42 dispute là: `from_file` 33, `pending_file` 2, `not_applicable` 7.

## Sai lệch đã chẩn đoán trong lúc chạy

- **KPI-DISP-02 lệch 1 capture** (`merchant_1720000006`, JCB, tháng 4: đáp án 102, mart 101). Đây không phải lỗi SQL hay lỗi helper. Attempt `pay_prMbn5fnu9O9UzeSPu7l_1` là một status rollback cài sẵn (`docs/05` §4.7: `charged` rồi về `authorized`). Ledger ghi `settled`, nhưng harness chỉ phát dòng `payment_attempt` cuối (`authorized`), nên `core.money_event` không có capture này. Đây là cùng lỗ hổng `snapshot_rollback` mà S11 đã ghi nhận. Cách xử lý: `expected_kpis(..., skip_payments=...)` bỏ đúng các payment có `path = status_rollback` trong `orders_index.csv.gz` khỏi GMV và số capture của ledger. Test in ra số payment bị bỏ (6 ở world 45 ngày). Với CDC thật, tham số này rỗng.
- **Rủi ro `line_id` của Ibis** (plan): `line_id` của đáp án dùng `spec.settlement_date`, còn landing parser lấy `batch_id` từ tên file `STL-<yyyymmdd>.NN.002.CSV`. Tên file này cũng sinh từ `s.settlement_date` (`simulator/src/tohaku_sim/cli.py:414`, `writers/ibis_stl.py:81`), nên hai giá trị trùng nhau. Phần phí của test khớp, xác nhận điều này.
- **`not_null` của `*_amount_vnd`**: không fail. Bảng tỷ giá của world đủ cho mọi ngày có giao dịch ngoại tệ.

## Ảnh

| File | Nội dung |
|---|---|
| `1-asset-graph-disp.png` | Nhóm asset `disp`: `fct_refund`, `fct_dispute`, năm view KPI, `dispute_work_list`, các nguồn `stg_*`, `fx_rate`, `money_event` |
| `2-run-disp-dbt-job.png` | Run thứ hai của `disp_dbt_job`: SUCCESS, `dbt build --select tag:disp`, `as_of` 2026-12-15 |
| `3-runs.png` | Danh sách run: hai lần `disp_dbt_job` SUCCESS (bên dưới là hai run S11 cũ trong cùng `DAGSTER_HOME`) |
| `4-trino-kpi-disp.png` / `.html` | KPI-DISP-01..05 trên Trino. Ảnh chỉ thấy KPI-01, file HTML có đủ cả năm |
| `5-trino-dispute-work-list.png` / `.html` | `fct_dispute` theo trạng thái và `fee_status`, cùng 2 vụ trong `dispute_work_list` tại `as_of` 2026-04-30 |

`trino_html.py` sinh hai trang HTML: `uv run --project pipelines/orchestration/dagster python trino_html.py test_tff20f09e05_ out.html kpi|work`.
