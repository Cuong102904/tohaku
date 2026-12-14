# Bằng chứng chạy thật S11 (tầng phân tích: đối soát) qua Dagster

Ngày chạy: 2026-12-13, nhánh `feat/recon-analytics`. Spec: `docs/superpowers/specs/2026-12-13-recon-analytics-design.md`; plan: `docs/superpowers/plans/2026-12-13-recon-analytics.md`.

## Môi trường và giới hạn

- Stack `lake` local dùng chung (project `tohaku-recon`: Trino 484, Lakekeeper, RustFS, Kafka, Connect, Schema Registry). Dữ liệu nằm trong namespace riêng `test_tbef55969fc_raw|events|core|marts` do `test_dbt_recon_mart.py` nạp và giữ lại (`TOHAKU_TEST_KEEP_NAMESPACES=1`); không đụng namespace thật của ai.
- World simulator 14 ngày (2026-04-01 đến 2026-04-15), cả ba connector (Ibis, Kestrel, Heron) và sao kê ngân hàng. Dữ liệu giả lập, không có dữ liệu thẻ hay cá nhân thật.
- Đường nạp CDC dùng `DebeziumFixtureProducer` (như test tích hợp), chưa phải Debezium thật (S2 BLOCKED).
- Dagster: `dagster dev` tại máy (cổng 3110) với `demo_defs.py`: đúng assets, jobs, schedules của `tohaku_lake.definitions`, chỉ đổi resource `lake` sang prefix trên. Job chạy qua GraphQL `launchRun` (`launch_job.py`).
- Khóa S3 của stack: `TOHAKU_S3_CREDENTIALS_FILE` trỏ tới file mà stack đang mount (worktree `lat-b`); không đọc, không chép nội dung.

## Lệnh

```
# từ pipelines/orchestration/dagster
TOHAKU_RUN_LAKE_INTEGRATION=1 TOHAKU_TEST_OLTP_DSN=... TOHAKU_S3_CREDENTIALS_FILE=... TOHAKU_TEST_KEEP_NAMESPACES=1 \
  uv run pytest tests/integration/test_dbt_recon_mart.py -q -s
DAGSTER_HOME=<tmp> DEMO_PREFIX=test_tbef55969fc_ DEMO_LANDING=<pytest tmp>/landing \
  uv run dagster dev -f ../../../docs/superpowers/evidence/2026-12-13-recon-analytics/demo_defs.py -h 127.0.0.1 -p 3110
python3 launch_job.py recon_fee_dbt_job   # lần 1: SUCCESS 143,6 giây; lần 2 không input mới: SUCCESS 133,4 giây
```

`recon_dbt` trong Dagster lấy `as_of` = hôm nay giờ VN (2026-12-13), nên mọi khoản lệch của world tháng 4 nằm ở nhóm tuổi `>30`; đó là hành vi production. Test tích hợp kiểm ở các `as_of` gần dữ liệu (xem dưới).

## Ảnh

| File | Nội dung |
|---|---|
| `1-asset-graph-recon-mart.png` | Nhóm asset `recon_mart`: hai fact, `recon_open_item`, năm view KPI, `recon_break_list`, nguồn `core.recon_internal`, `recon_file_line`, `recon_bank_batch`, `fx_rate` |
| `1b-lineage-fct-recon-event.png` | Lineage ngược của `fct_recon_event` |
| `2-run-recon-fee-dbt-job.png` | Run `recon_fee_dbt_job`: `recon_dbt` rồi `fee_dbt` và `recon_mart_dbt` song song; test schema của mart pass |
| `3-jobs.png` | Danh sách job |
| `4-trino-kpi-recon.png` | KPI-RECON-01, 02, 03, 05 trên Trino |
| `5-trino-break-list.png` | KPI-RECON-04, `recon_break_list` theo subject, mẫu khoản lệch lớn nhất |

## Kết quả kiểm chứng (test `test_dbt_recon_mart.py`)

1. `as_of` = hạn hợp đồng + 1 của một dòng D3, trước ngày giao muộn: dòng đó là `missing_in_file`, mở, tuổi 1.
2. `as_of` + 5 ngày: mọi khoản mở có tuổi = ngày báo cáo − hạn, kể cả khoản core không tính lại (`last_evaluated_on` cũ hơn).
3. `as_of` = ngày giao cuối: build mart hai lần giống từng dòng; so với đáp án tính bằng Python thuần từ file đáp án simulator:
   - Ibis: 0 lệch ở fact (từng khóa) và mọi ô KPI.
   - Heron: 0 lệch, trừ 1 khóa thuộc lỗi có sẵn `sim_ledger_oltp` (bên dưới).
   - Kestrel: fact khớp mọi trạng thái trừ nhóm lỗi có sẵn `kestrel_fee`; KPI của Kestrel được kiểm bằng công thức tính lại từ fact.

## Lỗi có sẵn tìm ra (không thuộc S11, cần lát riêng)

| Mã | Số khóa | Mô tả |
|---|---|---|
| `kestrel_fee` | 3.841 | Phí kỳ vọng của core cho Kestrel thấp hơn biểu phí của simulator ở khoảng 1/5 số dòng (ví dụ Mastercard credit: core 1,98%, simulator và file 2,83%), nên core báo `fee` giả; 1.052 khoản downgrade cài sẵn bị core gắn `fee` thay vì `fee_downgrade`; 6 khoản `fx_diff` cài sẵn bị core gắn `fee` (thứ tự ưu tiên); 6 khoản `amount_diff` thành `both`. Hệ quả: KPI-RECON-01 của Kestrel 78,5% thay vì khoảng 99,8%. |
| `sim_ledger_oltp` | 1 | Ledger simulator ghi `settled` cho một charge Heron (`ch_D1HIz8z94c7GFgIAeo0gDQC3`) trong khi attempt OLTP vẫn `authorized`; core đúng khi coi dòng file là `missing_internal`. |

Test chỉ cho phép hai nhóm này đúng hình dạng mô tả, in số lượng, và fail nếu xuất hiện nhóm mới.
