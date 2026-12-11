# Bằng chứng chạy thật S9a (phí và biên: chi phí connector) qua Dagster

Ngày chạy: 2026-12-10, nhánh `feat/fee-margin`. Chạy trên stack `lake` đầy đủ của `docker-compose.yml` (project `tohaku-fee`), vào các namespace thật `raw`, `events`, `core`, `marts` (không có tiền tố `test_`). Dagster nạp đúng code của worktree (image build lại từ nhánh này; UI thấy `fee_dbt`, `recon_fee_dbt_job`).

## Dữ liệu và đường nạp

- Giả lập (simulator), không có dữ liệu thẻ hay cá nhân thật. Cửa sổ nhỏ: `backfill --from 2026-04-01 --to 2026-04-15` (14 ngày), rồi `settle --all-deliveries`, rồi `reference` (nguồn 3) vào `.data/landing` và `.data/answers`.
- OLTP: Postgres 17.11 thường (container `tohaku-fee-oltp`) với migration Hyperswitch. Số dòng: `payment_intent` 48.523, `payment_attempt` 52.194, `merchant_connector_account` 87, `merchant_account` 32.
- Đường nạp vào lake: KHÔNG phải CDC thật (OLTP này không bật logical replication, không có Debezium). Dùng `load_world.py`: cùng `DebeziumFixtureProducer` và cách mã hóa dòng như các test tích hợp, nhưng ghi vào topic thật `tohaku.oltp.public.*`; sink thật `tohaku-iceberg-cdc` (đăng ký bằng `register.sh`, riêng ở local đặt `COMMIT_MS=30000` thay vì 300000 cho nhanh) ghi vào `raw`. Khi go-live đổi nguồn bằng cấu hình sang Debezium thật, không đổi code pipeline.
- File landing (Ibis, 18 delivery, 7.314 capture; 4 file reference) qua `landing_ingest_job`.

## Lệnh

```
python3 launch_job.py landing_ingest_job     # 37,9 giây
python3 launch_job.py lake_dbt_job           # 118,5 giây
python3 launch_job.py recon_fee_dbt_job      # lần 1: 99,1 giây (recon_dbt rồi fee_dbt; fee_dbt 27,5 giây)
python3 launch_job.py recon_fee_dbt_job      # lần 2, không có input mới: 120,4 giây
uv run python verify_marts.py ../../../.data/answers   # từ pipelines/orchestration/dagster
```

`launch_job.py` gọi GraphQL của webserver (`launchRun`) và chờ trạng thái cuối, tức là cùng đường như bấm Launch trong UI. `as_of` của cả hai lần chạy là `2026-12-10` (ngày VN hôm nay, do `recon_dbt` lấy; `fee_dbt` lấy lại đúng giá trị đó từ `core.recon_run_input`).

## Ảnh

| File | Nội dung |
|---|---|
| `1-asset-graph-groups.png` | Đồ thị asset theo nhóm: landing, lake, recon (10) và fee (2, xanh), `fee` nằm sau `recon` và `lake` |
| `1b-fee_cost-lineage.png` | Lineage upstream của `marts/fee_cost`: recon, landing, lake. Một node đỏ là `raw/ibis_stl_line` (xem Ghi chú) |
| `2-run-recon-fee-dbt-job.png` | Run `b9643cd1` của `recon_fee_dbt_job`: Success, 12 asset, hai bước `recon_dbt` rồi `fee_dbt` đều Succeeded, test `not_null` của `fee_variance` pass, tổng 0:01:39 |
| `3-schedule-recon-dbt-daily.png` | Schedule `recon_dbt_daily` (06:15 Asia/Ho_Chi_Minh) có Target là `recon_fee_dbt_job` |
| `3b-jobs.png` | Danh sách job: `recon_fee_dbt_job` hai lần chạy thành công (hai vạch xanh) |
| `4-trino-results.png` / `.txt` | Kết quả Trino: `fee_cost` theo `cost_status`, mẫu 10 dòng, 6 dòng `fee_variance`, so sánh với `fee_expected.csv` và `recon_breaks.csv` |

## Kết quả

`marts.fee_cost`: 37.655 dòng. Theo `cost_status`: `actual` 7.303 dòng, tổng `cost_minor` 159.293.448; `estimated_missing_in_file` 11 dòng, 147.090; `no_cost_source` 30.341 dòng (connector `kestrel`, không có biểu phí hay file nên cost NULL, đúng thiết kế). Tổng `cost_minor` 159.440.538.

So với `fee_expected.csv` (từng nhóm ngày x merchant x network x tiền tệ, connector `ibis`): 1.188 nhóm mong đợi, 1.188 nhóm thực tế, 0 nhóm lệch. Tổng `gmv_minor` 6.922.097.290, `expected_cost_minor` 159.438.356, `file_cost_minor` 159.293.448, số attempt có trong file 7.303: cả bốn khớp đúng.

`marts.fee_variance`: 6 dòng, đúng bằng 6 chênh phí cài sẵn trong `recon_breaks.csv` (khoảng cách tuyệt đối > 1 minor), `variance_minor` khớp từng dòng.

Idempotency: chạy `recon_fee_dbt_job` lần 2 không thêm input, kết quả Trino giống từng byte (`cmp` hai bản `4-trino-results`, và hash SHA-256 của toàn bộ `fee_cost` và `fee_variance` trước/sau trùng nhau; 37.655 và 6 dòng).

## Ghi chú

- Asset `raw/ibis_stl_line` đỏ do check `ibis_file_fresh` (file Ibis mới nhất không quá 2 ngày làm việc): dữ liệu giả lập mang ngày tháng 4/2026 còn đồng hồ là 2026-12-10. Không liên quan S9a, không phải lỗi; trên dữ liệu thật check này dùng đúng.
- `docker compose up --wait` chạy lần hai trên stack đã bootstrap thì `lakekeeper-init` thoát mã 1 (`CatalogAlreadyBootstrapped`, HTTP 400) và chặn các service phụ thuộc; ở đây phải `up --no-deps` các service còn lại. Chạy sạch lần đầu thì không gặp. Đã ghi nhận, chưa sửa (ngoài phạm vi S9a).
- Thư mục `.data/landing` do Docker tạo với chủ root; đã `chown` về user thường để simulator ghi được.
- Không tìm thấy lỗi S9a nào trong lần chạy này.
