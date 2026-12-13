# Bằng chứng chạy thật S10 (tầng phân tích: hiệu suất thanh toán) qua Dagster

Ngày chạy: 2026-12-11, nhánh `feat/perf-analytics`. Spec: `docs/superpowers/specs/2026-12-10-perf-analytics-design.md`; plan: `docs/superpowers/plans/2026-12-10-perf-analytics.md`.

## Môi trường và giới hạn của lần chạy

- Stack `lake` local dùng chung (project `tohaku-recon`: Trino 484 với giới hạn 768 MB mỗi node, Lakekeeper, RustFS, Kafka, Connect, Schema Registry), với sự đồng ý của chủ repo. Dữ liệu nằm trong namespace riêng `test_perfdemo01_raw|events|core|marts` và topic `tohaku.oltp.perfdemo01.public.*`, không đụng namespace thật của ai.
- Dagster: `dagster dev` chạy tại máy (cổng 3100) với `demo_defs.py`, tức đúng assets, jobs, schedules của `tohaku_lake.definitions`, chỉ đổi resource `lake` sang prefix trên. UI, GraphQL `launchRun` và dbt đều chạy thật. `TOHAKU_PERF_AS_OF=2026-04-14` ghim `as_of` về ngày cuối cửa sổ của simulator (cửa sổ 2026-04-01 đến 2026-04-15), để mốc cắt 3DS của dbt trùng mốc của simulator; production không đặt biến này và `as_of` là hôm qua giờ VN.
- Đường nạp vào lake KHÔNG phải CDC Debezium thật (OLTP là Postgres thường, không bật logical replication): `DebeziumFixtureProducer` (cùng mã hóa như test tích hợp) ghi vào topic, sink Iceberg Kafka Connect thật ghi vào `raw`. Nghiệm thu trên nguồn thật vẫn chờ S2.
- Dữ liệu là giả lập (simulator, seed cố định), không có dữ liệu thẻ hay cá nhân thật. Số dòng: OLTP `payment_intent` 48.523, `payment_attempt` 52.194, `merchant_connector_account` 87, `merchant_account` 32 (giống bằng chứng S9a: cùng seed).
- Sự cố môi trường trong lúc làm, đã xử lý: RustFS của stack chung (giới hạn 512 MB) bị OOM kill hai lần khi tôi chạy test; đã `docker start` lại và, với sự đồng ý của chủ repo, nâng giới hạn lên 2 GB (`docker update --memory 2g`). Khóa S3 của stack lấy từ `lat-b/.secrets` cũng với sự đồng ý của chủ repo.

## Lệnh

```
# từ pipelines/orchestration/dagster, với TOHAKU_S3_CREDENTIALS_FILE trỏ tới khóa RustFS của stack
uv run python ../../../docs/superpowers/evidence/2026-12-11-perf-analytics/load_demo_world.py   # simulator + nạp 14 ngày
DAGSTER_HOME=<tmp> TOHAKU_PERF_AS_OF=2026-04-14 uv run dagster dev -f .../demo_defs.py -h 127.0.0.1 -p 3100
python3 launch_job.py landing_ingest_job      # 20,9 giây
python3 launch_job.py lake_dbt_job            # 83,6 giây (không còn dựng *_current: loại tag:perf)
python3 launch_job.py perf_dbt_job            # lần 1: 42,1 giây (perf_error_group, attempt_current, intent_current, 2 fact, 3 dim, 6 view, test)
python3 launch_job.py perf_dbt_job            # lần 2, không input mới: 43,9 giây
uv run python verify_perf.py ../../../.data/perfdemo/answers
uv run python cross_check.py
```

`launch_job.py` gọi GraphQL `launchRun` của webserver, tức cùng đường như bấm Launch trong UI.

## Ảnh

| File | Nội dung |
|---|---|
| `1-asset-graph-groups.png` | Đồ thị asset theo nhóm: landing, lake, recon, fee và **perf (14 asset)** phía sau lake |
| `1b-fct_payment_attempt-lineage.png` | Lineage upstream của `marts/fct_payment_attempt`: `attempt_current`, `perf_error_group`, `dim_connector`, `dim_merchant`, `fx_rate` |
| `2-run-perf-dbt-job.png` | Run `3a4b0d0e` của `perf_dbt_job`: Success, 14 asset, `dbt build ... --select tag:perf` với `as_of 2026-04-14` |
| `2b-run-lake-dbt-job.png` | Run `39990c8f` của `lake_dbt_job`: Success, 30 asset (không có asset perf) |
| `3-schedule-perf-dbt-daily.png` | Schedule `perf_dbt_daily`, 06:30 Asia/Ho_Chi_Minh, target `perf_dbt_job`, mặc định tắt |
| `3b-jobs.png` | 10 job của code location, có `perf_dbt_job` |
| `4-trino-results-top.png`, `4-results.txt` | Kết quả `verify_perf.py` và `cross_check.py` đọc từ Trino |
| `load-1x-365d.log` | Dòng `PERF_LOAD` của phép đo tải 1x |

## Kết quả

### Đúng (A3, A4, A5)

`verify_perf.py` so hai fact với hai file đáp án mà simulator tính độc lập từ `OrderPlan`:

- `fct_payment_attempt` 50.391 dòng: 17.193 nhóm mong đợi, 17.193 nhóm thực tế, **0 nhóm lệch** (số attempt và tổng `amount_minor` từng nhóm khớp). 52.194 attempt trong `attempt_current` trừ 1.803 attempt của merchant thử nghiệm và connector sandbox.
- `fct_payment_order` 45.547 dòng: 4.184 nhóm, **0 lệch**.
- Sáu view KPI khớp công thức tính lại từ file đáp án (tử số, mẫu số theo ngày × connector × merchant): `kpi_perf_01` 1.084 dòng, `02` 1.083, `03` 997, `05` 1.083, `06` 1.083, 0 lệch; `kpi_perf_04` kiểm trong test tích hợp.
- Chạy lại `perf_dbt_job` không input mới: SHA-256 của `fct_payment_attempt` (`6b06851b14c55299`) và `fct_payment_order` (`9fff2db8acd8a08e`) giống hệt kết quả của bản cài trước khi đổi macro `current_state_of`, tức giống từng byte.

### Chất lượng phân tích (A9)

Báo cáo "sáng thứ hai" cho 2026-04-14 (trong `4-results.txt`): connector heron auth rate 73,9% (1.073 lần gửi), ibis 76,8% (650), kestrel 81,7% (1.377); rớt 3DS 9,4%, 9,6%, 7,7%; nguyên nhân thất bại hàng đầu là `customer_card` (34,1%), `issuer` mềm (20,9%), `authentication` (17,1%); 2.863 đơn, conversion 84,4%, 577 đơn có lần gửi đầu bị từ chối, cứu được 131 (22,7%), 1,08 lần thử mỗi đơn.

Đối chiếu độc lập với cấu hình simulator (`simulator/config/default.yaml`, `expected_stats.json`), cả cửa sổ 14 ngày:

| Chỉ số | Đo được | Cấu hình/kỳ vọng của simulator |
|---|---|---|
| Tỷ lệ chấp thuận khi loại attempt rớt 3DS, heron | 80,53% | 80,47% (xác suất chấp thuận trung bình) |
| cùng chỉ số, ibis | 78,40% | 78,41% |
| cùng chỉ số, kestrel | 84,04% | 84,09% |
| Số lần authorize (attempt gửi trừ rớt 3DS) | heron 16.448, ibis 9.707, kestrel 21.265 | 16.445, 9.700, 21.263 |
| Rớt 3DS (PERF-06) | 8,01% (thất bại 4,72%, bỏ ngang 3,29%) | `three_ds_drop_rate` 8% (thất bại 4,8%, bỏ ngang 3,2%) |
| Mã lỗi chưa phân loại trong lỗi không phải xác thực | 0,64% | `unmapped` 0,5 / 80,5 = 0,62% |
| Retry cứu đơn (PERF-03) | tự động 1.096, do khách 709, hỗn hợp 171 | `auto_retry_share` 0,60, `manual_retry_share` 0,25 |

Hai điều đáng ghi nhận:

1. **KPI-PERF-01 theo định nghĩa của `docs/02` thấp hơn tỷ lệ chấp thuận của issuer khoảng 2,8 điểm** (heron 77,75% so với 80,5%) vì nhóm Declined gồm cả `authentication_failed` (khách rớt 3DS, chưa tới issuer). Khi loại các attempt đó thì khớp xác suất cài sẵn trong ±0,06 điểm. Không phải lỗi mart: mart đúng `docs/02`; đã thêm ghi chú vào `docs/02` PERF-01. Nên cân nhắc thêm KPI phụ "tỷ lệ chấp thuận của issuer" (loại rớt 3DS) nếu Payment Ops muốn tách hai nguyên nhân.
2. Số đo ngoài phạm vi KPI: `unclassified` 0,64% nằm đúng ở mức mã `unmapped` cài sẵn, nên cảnh báo "tỷ lệ chưa phân loại" của PERF-04 hoạt động với dữ liệu giả lập.

### Hiệu năng (A7)

Bậc 1x đo trên Trino 768 MB mỗi node (xem spec mục 7 và `load-1x-365d.log`): lần nạp đầu `*_current` 83,9 giây, đỉnh 410 MB; +1 ngày 21,7 giây, đỉnh 74 MB; `fct_payment_attempt` 30,3 giây, 269 MB; `fct_payment_order` 36,8 giây, 361 MB; sáu view 3,8 giây. Bản đầu dùng `row_number()` trên dòng rộng vượt 768 MB ngay ở 1x, đã đổi sang chọn bản thắng bằng `GROUP BY` hẹp. **Bậc 10x chưa đo** (cần Trino 5 GB mỗi node; máy không đủ RAM cạnh stack đang chạy): ngoại suy tuyến tính lần nạp đầu khoảng 4,1 GB, vượt ngân sách 4 GB của plan, chủ repo quyết định bỏ đo 10x (2026-12-11) và chấp nhận rủi ro này; A7 chỉ có số đo 1x.

### Test tích hợp trên stack thật

`test_dbt_perf_current.py` 7 passed (240 giây); `test_dbt_perf.py` 15 passed (851 giây); `test_dbt_perf_answers.py` 1 passed (324 giây, world 14 ngày của test: 3 kiểm tra trên cùng một lần nạp); `test_perf_load.py` 1x 365 ngày 1 passed (895 giây).

## Ghi chú

- Dagster ở stack chung (`tohaku-recon-dagster-*`) chạy mã của worktree khác nên không có `perf_dbt_job`; vì vậy chạy `dagster dev` tại máy với cùng code location.
- Kịch bản bỏ ngang 3DS của lần chạy này dùng `as_of` ghim; ngày thường `perf_as_of()` trả hôm qua giờ VN, attempt của hôm nay còn `pending`.
- Chiều BIN, issuer, quốc gia phát hành, thiết bị chưa có trong lake (`payment_method_data` bị chặn ở `column-policy.yaml`): chỉ `card_network` có. Mở lại phụ thuộc SMT của S2 (đang BLOCKED).
- `lakekeeper`: nạp dbt seed lần hai vào cùng bảng Iceberg lỗi "Failed to create transaction" (drop rồi tạo lại ngay). Vì vậy `perf_error_group` là model có dòng nhúng sẵn (CREATE OR REPLACE), không phải seed; các seed khác của repo chỉ nạp một lần nên chưa gặp.
- Không có dữ liệu thẻ hay cá nhân thật trong mọi file của thư mục này.
