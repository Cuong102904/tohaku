# Thiết kế lát S10 — Tầng phân tích: hiệu suất thanh toán (`marts.fct_*`, `marts.kpi_perf_*`)

- **Ngày:** 2026-12-10
- **Trạng thái:** DONE (2026-12-11). Đã cài và kiểm chứng (đáp án 0 lệch, chạy thật qua Dagster, đo tải 1x); chủ repo quyết định bỏ đo tải 10x (rủi ro mở ở §7). Spec và plan mỗi bên qua một vòng `plan-critic`; chủ repo đã chọn A1 và B1 (2026-12-10). Plan: [2026-12-10-perf-analytics.md](../plans/2026-12-10-perf-analytics.md).
- **Tham chiếu:** [02-business-problems.md](../../02-business-problems.md) §4.6 và §5 (KPI-PERF-01..06), [decisions/006](../../decisions/006-tech-stack-lakehouse.md) mục "Chưa quyết" (mô hình gold, semantic layer), [decisions/009](../../decisions/009-lake-layers-raw-events-core.md), [decisions/010](../../decisions/010-recon-incremental-and-status-history.md), [specs/2026-12-08-fee-margin-design.md](2026-12-08-fee-margin-design.md) §7.1 (đo tải).
- **Nguồn ý tưởng:** bản nháp "Marts Kimball cho PSP" (artifact của chủ repo), đã được rà soát; mục 10 ghi những gì giữ lại và những gì bỏ.

## 1. Mục tiêu

ADR 006 để ngỏ hai việc: mô hình gold (Kimball) và semantic layer (định nghĩa KPI theo ID). Lát này quyết cả hai, bằng cách làm trọn một bài toán: **hiệu suất thanh toán**, 6 KPI. Lý do chọn bài toán này trước:

- Dữ liệu lớn nhất của dự án (payment attempt), nguồn đã nằm trong `core`; chạy được trên dữ liệu giả lập mà không cần S2 (nghiệm thu trên nguồn thật vẫn chờ S2, xem §3).
- Nó sinh ra các dim dùng chung (ngày VN, merchant, connector, nhóm lỗi) mà RECON, FEE, DISP dùng lại.
- Câu hỏi của Payment Ops rõ ràng: "hôm qua connector nào tụt tỷ lệ thành công, vì lỗi gì?"

## 2. Phạm vi

### Goals
1. `marts.fct_payment_attempt` (grain: một attempt, trạng thái hiện hành) và `marts.fct_payment_order` (grain: một intent).
2. Dim dùng chung: `dim_date`, `dim_merchant`, `dim_connector`, `dim_error_group` (dựng lại hoặc bọc `core`, không sao chép dữ liệu).
3. Sáu view `marts.kpi_perf_01..06`, mỗi view định nghĩa công thức của đúng một KPI **một lần**, có test.
4. Chịu được dữ liệu đến muộn và dữ liệu tham chiếu đổi (attempt đổi trạng thái sau nửa đêm, intent có attempt ngày sau, `fx_rate` đến muộn, `as_of` tiến) mà không cần logic tập khóa phức tạp: bảng trạng thái hiện hành tăng dần, fact dựng lại toàn bộ.
5. Đáp án độc lập: simulator ghi `answers/perf/` ở hai grain (attempt, intent); test so khớp tuyệt đối.
6. Đo tải theo bậc như S9a, ghi vào mục 7.

### Non-goals
- Dashboard hay chọn công cụ BI (Metabase đã chọn ở ADR 006; việc nối nó là lát riêng).
- RECON, FEE-01/03, DISP: mỗi bài toán một lát. FEE-02/04 đã có `marts.fee_cost`, `fee_variance` (S9a), không dựng lại.
- Công cụ semantic layer ngoài dbt (MetricFlow, Cube): ghi nhận là phương án, không dựng.
- Chặn gian lận theo thời gian thực (bài toán 5).

### Anti-goals
- Không lưu tỷ lệ đã tính sẵn ở bảng nào mà cắt theo chiều ngoài danh sách cố định không làm được. Fact lưu số đếm và số tiền cộng được; tỷ lệ chỉ sinh ra ở view KPI.
- Không có hai nơi cùng định nghĩa một công thức.
- Không dùng `now()` trong logic KPI; mọi mốc thời gian là `as_of` của lần chạy (như `recon_as_of`).
- Không để mart làm rơi im lặng attempt không phân loại được: gắn cờ, không bỏ.

## 3. Ràng buộc đã kiểm với code

- `core.stg_payment_attempt` và `stg_payment_intent` dùng `cdc_dedup`: **giữ mọi phiên bản**, chỉ khử trùng theo (khóa chính, `source_lsn`), bằng cửa sổ `row_number()` trên toàn lịch sử. Chưa có model "trạng thái hiện hành".
- Spec S9a §7.1 đã đo: cửa sổ đó hết bộ nhớ ở Trino cỡ dev khi vượt khoảng 1 triệu attempt. Bộ lọc theo `created_at` hay `date_vn` không phải cột `PARTITION BY` nên không giúp gì: dù fact có tăng dần, mỗi lần chạy vẫn dựng cửa sổ trên toàn lịch sử (suy luận từ `cdc_dedup.sql`; xác nhận bằng `EXPLAIN ANALYZE` ở Task 0). Mức tải đích: 11 triệu attempt lịch sử, không vượt 5 GB mỗi node.
- Kết quả của fact **phụ thuộc cả dữ liệu ngoài nguồn CDC**: `gateway_status_map` (nhóm lỗi), `fx_rate` (quy đổi VND, có thể đến muộn), `merchant_profile` và `is_test`, `test_mode` của connector, và `as_of` (3DS bỏ ngang). Một attempt kẹt ở `authentication_pending` không bao giờ có phiên bản CDC mới nhưng vẫn đổi từ "đang chờ" sang "bỏ ngang" khi `as_of` tiến. Vì vậy tập khóa "đổi theo LSN" không đủ để biết dòng nào cần tính lại (`fee_cost.sql` dựng lại toàn bộ đúng vì lý do này).
- Mốc đồng bộ đúng của lớp events là `raw_snapshot_id` / `raw_committed_at` (`events_load.sql`), không phải `source_lsn`: dòng snapshot của nhiều merchant có thể dùng chung một LSN (`cdc_dedup.sql`), nên mốc `source_lsn > x` có thể bỏ sót dòng.
- `dbt-trino` `delete+insert` chỉ xóa các khóa có mặt trong batch mới, nên một ngày mất hết dòng không bị xóa; và là hai commit Iceberg riêng nên giữa hai lệnh view thấy ngày trống. Đây là lý do bỏ `delete+insert` theo ngày (dạng đã có sẵn trong repo là `merge` theo khóa tự nhiên: `recon_capture_event.sql`, `recon_internal.sql`).
- `core.merchant_profile` là bảng SCD2 theo file (`effective_from`, `effective_to`), ghép theo **ngày VN**. Hiện chưa lọc theo `as_of` (ghi nhận ở S9a).
- Tên model thật: `stg_gateway_status_map`, `stg_merchant_connector_account`, `stg_payment_attempt`, `stg_payment_intent`, `merchant_profile`, `business_calendar`, `fx_rate`.
- **Nhóm lỗi:** `gateway_status_map` không suy ra được đúng 6 nhóm của `docs/02` §5 (`error_category` gộp `restricted_card` với `suspected_fraud`; `unified_code` UE_1000 trải trên 4 nhóm). Cột `router_error` mang nhóm chỉ là quy ước của simulator (`gsm.py`), không phải hợp đồng của Hyperswitch, nên nền tảng không được đọc nó.
- **Chiều cắt có sẵn:** chỉ `card_network` (không có BIN, issuer, quốc gia phát hành, thiết bị: `payment_method_data` bị chặn bởi `column-policy.yaml`; mở lại phụ thuộc SMT của S2, đang BLOCKED). Các chiều đó ngoài phạm vi lát này, ghi rõ trong mô tả view.
- Simulator hiện **không** ghi đáp án cho PERF (`writers/answers.py`). Phải thêm trước khi kiểm KPI nào.
- Luật từ `docs/02`: `router_declined` không tính vào auth rate; "attempt đầu tiên" là attempt đã gửi connector có `created_at` sớm nhất; loại connector `test_mode` (§4.3) và merchant `is_test`.
- **Phụ thuộc:** lát này đọc `core` (S4), landing/reference (S6, S8) đang `UNVERIFIED`, và dùng dữ liệu nạp qua `DebeziumFixtureProducer` cho tới khi S2 hết `BLOCKED`. Không "chờ S2" theo nghĩa nó không cần S2 để chạy trên dữ liệu giả lập, nhưng nghiệm thu trên nguồn thật vẫn chờ S2.

## 4. Các phương án đã cân nhắc

| | Mô tả | Được | Mất |
|---|---|---|---|
| A. `agg_kpi_*` dựng lại toàn bộ (bản nháp artifact) | Fact → bảng tử/mẫu theo chiều cố định | Dashboard đọc nhanh | Gãy ở ~1 triệu attempt do cửa sổ `cdc_dedup`; chiều ngoài danh sách phải qua view thứ hai (hai nơi định nghĩa công thức) |
| B. Fact tăng dần `delete+insert` theo `date_vn` (bản v1 của spec này) | | | **Loại:** không xóa được ngày mất hết dòng; hai commit; mốc LSN bỏ sót; vẫn dựng cửa sổ toàn lịch sử; không bắt được thay đổi từ `as_of`, `fx_rate`, `gateway_status_map` |
| C. Chỉ view trên `stg_*` | | Ít code nhất | Quét toàn lịch sử mỗi truy vấn; hết bộ nhớ ở ~1 triệu attempt |
| **D. Bảng trạng thái hiện hành (incremental) + fact dựng lại toàn bộ + view KPI** (chọn) | Task 0 dựng `core.attempt_current`, `core.intent_current` (một dòng mỗi khóa, `merge` theo khóa, tập khóa theo `raw_snapshot_id`). Hai fact là `table` + `on_table_exists: replace` trên hai bảng đó, như `fee_cost`. KPI là view | Khử trùng một lần nên hết cửa sổ toàn lịch sử (sửa luôn giới hạn của S6 và S9a); mọi thay đổi của dữ liệu tham chiếu, `fx_rate`, `as_of` tự đúng; mỗi lần chạy là một commit; một nơi định nghĩa công thức | Chi phí tuyến tính theo số attempt hiện hành (~11 triệu dòng hẹp); chuyển fact sang `merge` theo khóa chỉ khi số đo cho thấy cần (như S9a §9.2) |

Chọn D theo đề xuất của review `plan-critic` (2026-12-10), vì nó là phương án duy nhất vừa bỏ được giới hạn bộ nhớ đã đo vừa đúng khi dữ liệu tham chiếu đổi.

## 5. Thiết kế

### 5.0 Task 0: bảng trạng thái hiện hành (`core`)

- `core.attempt_current`: một dòng mỗi `(attempt_id, merchant_id)`, là phiên bản có `source_lsn` lớn nhất (hòa thì `kafka_ts`, `kafka_offset`). `core.intent_current`: một dòng mỗi `(payment_id, merchant_id)`.
- `incremental`, `incremental_strategy='merge'`, `unique_key` là khóa tự nhiên, chỉ giữ các cột fact cần (không `SELECT *`), phân vùng `month(created_at)`. Mốc là `raw_committed_at` (id snapshot Iceberg không tăng đơn điệu; `events_load.sql` cũng theo `committed_at`), biên `>=` để xử lý lại an toàn. Nhánh tăng dần không đọc lại lịch sử events: cửa sổ chạy trên `dòng events mới UNION ALL dòng hiện hành của các khóa đó`. Watermark NULL (bảng rỗng) coi như lần đầu. Chạy trong `perf_dbt`, không trong `lake_dbt` `eager`.
- **Xóa CDC:** plan phải xác định cột đánh dấu delete của events và xử lý tường minh (loại khỏi bảng hiện hành, có test); spec này chưa giả định tên cột.
- Test: chạy hai lần giống từng byte; kết quả bằng kết quả của `stg_*` + cửa sổ trên tập dữ liệu nhỏ (so tương đương); dòng đến muộn và trùng LSN không bị bỏ sót.
- Đo `EXPLAIN ANALYZE` trước và sau để chứng minh hết cửa sổ toàn lịch sử, ghi vào §7. Nếu đo cho thấy không hết, dừng và báo chủ repo trước khi viết fact.
- Bảo trì: `maintenance.py` ném `ValueError` với tầng `marts` trong `optimize_sql`, và `maintenance_tables` chỉ lặp `("raw","events") × SOURCE_TABLES`. Thêm nhánh `marts` và hai bảng `core.*_current`, kèm unit test.

### 5.1 Fact (dựng lại toàn bộ, `table` + `on_table_exists: replace`)

**`marts.fct_payment_attempt`** — một dòng mỗi `(attempt_id, merchant_id)` từ `attempt_current`.

| Nhóm cột | Cột |
|---|---|
| Khóa | `attempt_id`, `merchant_id`, `payment_id`, `connector` |
| Thời gian | `created_at` (UTC), `date_vn`, `hour_vn` (theo `created_at`) |
| Phân loại | `status`, `is_sent`, `is_approved`, `is_declined`, `is_blocked` (`router_declined`), `error_group`, `error_hardness`, `three_ds`, `three_ds_outcome` (`none`/`passed`/`failed`/`abandoned`), `retry_type`, `payment_method`, `card_network`, `amount_band` |
| Số đo (cộng được) | `amount_minor`, `currency`, `amount_vnd` (quy đổi theo `fx_rate` của ngày VN của `created_at`) |
| Kiểm soát | `source_lsn`, `as_of` |

- Loại merchant `is_test` và connector `test_mode`, giống `fee_cost`.
- `as_of`: ngày của lần chạy (kiểu `as_of.sql`). Mốc cắt 3DS = 00:00 giờ VN của ngày `as_of + 1`, đổi sang UTC. `abandoned` = `authentication_pending` và `created_at + phiên ≤ mốc cắt`. Không dùng `now()`.
- **Nhóm lỗi:** bảng `core.perf_error_group` do tohaku sở hữu, ánh xạ `(connector, error_code)` → `error_group`, `error_hardness` (model với các dòng nhúng sẵn, không dùng dbt seed vì nạp seed lần hai làm Lakekeeper báo "Failed to create transaction"). Mã chưa có trong bảng vào `unclassified`; có test hợp đồng (mã lạ không làm vỡ fact) và test ngưỡng tỷ lệ `unclassified`. Simulator ghi đáp án từ `DeclineCode.group` của chính nó, độc lập với seed.

**`marts.fct_payment_order`** — một dòng mỗi `(payment_id, merchant_id)` có ít nhất một attempt `is_sent`, từ `intent_current` và `fct_payment_attempt`.

Cột: `date_vn` (theo `created_at` của intent), `attempts_sent`, `first_sent_connector`, `first_sent_status`, `first_error_group`, `final_status`, `is_converted`, `is_rescued`, `rescue_kind` (`auto_retry`/`manual_retry`/`mixed`), `amount_minor`, `amount_vnd`.

### 5.2 Dim

| Dim | Nguồn | Ghi chú |
|---|---|---|
| `dim_merchant` | `core.merchant_profile` | ghép theo `date_vn` vào `[effective_from, effective_to)` |
| `dim_connector` | `stg_merchant_connector_account` | tên hư cấu theo `docs/05`; không cần `connector_cost` cho PERF |
| `dim_error_group` | `core.perf_error_group` | nguồn duy nhất của nhóm lỗi |

`dim_date` hoãn tới khi có người dùng (`business_calendar` mang tag `recon` và cần `recon_run_input`). Fact lưu khóa tự nhiên, không lưu surrogate key SCD2.

### 5.3 View KPI (semantic layer của lát này)

Mỗi KPI-ID một view `marts.kpi_perf_NN`: **tử số và mẫu số cộng được** cộng cột tỷ lệ, ở grain `date_vn × connector × merchant_id` kèm các chiều cắt có trong lake (`card_network`, `payment_method`, `three_ds`, `hour_vn`, `amount_band`, `currency`; xem §3 về BIN/issuer). Công thức nguyên văn từ `docs/02`; KPI-ID ghi trong `description` dbt.

| View | Dựa trên | Ghi chú |
|---|---|---|
| `kpi_perf_01` | `fct_payment_attempt` | theo số lượng và theo giá trị; loại `is_blocked` |
| `kpi_perf_02` | `fct_payment_order` | ngày theo intent |
| `kpi_perf_03` | `fct_payment_order` | tách `rescue_kind` |
| `kpi_perf_04` | `fct_payment_attempt` | Declined + Blocked theo `error_group`; theo dõi `unclassified` |
| `kpi_perf_05` | `fct_payment_order` | kèm phân bố 1, 2, 3, ≥4 |
| `kpi_perf_06` | `fct_payment_attempt` | tách `failed` và `abandoned` |

### 5.4 Làm tươi

Một job Dagster (`perf_dbt_job`, lịch `perf_dbt_daily` 06:30 giờ VN) chạy `core.perf_error_group`, `core.*_current` (incremental), hai fact (replace), các view và test, tất cả cùng tag `perf`. Fact không có logic tăng dần, nên dữ liệu đến muộn, đổi dữ liệu tham chiếu hay `as_of` tiến đều cho kết quả đúng ở lần chạy sau. Nếu §7 cho thấy fact không đạt ngân sách, chuyển fact sang `merge` theo khóa, kèm danh sách đủ các nguồn làm mất hiệu lực (gateway map, fx, merchant, connector, `as_of`) và cách mỗi nguồn mở rộng tập khóa; việc đó cần spec bổ sung, không làm im lặng.

## 6. Kiểm chứng bằng đáp án độc lập

Simulator ghi hai file đáp án, tính từ sổ sự kiện (`OrderPlan.events`), không từ SQL hay OLTP đã ghi; không import giữa simulator và nền tảng:

- `answers/perf_attempt_expected.csv`: grain `date_vn của attempt × connector × merchant × currency × card_network × status_class × error_group × error_hardness × three_ds_outcome × retry_type`, giá trị `n_attempts`, `amount_minor`.
- `answers/perf_order_expected.csv`: grain `date_vn của intent × merchant × currency × first_sent_connector × first_sent_class × attempts_sent × is_converted × is_rescued × rescue_kind`, giá trị `n_orders`, `amount_minor` (`first_sent_class` cho phép kiểm mẫu số của PERF-03).
- `answers/perf_meta.json`: `as_of` = ngày cuối cửa sổ và `three_ds_timeout_minutes`. Mốc cắt của simulator (`vn_datetime(run_to)`) bằng mốc cắt của dbt khi dbt chạy với đúng `as_of` này, nên cả hai cùng coi một attempt 3DS là `abandoned` hay `pending`.

Đáp án chỉ tính cho luồng prod của engine (merchant test và sandbox không qua `on_order`) và bỏ sự kiện sau `run_to`; nền tảng loại cùng tập đó bằng `merchant_profile.is_test` và `merchant_connector_account.test_mode`.

Test tích hợp (mẫu `test_dbt_fee_answers.py`):
1. Hai fact khớp hai file đáp án, 0 lệch.
2. Mỗi `kpi_perf_NN` khớp công thức tính lại bằng Python từ file đáp án.
3. Bất biến đúng đắn: mỗi intent có tối đa một attempt `approved`; ở mức tổng toàn kỳ, số đơn thành công ≤ số attempt thành công. **Không** kiểm "PERF-02 ≥ PERF-01 theo từng ngày", vì hai KPI quy về hai ngày khác nhau (`docs/02` §4.5) và có thể đảo thứ tự.
4. Kịch bản biên (fixture): attempt tạo 23:50 UTC; capture 17:30 UTC sang ngày VN kế; attempt đổi trạng thái muộn; 3DS bỏ ngang với `as_of` trong và ngoài phiên; intent có attempt kéo qua nhiều ngày; ngày mất hết dòng; mã lỗi mới chưa có trong seed; `fx_rate` đến muộn đổi `amount_vnd`; dòng trùng LSN.

## 7. Tải và giới hạn tài nguyên

`test_perf_load.py` (`TOHAKU_PERF_LOAD_SCALE`, `TOHAKU_PERF_LOAD_DAYS`, `TOHAKU_PERF_VERSIONS`): nạp thẳng vào `events.payment_attempt` và `events.payment_intent` bằng SQL Trino `k x 3.000` attempt mỗi ngày trong một năm, mỗi attempt 5 phiên bản CDC (started, authorizing, ... trạng thái cuối), mỗi ngày một INSERT (như bảng events thật: mỗi file một lần nạp, nên khoảng `raw_committed_at` của file hẹp). Mỗi bước là một lần chạy dbt; ghi giây, bộ nhớ đỉnh của truy vấn lớn nhất (REST của Trino) và số dòng mọi truy vấn của bước đã đọc.

**Kết quả đo 2026-12-11, bậc 1x** (1.095.000 attempt, 5.475.000 phiên bản mỗi bảng events), trên Trino của stack local với giới hạn bộ nhớ mỗi node 768 MB (`query.max-memory-per-node`, như môi trường dev của S9a):

| Bước | Giây | Bộ nhớ đỉnh | Dòng đọc |
|---|---|---|---|
| `attempt_current` và `intent_current`, lần đầu | 83,9 | 410 MB | 21,9 triệu |
| cùng hai bảng, +1 ngày (kèm cập nhật 10% khóa hôm trước, 1% khóa của ngày thứ 30) | 21,7 | 74 MB | 5,0 triệu |
| `fct_payment_attempt` (cùng dim) | 30,3 | 269 MB | 1,1 triệu |
| `fct_payment_order` | 36,8 | 361 MB | 6,6 triệu |
| sáu view KPI (mỗi view một `SELECT count(*)`) | 3,8 tổng | 37 MB | 5,9 triệu |

Bằng chứng: `docs/superpowers/evidence/2026-12-11-perf-analytics/load-1x-365d.log`.

**Điều đã học:**
1. Bản đầu của `*_current` dùng `row_number()` trên toàn bộ dòng rộng của events và **vượt giới hạn 768 MB ngay ở 1x** (`EXCEEDED_LOCAL_MEMORY_LIMIT`, `PagesToPagesIndexes` 720 MB). Đã đổi: bản thắng của mỗi khóa tìm bằng `GROUP BY` trên cột khóa hẹp (`max_by` theo `source_lsn`, tie theo `kafka_offset`), bộ nhớ theo số khóa chứ không theo số phiên bản, rồi nối lại cột đầy đủ. Từ 768 MB+ xuống 410 MB ở lần nạp đầu.
2. Chạy tăng dần giữ bộ nhớ phẳng (74 MB so với 410 MB), nhưng số dòng đọc tỷ lệ với **số khóa hiện hành** (đọc bảng hiện hành khoảng ba lượt: mốc, ghép khóa, đích của `MERGE`), không với số phiên bản. Lợi ích chính là bộ nhớ, thời gian giảm vừa phải (83,9 s xuống 21,7 s, trong đó khoảng 15 s là chi phí khởi động dbt).
3. **Bậc 10x (11 triệu attempt, 5 GB mỗi node) không đo: chủ repo quyết định bỏ (2026-12-11).** Máy dev không đủ RAM để dựng Trino 5 GB bên cạnh stack đang chạy, và RustFS của stack chung bị OOM kill ở giới hạn 512 MB (đã nâng lên 2 GB với sự đồng ý của chủ repo). Ngoại suy tuyến tính từ 1x: lần nạp đầu khoảng 4,1 GB, `fct_payment_order` khoảng 3,6 GB, +1 ngày khoảng 0,7 GB; lần nạp đầu vượt ngân sách 4 GB của plan nên A7 chỉ đạt ở 1x; rủi ro được chủ repo chấp nhận. Việc cần làm trước go-live: đo 10x trên Trino 5 GB, và nếu lần nạp đầu vượt ngân sách thì nạp theo lô khóa băm (một lần, có runbook).

Giới hạn kế thừa từ S9a vẫn còn ở các lát khác: bộ nhớ của view `stg_payment_attempt` (cửa sổ toàn lịch sử) vẫn chặn S6 và S9a; S10 không dùng view đó nên không bị.

## 8. Định nghĩa hoàn thành

| # | Điều kiện | Lệnh / bằng chứng |
|---|---|---|
| A0 | `attempt_current`, `intent_current` đúng và hết cửa sổ toàn lịch sử | `test_dbt_perf_current.py` + `EXPLAIN ANALYZE` trước/sau ghi ở §7 |
| A1 | Simulator sinh hai file đáp án, có unit test, không import nền tảng | `pytest simulator` |
| A2 | 2 fact, 4 dim, seed nhóm lỗi dựng được; test khóa, not-null, accepted_values | `dbt test --select marts` (với `ci_guards`) |
| A3 | 6 view KPI; công thức khớp `docs/02` | test §6.2 |
| A4 | Khớp đáp án 0 lệch | `test_dbt_perf_answers.py` |
| A5 | Chạy lại hai lần giống từng byte; kịch bản biên §6.4 xanh | test tích hợp |
| A6 | Dữ liệu tham chiếu hoặc `as_of` đổi thì kết quả đổi đúng ở lần chạy sau | fixture §6.4 |
| A7 | Có số đo theo bậc và đạt ngân sách §7; nếu không đạt thì lát này **không** `DONE` | bảng §7 |
| A8 | Chạy thật qua Dagster (`perf_dbt_job`) trên namespace thật, có ảnh chụp; ghi rõ nạp bằng `DebeziumFixtureProducer` hay CDC thật | thư mục `docs/superpowers/evidence/` |
| A9 | `STATUS.md` cập nhật kèm lệnh verify; `scripts/check-gates.sh` exit 0 | log |

## 9. Quyết định

**Đã chốt (chủ repo, 2026-12-11), lệch `docs/02` A5:** hiệu suất làm tươi **hằng ngày** (`perf_dbt_daily`), không hằng giờ, vì dựng lại hai fact hằng giờ để lại khoảng 168 bản mỗi fact trong lịch sử snapshot (`expire_snapshots` không dưới 7 ngày). Muốn hằng giờ thì chuyển fact sang `merge` tăng dần (spec bổ sung).

**Đã chốt (chủ repo, 2026-12-11): bỏ đo tải 10x.** A7 chỉ có số đo 1x; ngoại suy 10x của lần nạp đầu là khoảng 4,1 GB, vượt ngân sách 4 GB của plan. Rủi ro này được chấp nhận và ghi ở §7; làm trước go-live nếu dữ liệu thật gần 11 triệu attempt.

**Đã khép (không cần hỏi):**
- Merchant `is_test` bị loại khỏi mọi KPI: `docs/05` dòng 85 ("Mọi KPI phải loại hai merchant test") và OQ-04-01.
- "Treo quá 24 giờ" và `integrity_failure` (`docs/02` §4.4) thuộc RECON, không làm ở S10.

**Chủ repo chọn:**
- **A. Xử lý lịch sử attempt.** A1 (đề xuất): Task 0, hai bảng trạng thái hiện hành tăng dần, fact chạy trên đó; đạt mục tiêu 11 triệu attempt; thêm một task. A2: bỏ Task 0, fact đọc thẳng `stg_*` như `fee_cost`; chạy tới khoảng 1 triệu attempt ở dev, và S10 không đạt A7 nên chưa được DONE. A3: bảng `agg_kpi_*` (bản nháp artifact), loại vì cùng giới hạn như A2 và hai nơi định nghĩa công thức.
- **B. Mốc bỏ ngang 3DS.** B1 (đề xuất): `authentication_pending` quá `three_ds_timeout_minutes` (biến dbt, mặc định 15) kể từ `created_at` của chính attempt; trước go-live phải kiểm hạn 3DS thật của acquirer. B2: quá `session_expiry` của intent (simulator đặt bằng lúc tạo intent + 15 phút, không gia hạn khi retry; chưa xác minh Hyperswitch thật coi đây là hạn của mọi attempt).

Spec này viết theo A1 và B1; nếu chọn khác thì sửa §4, §5.0, §5.1 tương ứng.

## 10. Quan hệ với bản nháp artifact "Marts Kimball cho PSP"

**Giữ:** chọn quy trình rồi mới chọn fact; khóa tự nhiên và ghép dim theo `date_vn`; mỗi KPI có đáp án; fact refund, dispute, chargeback mang ngày riêng (các lát sau); tách cohort khỏi ngày sự kiện cho FEE-03 (cần Tài chính chốt).

**Bỏ hoặc đổi:** `agg_kpi_*` (§4); `fct_settlement_line` cho FEE-02/04 (đã có `fee_cost`, `fee_variance`); phụ thuộc "Lát A", quyết định 011, nhánh Kestrel/Heron chưa vào `main`; số 6 fact so với 7 dòng bus matrix (chốt lại ở spec RECON, FEE, DISP).

## 11. Thứ tự các lát tiếp theo (dự kiến, mỗi lát một spec)

S10 PERF (lát này; Task 0 cũng gỡ giới hạn bộ nhớ của S6, S9a) → S11 RECON → S9b FEE-01/03 (chờ S2, quyết cohort với Tài chính) → S12 DISP.
