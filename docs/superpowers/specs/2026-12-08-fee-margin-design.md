# Thiết kế lát S9 — Phí và biên lợi nhuận (`marts.fee_*`)

- **Ngày:** 2026-12-08
- **Trạng thái:** Bản nháp v3 sau hai vòng `plan-critic`. Chờ chủ repo xác nhận §8.7 và §8.8 (plan Task 0.1). S9a là bảng tính lại toàn bộ; nguồn `region_type` (S9b) nằm ở mục 8.
- **Tham chiếu:** [02-business-problems.md](../../02-business-problems.md) §4 và §7 (KPI-FEE-01..04), [03-data-sources.md](../../03-data-sources.md) §4, [05-fake-data-rules.md](../../05-fake-data-rules.md) §8, [decisions/008](../../decisions/008-avro-schema-registry-cdc.md), [decisions/010](../../decisions/010-recon-incremental-and-status-history.md), [S8 design](2026-12-03-reference-data-source-3-design.md)

> **Sửa đổi 2026-12-09 (sau review `plan-critic`, chủ repo đồng ý): S9a dùng bảng tính lại toàn bộ, không incremental.** `fee_cost` và `fee_variance` là `table` + `on_table_exists: replace` (như `connector_cost`, `settlement_line`), dùng chung `as_of` và `run_id` của `recon_run_input`. Vì vậy **không có `marts.fee_run` và không có tín hiệu `min_changed_*`**; các mục §5 (b), §9.2, §9.2b và §9.2c dưới đây chỉ áp dụng nếu sau này chuyển sang incremental, và việc chuyển đó chỉ làm khi số đo khối lượng và thời gian (plan Task 0.3) cho thấy full rebuild không đủ. Bảng số đo và giới hạn tài nguyên ghi vào §7. Các điểm về hạt attempt (§9.1), làm tròn (§9.4), `cost_status` và FX không đổi.

## 1. Mục tiêu

Trả lời "PSP lãi hay lỗ ở đâu" theo merchant, connector và card network, bằng tầng `marts` đầu tiên của dự án cho bài toán 3. Đầu vào đã có trong `core`: `stg_payment_attempt`, `merchant_pricing` (SCD2), `connector_cost`, `settlement_line`, `recon_internal`, `fx_rate`, `merchant_profile`.

## 2. Phạm vi

### Goals
1. `marts.fee_revenue` (FEE-01): doanh thu MDR mỗi capture.
2. `marts.fee_cost` (FEE-02): chi phí connector mỗi capture.
3. `marts.fee_margin_daily` (FEE-03): biên và biên % trên GMV.
4. `marts.fee_variance` (FEE-04): chênh lệch phí thực tế và kỳ vọng.
5. Kiểm chứng bằng đáp án có thật (mục 6), không bằng phép tính lại từ chính dữ liệu đó.

### Non-goals
- IC++ và `interchange_rate`.
- Phí refund và chargeback (cột để `0`, ghi rõ trong tài liệu mart; làm ở lát refund/dispute).
- Dashboard BI, job lịch (mục 7 nêu tên job nhưng chỉ tạo asset).

### Anti-goals
- Không join biểu phí theo ngày UTC; so khớp hiệu lực bằng ngày VN (S8 §3).
- Không tính lại chi phí ước tính khi đã có file settlement.
- Không để mart làm rơi im lặng capture thiếu biểu phí: thiếu thì gắn cờ, không bỏ.
- Simulator và pipelines không import lẫn nhau.

## 3. Phạm vi dữ liệu và giới hạn (đã kiểm với code)

- `recon_capture_event` chỉ lấy `connector = 'ibis'` và `status = 'charged'`, và dùng INNER JOIN `connector_cost` (không có dòng chi phí thì capture biến mất). `recon_internal` không có `merchant_id`, `card_network`, `currency`.
- **Quyết định:** `fee_revenue` dựng từ `stg_payment_attempt` (cùng luật khử trùng và loại test như `recon_capture_event`), không dựa vào `recon_capture_event`. `fee_cost` cũng dựng từ `stg_payment_attempt` rồi LEFT JOIN `connector_cost` và `recon_internal` (lấy phí file), để không sửa `recon_capture_event` và không động vào S6. Capture thiếu dòng chi phí được giữ lại với `cost_status = 'estimated_missing_tariff'`.
- Phiên bản đầu chỉ có chi phí cho **Ibis**. Capture của connector khác vẫn có doanh thu nhưng `cost_status = 'no_cost_source'`. Cột GMV của mart là GMV của **toàn bộ** capture (định nghĩa §4.2 của docs/02: số tiền đã capture, chưa trừ refund); biên chỉ tính trên phần có chi phí và có cột `margin_coverage_pct` để người đọc biết. Không gọi tên cột là "tổng" khi đang thiếu connector.
- `status = 'charged'` bỏ `partial_charged`. Ghi rõ là giới hạn, kèm test đếm số capture bị loại.
- Kestrel/Heron nằm ở nhánh `feat/settlement-kestrel-heron`, chưa vào `main`: phần D4 `BLOCKED` tới khi nhánh đó vào và simulator sinh đáp án (mục 6).
- `merchant_pricing.pricing_model` hiện là `BLENDED` (chữ hoa). Model lọc đúng giá trị này và test thất bại nếu xuất hiện giá trị khác.
- Điều kiện nền: S6 và S8 đang `UNVERIFIED`. Plan phải có bước chạy lại verify của hai lát này trước khi nghiệm thu S9.

## 4. Thiết kế mô hình

### 4.1 Khoá nối biểu phí merchant
`merchant_id`, `card_scheme = card_network`, `region_type`, `card_funding` (NULL là khớp mọi loại), **`currency`**, và `ngày capture theo VN` thuộc `[effective_from, effective_to)`. Thiếu `currency` thì một capture khớp cả dòng VND lẫn USD (phí cố định khác nhau) và sinh bản trùng. Test khoá duy nhất trên `fee_revenue` bắt lỗi này.

### 4.2 `region_type` (điểm chặn, xem mục 8)
Lake hiện không có nước phát hành thẻ: cột `payment_method_data` bị loại khỏi `column-policy.yaml` vì nhạy cảm. Không có `region_type` thì không chọn được dòng giá, nên FEE-01 chưa tính đúng. Phương án đề xuất ở mục 8.

### 4.3 Bảng

| Model | Hạt | Khoá | Ghi chú |
|---|---|---|---|
| `marts.fee_revenue` | 1 capture | `(connector, connector_transaction_id)` | doanh thu MDR = `fee_minor(gross, blended_pct, fixed_fee_minor)`; cộng `fx_surcharge_pct` khi `currency <> 'VND'` (§8.5); loại merchant `is_test` (SCD2, join theo ngày) và `test_mode` |
| `marts.fee_cost` | 1 capture | cùng khoá | `cost_status`: `actual`, `estimated_pending` (chưa tới hạn), `estimated_missing_in_file` (quá hạn mà file không có), `estimated_missing_tariff`, `no_cost_source` |
| `marts.fee_margin_daily` | ngày × merchant × connector × network × currency | | giữ tiền tệ gốc, thêm cột VND; `gmv_vnd`, `revenue_vnd`, `cost_vnd`, `margin_vnd`, `margin_pct`, `margin_coverage_pct` |
| `marts.fee_variance` | 1 capture đã quyết toán có chênh phí | cùng khoá | `variance_minor = file_fee - expected_fee`; cột `variance_reason` ∈ `double_fee`, `downgrade`, `other`; cờ `gross_mismatch` |

### 4.5 Văn bản quy ước (độc lập đáp án)
Trước khi code, viết `docs/06-fee-margin-rules.md` (tiếng Việt): công thức MDR, làm tròn, quy đổi FX, quy tắc `fx_surcharge_pct`, hạt attempt. Simulator và mart cùng làm theo văn bản này.

### 4.4 Quy tắc nghiệp vụ
- **A6 (refund không hoàn MDR):** doanh thu không bị trừ khi có refund, trừ khi `merchant_pricing.refund_mdr_returned = true` (khi đó lát refund mới xử lý; lát này chỉ test rằng cờ `false` giữ nguyên doanh thu và cờ `true` bị từ chối rõ ràng).
- **FX:** `core.fx_rate` có `base_currency`, `quote_currency`, `rate`. Dùng `base=USD, quote=VND`. Số tiền USD lưu ở cent: `usd = minor / 100`, rồi nhân `rate`. Join theo `rate_date = event_date_vn`; nếu ngày đó không có thì lấy ngày gần nhất trước đó. Test không-NULL trên giá trị đã quy đổi. Không làm tròn phí trước khi quy đổi: tính bằng tiền gốc rồi mới đổi.
- **FEE-04 giới hạn:** `settlement_line` chỉ có `fee_total_minor`, nên chiều "loại phí" chưa có cho Ibis; bỏ chiều này và ghi rõ. `recon_internal` chỉ lấy dòng settled đầu tiên, nên phí tính hai lần qua dòng trùng chưa được đếm. `diff_type = 'both'` trộn chênh gross và chênh phí: tách bằng `gross_mismatch`, không đưa vào tổng chính.

## 5. Idempotence và dữ liệu muộn

- Cùng đầu vào cho cùng kết quả.
- Cơ chế `recon_affected_keys` chỉ biết file settlement, attempt mới, dòng `pending` quá hạn và đổi `connector_cost` / lịch; **không có tín hiệu đổi biểu phí merchant**, và `merchant_pricing` là bảng ghi đè toàn bộ, không có `as_of`.
- **[Chỉ khi chuyển incremental, xem ghi chú đầu spec]** Vì vậy plan phải: (a) thêm `min_changed_pricing_date` vào `recon_load_run_context()` (`macros/recon_helpers.sql`) như `min_changed_cost_date`, (b) làm `fee_revenue` và `fee_cost` thành `merge` incremental theo khoá capture, (c) dựng `fee_margin_daily` bằng `merge` hoặc `delete+insert` (không dùng `insert_overwrite`, chỉ hợp Hive connector) theo khoá ngày, chọn sau spike ở plan Task 0.4. Marts có bảng watermark riêng `marts.fee_run` vì `record_recon_run` chỉ tiến watermark khi recon thành công. Nêu rõ job và tag chạy chúng.

## 6. Kiểm tra và đáp án

- (S9a: `fee_cost`, `fee_variance`; S9b: `fee_revenue`, `fee_margin_daily`) Test dbt: khoá duy nhất; không có capture thiếu dòng trong cả `fee_revenue` và `fee_cost`; không có merchant `is_test` trong mart; không NULL sau quy đổi; tổng `fee_margin_daily` khớp tổng mức capture.
- Test đa múi giờ: capture 23:30 UTC ngày cuối của biểu phí cũ rơi sang ngày VN kế tiếp và phải dùng biểu phí mới.
**[Chỉ khi chuyển incremental, xem ghi chú đầu spec]** - Đối chiếu full-refresh theo mẫu `recon_verify_job`: plan phải nói rõ helper hiện có có dùng lại được cho `marts` không, nếu không thì viết test riêng.
- **Đáp án D4 và D5 hiện không kiểm được:** simulator chỉ ghi `recon_breaks.csv`, `file_events.csv`, `settlement_expected.csv.gz`; không có mã kịch bản và không có đáp án doanh thu/biên. Cần thay đổi simulator (spec riêng hoặc một mục trong plan này): ghi `fee_expected.csv` (S9a: chi phí và `file_cost_minor`; S9b: thêm doanh thu và biên) làm đáp án độc lập, và mã kịch bản D4 trong `recon_breaks`.
- **D5 (S9b), đã chốt ở §9.8:** chi phí Ibis theo `simulator/.../connector_cost.py` là Napas 1,55%, Visa 2,10%, Mastercard 2,20%, JCB 2,45% (tăng lên 1,65/2,25/2,35/2,60% từ 2026-04-01), không phụ thuộc vùng. Từ 2026-01-01 MDR của D5 là 2,0% nội địa và 2,6% quốc tế, nên quốc tế vẫn dương, nội địa Visa/Mastercard âm, Napas nội địa dương. `docs/05` L354 và L399 nói chi phí Ibis quốc tế 2,8–3,0%, lệch với code: phải thống nhất lại, và câu "biên âm từ 1/1" của D5 có thể chỉ đúng theo tỷ trọng thẻ. Cần tính biên theo tỷ trọng thẻ của merchant đó rồi ghi kết quả vào spec trước khi dùng D5 làm tiêu chí.

## 7. Verify và bàn giao

- Lệnh: `scripts/init.sh`; `dbt parse`; `dbt test --select marts` kèm vars `ci_guards`; test tích hợp trên stack profile `lake` (tên test cụ thể ghi trong plan).
- Cấu hình dbt: thêm khối `marts:` trong `dbt_project.yml` (schema `marts`, mặc định `table` + `replace` (tính lại toàn bộ, tạm thời; xem §7 giới hạn tài nguyên)) và kiểm macro `generate_schema_name`.
- Tần suất: hằng ngày (A5). Plan đặt tên asset/job Dagster và để lịch ở trạng thái STOPPED như các lát khác.
- Cập nhật `docs/STATUS.md` (dòng S9) cùng PR; tài liệu mart ghi định nghĩa cột, quy ước dấu, giới hạn.

- Phân vùng: `fee_revenue`, `fee_cost` theo `month(ngày capture VN)`, `fee_margin_daily` theo `month(event_date_vn)`; Parquet/ZSTD, file đích 256MB; namespace `marts` thêm vào bootstrap Lakekeeper, bảo trì và dọn dẹp test.

### 7.1 Số đo tải (Task 0.3, đo 2026-12-10)

Chưa có tải mục tiêu từ chủ repo, nên đo theo bậc (chủ repo chọn cách này): gấp k lần mức simulator (`docs/05`: khoảng 3.000 đơn/ngày) trong 365 ngày. Mọi attempt đều `charged`, chia đều 3 connector, 4 network, 50 merchant (trường hợp xấu nhất cho `fee_cost`). Dữ liệu ghi thẳng vào `events.payment_attempt` bằng SQL Trino, không qua CDC. Lệnh: `TOHAKU_FEE_LOAD_SCALE=<k> uv run --project pipelines/orchestration/dagster pytest -s pipelines/orchestration/dagster/tests/integration/test_fee_load.py`. Máy đo: 8 nhân, 15 GB RAM; một node Trino 484. Bộ nhớ là đỉnh của query lớn nhất trong bước (`peakUserMemoryReservation`).

| k | Attempt (1 năm) | Trino | `recon_dbt` (lần đầu) | `fee_dbt` | Kết quả |
|---|---|---|---|---|---|
| 1 | 1,1 triệu | cỡ dev (768 MB/node) | 56 s, 490 MB | 21–32 s, 250–330 MB | Đạt |
| 2 | 2,2 triệu | cỡ dev | lỗi `EXCEEDED_LOCAL_MEMORY_LIMIT` ở `recon_capture_event` | không chạy tới | Gãy |
| 3, 5, 10 | 3,3–11 triệu | cỡ dev | lỗi bộ nhớ ở `recon_capture_event` hoặc `recon_run_input` | không chạy tới | Gãy |
| 1 | 1,1 triệu | cỡ đo (heap 8 GB, 5 GB/node) | 44 s, 517 MB | 20–22 s, 270 MB | Đạt |
| 10 | 11 triệu | cỡ đo | 152 s, 4,2 GB | 55–59 s, 2,6 GB | Đạt |
| 30 | 33 triệu | cỡ đo | lỗi bộ nhớ ở `recon_run_input` | không chạy tới | Gãy |
| 100 | 110 triệu | không đo | | | Cần khoảng 25–40 GB, máy đo không đủ |

Kết luận:

- Thời gian không phải giới hạn: `fee_dbt` ở 11 triệu attempt chạy chưa tới 1 phút, rất xa cửa sổ lịch hằng ngày. **Bộ nhớ là giới hạn**, và nó tăng tuyến tính theo tổng lịch sử: khoảng 240 MB mỗi triệu attempt với `fee_dbt`, khoảng 400 MB mỗi triệu với recon.
- Nguyên nhân chung: `stg_payment_attempt` là view có `row_number()` khử trùng CDC (`cdc_dedup`) trên toàn bộ lịch sử. Mọi model đọc view này, kể cả S6 (`recon_run_input` chỉ lấy `MAX(source_lsn)` cũng phải chạy cửa sổ đó), đều phải giữ cửa sổ trong bộ nhớ. Toán tử tốn nhất là `TopNRankingOperator`.
- **Mốc chuyển:** ở Trino cỡ dev, cả S6 lẫn S9a chỉ chịu được khoảng 1 triệu attempt lịch sử (khoảng 1 năm ở mức simulator). Ở 5 GB/node, chịu được khoảng 11 triệu. Vượt mốc của cấu hình production thì phải sửa trước khi go-live. Cách sửa không nằm trong `fee_cost`: vật chất hoá `stg_payment_attempt` dạng incremental (khử trùng một lần), hoặc bật spill to disk của Trino. Sau đó mới xét `fee_cost` incremental (§9.2).
- Cần quyết định riêng (task mới, ngoài S9a): cấu hình bộ nhớ Trino cho production và cách sửa `stg_payment_attempt`. Khi có tải mục tiêu, tra bảng trên và chạy lại test với k tương ứng.

## 8. Quyết định (đã chốt theo rà soát của chủ repo, 2026-12-08)

1. **Nguồn vùng thẻ:** không sửa migration Hyperswitch, nên không tính ở nguồn. Cũng không tính được ở bước chuẩn hoá trong lake vì `payment_method_data` bị loại từ trước. Chỉ còn một đường: **SMT trong Kafka Connect** lấy `card_issuing_country` (mã alpha-2) từ `payment_method_data` rồi bỏ ngay JSON. Không dùng cờ boolean `is_international`; `region_type` suy ra ở `core` (`'VN'` là `DOMESTIC`, còn lại `INTERNATIONAL`).
   - Decision 013 (SMT) phải chứng minh JSON không lọt vào Kafka, DLQ hay log; privacy canary phải phủ đúng đường này; `reconcile` phải tính lại được cùng giá trị.
   - Trước khi làm, rà 487 cột của `column-policy.yaml` xem `payment_attempt` có cột scalar mang thông tin quốc gia phát hành không (đã thấy `merchant_country_code`, `business_country`, `address.country`, nhưng đây là quốc gia merchant/billing, không phải nơi phát hành thẻ).
   - Dữ liệu lịch sử cần snapshot lại sau khi thêm SMT.
   - Dự án chưa có SMT nào ở `pipelines/ingestion/debezium` (đã grep), nên đây là hạng mục mới có chi phí thật, không phải sửa nhỏ.
2. **`fee_expected.csv`:** làm. Độc lập thật chỉ khi quy ước làm tròn và công thức được viết thành văn bản trong `docs/` và cả simulator lẫn mart làm theo văn bản đó, không copy logic từ nhau (§4.5).
3. **Phạm vi connector:** Ibis trước; D4 sau Kestrel/Heron.
4. **Đơn vị:** giữ tiền tệ gốc kèm cột VND.
5. **`fx_surcharge_pct`:** chỉ khi `currency <> 'VND'` (phụ phí đổi tiền, không gắn với thẻ quốc tế). Xác nhận lại với `docs/03` §4.2 khi viết tài liệu quy ước.
6. **Phí PSP chịu khác:** bỏ qua trong lát này.
7. **Tách lát (theo đề xuất rà soát, chờ chủ repo xác nhận):**
   - **S9a** không cần vùng thẻ: hạ tầng `marts`, `docs/06`, `fee_cost`, `fee_variance`, và phần chi phí của `fee_expected.csv`.
   - **S9b**: decision và SMT vùng thẻ (một PR ingestion riêng), `fee_revenue`, `fee_margin_daily`, D5 và D4.
8. **Chi phí Ibis quốc tế (theo đề xuất rà soát, chờ chủ repo xác nhận):** giữ simulator như hiện tại (chi phí không phụ thuộc vùng), sửa `docs/05` L354 và L399 theo code, viết một decision ngắn ghi đây là nợ kỹ thuật (kém sát thực tế vì chi phí thẻ quốc tế ngoài đời cao hơn) và xem lại ở lát IC++. Lý do: sửa simulator đụng S6 đang `UNVERIFIED`, và chi phí phụ thuộc vùng sẽ chặn cả `fee_cost` bằng SMT. D5 vẫn có câu chuyện lỗ: nội địa Visa/Mastercard/JCB lỗ, quốc tế và Napas lời; kết luận D5 viết lại theo tỷ trọng thẻ thực tế. Nếu ưu tiên tính thực tế hơn thì làm lát sửa simulator riêng, trước S9.

## 9. Bổ sung sau rà soát

### 9.1 Hạt (grain) là attempt hay capture
Settlement Ibis của simulator được lập từ `payment_attempt` (`settle/plan.py` `_READ_IBIS_CAPTURES_SQL`, mỗi attempt `charged` một dòng), trong khi luồng `manual_multiple` sinh 2–3 dòng `captures` cho một attempt (`docs/05` L245). Quyết định: hạt của mart là **attempt** (khoá `connector, connector_transaction_id`), `fixed_fee_minor` thu **một lần mỗi attempt**, và `captures` chưa được dùng. Ghi là giả định cần xác nhận với file acquirer thật (nếu file tách theo capture thì hạt và `fee_variance` phải đổi sang `stg_captures`).

### 9.2 Tín hiệu tính lại (mở rộng §5)
**[Chỉ khi chuyển incremental, xem ghi chú đầu spec]** So với **snapshot đã xử lý lần chạy `fee_dbt` thành công gần nhất** (lưu `file_hash` của pricing, profile, fx và watermark của `recon_affected_keys` trong `marts.fee_run`), không so với snapshot liền trước, để hai thay đổi giữa hai lần chạy không bị mất. Chưa có snapshot trước thì tính lại toàn bộ. Khoá diff có `card_funding` NULL phải so bằng `IS NOT DISTINCT FROM`. Nguồn ngày cần dựng lại cho `fee_margin_daily`: `min_changed_fx_date` (cộng cả D+1…D+7 từng mượn tỷ giá, nên lấy mọi ngày ≥ mốc), các ngày có `fee_cost` hoặc `fee_revenue` đổi trong lần chạy, và các dòng `pending` có `due_date ≤ as_of`.


**[Chỉ khi chuyển incremental, xem ghi chú đầu spec]** Ngoài `min_changed_pricing_date` cần thêm `min_changed_fx_date` (tỷ giá thật ghi đè dòng `carry_forward` cùng ngày) và `min_changed_profile_date` (cờ `is_test` SCD2 quyết định capture nào bị loại). Cách tính `min_changed_pricing_date`: so snapshot `ref_merchant_pricing` mới nhất với snapshot trước (theo `file_hash`, `delivered_at`, cùng luật chọn snapshot của `merchant_pricing.sql`), FULL OUTER JOIN theo `(merchant_id, card_scheme, region_type, card_funding, currency, effective_from)`, lấy MIN(`effective_from`) trên các dòng thêm, xoá hoặc sửa. `fx` và `profile` làm tương tự trên khoá của chúng.

### 9.2b Xoá dòng cũ
**[Chỉ khi chuyển incremental, xem ghi chú đầu spec]** `merge` của dbt-trino không xoá. Khi merchant chuyển sang `is_test`, dòng cũ phải bị loại: dùng `delete+insert` trên tập khoá bị ảnh hưởng, hoặc giữ dòng với `excluded_reason` và lọc ở downstream. Spike (task riêng sau khi Task 0.3 cho thấy cần incremental) kiểm đúng tình huống này.

### 9.2c Thứ tự job
**[Chỉ khi chuyển incremental, xem ghi chú đầu spec]** `fee_dbt` chạy khi `recon_dbt` thành công (sensor `run_status` hoặc cùng một job), không chỉ theo lịch.

### 9.3 Idempotence theo thời điểm chạy
`cost_status` không được dùng `current_date`. Mốc "quá hạn" lấy từ `as_of` của lần chạy (đọc từ `core.recon_run_input`). Cùng đầu vào và cùng `as_of` cho cùng kết quả.

### 9.4 Làm tròn và ngưỡng
- Chi phí connector: làm tròn half-up về minor unit **mỗi attempt** (`round_half_up(g*p/100) + f`), đúng `fee_minor()` và `docs/06` §3. Doanh thu MDR và phụ phí FX: giữ `Decimal` ở từng attempt, cộng theo dòng ngày rồi làm tròn một lần (S9b; `fee_minor()` đã làm tròn nên cần macro `fee_decimal`). Không cộng dồn các số đã làm tròn khi quy đổi FX.
- `fee_variance` chỉ ghi dòng chênh quá ngưỡng cấu hình (mặc định 1 minor unit), tránh dòng chênh giả do làm tròn.
- Quy ước làm tròn viết thành văn bản trong `docs/` (việc của §4.5).

### 9.5 Cờ trạng thái doanh thu
`fee_revenue.pricing_status` ∈ `matched`, `missing_tariff`, `missing_region`, `non_card`. Napas kèm USD, `card_network IS NULL` và chưa có vùng thẻ đều có cờ riêng, không bị bỏ.

### 9.6 FX
- Fallback ngày gần nhất trước đó giới hạn ≤ 7 ngày; quá giới hạn thì `fx_status = 'stale'` và giá trị VND để NULL.
- Doanh thu quy đổi theo ngày capture. Chi phí đã có file settlement quy đổi theo ngày quyết toán, chưa có thì theo ngày capture. Ghi trong tài liệu mart.

### 9.7 `fee_variance` trong phiên bản đầu
Chỉ có `variance_reason = 'other'` (Ibis chỉ có `fee_total_minor`, và `recon_internal` chỉ lấy dòng settled đầu tiên nên chưa phát hiện phí tính hai lần). `double_fee` và `downgrade` thuộc S9b cùng Kestrel/Heron.

### 9.8 D5
- JCB nội địa âm **cả trước lẫn sau 2026-01-01** (MDR nhóm large 2,25% đã thấp hơn chi phí 2,45%); chỉ Visa và Mastercard nội địa đổi dấu đúng ngày 2026-01-01. JCB quốc tế hoà vốn từ 2026-04-01 (2,60% so với 2,60%, cùng phí cố định). Đã khoá bằng `simulator/tests/unit/test_fee_d5.py`.
- Tính cả phí cố định hai phía.
- Biên D5 chỉ đo trên phần đi qua Ibis; kết luận phải kèm `margin_coverage_pct` của merchant này.

### 9.8b Đáp án `fee_expected.csv`
Chỉ có capture Ibis (nguồn là `settle/plan.py`, đã loại sandbox). Cột `expected_cost_minor` (phí theo biểu phí) và `file_cost_minor` (phí trong file sau các lỗi cài sẵn; bỏ qua capture `missing_in_file`). `cost_basis` phụ thuộc `as_of` nên không nằm trong đáp án mà được test trong dbt. Connector `no_cost_source` không có trong đáp án và được ghi là giới hạn. Đáp án chỉ ở tiền tệ gốc nên quy đổi FX không được kiểm bởi đáp án; test FX riêng với tỷ giá cố định. Làm tròn theo `docs/06` §3: `expected_cost_minor` là tổng các chi phí đã làm tròn từng attempt; cột doanh thu (S9b) làm tròn một lần mỗi dòng ngày.

### 9.8c Trường vùng thẻ
Simulator ghi `card_issuing_country_code`. Đường JSON chính xác và tên cột sau SMT chốt trong decision (S9b); thiếu trường này thì `pricing_status = 'missing_region'`.

### 9.9 Điểm nhỏ
- `margin_pct` có hai cột: `margin_pct_of_costed_gmv` và `margin_pct_of_total_gmv`.
- Nếu `recon_dbt` lỗi thì `fee_dbt` không chạy (chạy trên `recon_internal` cũ làm sai `cost_status`).
- Giới hạn bổ sung: `stg_payment_attempt` giữ mọi phiên bản CDC, nên attempt từng `charged` rồi bị Heron rollback về `authorized` vẫn được tính (giống `recon_capture_event`, giữ nhất quán với S6). Chỉ `partial_charged` bị loại. Test `test_partial_charged_is_excluded_and_rolled_back_capture_is_kept` ghim hành vi này.
- Khử trùng capture (rà soát 2026-12-10): `stg_payment_attempt` giữ mọi phiên bản CDC nên một attempt có thể có nhiều dòng `charged` (cập nhật sau khi charge, hoặc hai attempt trùng `connector_transaction_id`). `fee_cost` lấy phiên bản `charged` đầu tiên theo `source_lsn` (cùng luật `recon_capture_event`), nên khoá `(connector, connector_transaction_id)` duy nhất và ngày VN không trôi theo lần cập nhật sau. Test `test_attempt_with_several_charged_versions_gives_one_row_dated_by_the_first`.
- Nguồn `as_of` của `fee_dbt` (rà soát 2026-12-10): `recon_run_input` được dựng lại ở đầu mỗi lần chạy recon kể cả lần sau đó lỗi, nên `recon_as_of` chỉ nhận `run_id` đã được `record_recon_run` ghi vào `core.recon_run`. Chạy `fee_dbt` riêng sau một lần recon lỗi sẽ báo lỗi thay vì trộn mốc cắt mới với `recon_internal` cũ.
- Độ tươi: `recon_automation_sensor` chạy `recon_dbt` khi có file mới nhưng không chạy mart phí; `fee_cost` chỉ được dựng lại trong `recon_fee_dbt_job` hằng ngày (06:15 VN), nên chậm tối đa một ngày so với `recon_internal`. Chấp nhận ở S9a (báo cáo phí theo ngày); đổi sang chạy ngay sau recon thuộc phần incremental/sensor `run_status` ở §9.2c.
- Chưa xử lý, ghi nhận: `merchant_profile` lấy snapshot mới nhất không giới hạn theo `as_of`/`ingested_at_max` (khác `connector_cost`), nên chạy lại một `as_of` cũ sau khi có snapshot mới có thể đổi tập merchant `is_test` bị loại; merchant không có dòng profile được coi là thật; cột `cost_minor` vẫn được điền cho connector `no_cost_source` nếu sau này `connector_cost` có biểu phí của connector đó.
