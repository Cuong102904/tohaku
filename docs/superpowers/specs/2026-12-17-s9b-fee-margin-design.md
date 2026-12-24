# Thiết kế kỹ thuật S9b — Doanh thu phí MDR, Biên lợi nhuận ngày và Chênh lệch D4/D5 (`marts.fee_*`)

- **Ngày:** 2026-12-17
- **Trạng thái:** Bản thiết kế S9b (chờ `plan-critic` rà soát trước khi triển khai)
- **Tham chiếu chính:**
  - Yêu cầu gốc và bài toán nghiệp vụ: [docs/02-business-problems.md](../../02-business-problems.md) (§4, §7: `KPI-FEE-01..04`)
  - Nguồn dữ liệu & quy tắc giả lập: [docs/03-data-sources.md](../../03-data-sources.md) (§3–§4), [docs/05-fake-data-rules.md](../../05-fake-data-rules.md) (§7–§10)
  - Quy ước tính phí: [docs/06-fee-margin-rules.md](../../06-fee-margin-rules.md)
  - Thiết kế trước và quyết định liên quan:
    - [2026-12-08-fee-margin-design.md](2026-12-08-fee-margin-design.md) & [2026-12-08-fee-margin.md](../plans/2026-12-08-fee-margin.md) (S9a đã `DONE`)
    - [2026-12-10-kestrel-heron-bank-statement-design.md](2026-12-10-kestrel-heron-bank-statement-design.md) (Lát B)
    - [decisions/015-ibis-cost-region-independent.md](../../decisions/015-ibis-cost-region-independent.md)
    - [decisions/014-card-attributes-into-lake.md](../../decisions/014-card-attributes-into-lake.md) (PR #24, commit `27858e03`)
  - Bảng trạng thái lát cắt: [docs/STATUS.md](../../STATUS.md)

> **Thay thế thiết kế cũ:** Tài liệu này bổ sung và cập nhật phần S9b của [2026-12-08-fee-margin-design.md](2026-12-08-fee-margin-design.md) theo hiện trạng codebase sau PR #24 (`27858e03`) và Lát B. Cụ thể: **bỏ Task 7 / Decision 013** (SMT riêng cho S9b) trong [2026-12-08-fee-margin.md](../plans/2026-12-08-fee-margin.md) vì PR #24 và [decisions/014](../../decisions/014-card-attributes-into-lake.md) đã hợp nhất Debezium `CustomConverter` (`CardIssuingCountryConverter.java`) và dẫn xuất `region_type` trong `core/money_event.sql`; S9b tái sử dụng trực tiếp hợp đồng này cho môi trường local/simulator.

---

## 1. Mục tiêu và Phạm vi

### Mục tiêu
Hoàn thiện tầng `marts` cho Bài toán 3 ("Phí & lợi nhuận", `KPI-FEE-01..04`) trên cả 3 connector (`ibis`, `kestrel`, `heron`):
1. **`marts.fee_revenue` (`KPI-FEE-01`):** Doanh thu phí MDR và phụ phí FX (`fx_surcharge_pct`) theo từng capture thành công, lưu dưới dạng `Decimal` chính xác chưa làm tròn theo attempt.
2. **`marts.fee_cost` (`KPI-FEE-02`):** Mở rộng từ S9a (chỉ Ibis) sang **mọi connector có biểu phí trong `core.connector_cost`** (`ibis`, `kestrel`, `heron`), khớp theo `region_type` và `card_funding`, hỗ trợ hạt `captures` cho `manual_multiple`, và cung cấp thông tin tiền tệ/ngày quyết toán của file.
3. **`marts.fee_margin_daily` (`KPI-FEE-03`):** Tổng hợp ngày (`event_date_vn × merchant_id × connector × card_network × currency`), giữ tiền tệ gốc và quy đổi VND với cơ chế fallback tỷ giá tối đa 7 ngày, kèm `margin_coverage_pct`, `margin_pct_of_costed_gmv`, `margin_pct_of_total_gmv`.
4. **`marts.fee_variance` (`KPI-FEE-04`, D4):** Mở rộng phân loại `variance_reason` từ `other` sang `double_fee`, `downgrade`, `other`, so sánh trong `fee_currency` (cùng tiền tệ với file quyết toán).
5. **Kiểm chứng độc lập (`simulator/` & D5):** Mở rộng `fee_expected.csv` cho cả 3 connector (`ibis`, `kestrel`, `heron`) kèm doanh thu/biên kỳ vọng và kiểm chứng dấu biên kịch bản D5 (`merchant_1720000002`) theo tỷ trọng thẻ.

### Ràng buộc không thương lượng
- **Giữ nguyên S6/S11:** Không sửa `core.recon_internal`, `core.recon_file_line`, `core.money_event` và các mart đối soát S11 (`marts.fct_recon_*`, `marts.kpi_recon_*`), trừ khi bắt buộc cho D4 (thiết kế dưới đây chứng minh **không cần sửa** các model S6/S11).
- **Cách ly module:** `simulator/` và `pipelines/` không bao giờ import lẫn nhau (kiểm soát bằng Ruff `banned-api` trong `pyproject.toml`); hai bên cùng triển khai độc lập từ [docs/06-fee-margin-rules.md](../../06-fee-margin-rules.md).
- **Idempotency theo `as_of`:** Mọi mốc cắt thời gian và hạn quyết toán dùng `as_of` từ `core.recon_run_input` (`recon_as_of(lake)`), tuyệt đối không dùng `current_date`. Mọi model dbt mới hoặc sửa đổi đều phải có integration test chạy hai lần liên tiếp không có input mới và khẳng định kết quả không đổi (`AGENTS.md` quy tắc thiết kế §7).

---

## 2. Phụ thuộc vào các lát `UNVERIFIED` và `BLOCKED` (`docs/STATUS.md`)

| Lát cắt | Trạng thái (`docs/STATUS.md`) | Ảnh hưởng tới S9b & Biện pháp xử lý |
|---|---|---|
| **S2 (CDC PostgreSQL → Kafka)** & **S2b (Avro & Schema Registry)** | `BLOCKED` | Nghiệm thu nguồn OLTP thật (CDC-01..14, spike `card_issuing_country` trên Postgres thật, kiểm tra tương thích registry, privacy canary trên nguồn thật, backfill snapshot tăng dần) vẫn **`BLOCKED`** do thiếu `TOHAKU_SOURCE_HANDOFF_FILE` ([docs/STATUS.md](../../STATUS.md) dòng 35–36, 44). Vì vậy S9b chỉ nghiệm thu bằng dữ liệu simulator và `DebeziumFixtureProducer`; `KPI-FEE-01` và `KPI-FEE-03` trên nguồn thật vẫn `BLOCKED` cùng S2. |
| **S3 (`raw`)**, **S4 (`events` → `core`)**, **S5 (Hardening)** | `UNVERIFIED` | S9b đọc `core.stg_payment_attempt`, `core.stg_captures`, `core.stg_merchant_connector_account`. Cần ghi rõ sự phụ thuộc này trong [docs/STATUS.md](../../STATUS.md) khi cập nhật bằng chứng S9b; chạy toàn bộ `lake-integration.yml` trên CI để xác nhận. |
| **S6 (`recon_internal`)**, **Lát A (`core.money_event`)** & **Lát B (`kestrel`, `heron`, `settlement_line`, `connector_cost` v2)** | `UNVERIFIED` ([docs/STATUS.md](../../STATUS.md) dòng 40, 43, 44) | S9b dùng `core.recon_internal` (`diff_type = 'fee_downgrade'`), `core.settlement_line` (cả 3 connector), và `core.connector_cost`, đồng thời đối chiếu nhất quán với `core.money_event` (Lát A) trên tập capture hợp lệ. Đáng chú ý, biểu phí Kestrel và Heron hiện là giả định chưa có nguồn thật ([docs/STATUS.md](../../STATUS.md) dòng 44), và chi phí Ibis không phụ thuộc vùng thẻ theo [decisions/015](../../decisions/015-ibis-cost-region-independent.md). S9b bắt buộc chạy hồi quy `test_dbt_recon.py` và `test_dbt_recon_mart.py`. |
| **S8 (Nguồn 3: `fx_rate`, `merchant_profile`, `merchant_pricing`)** | `UNVERIFIED` | S9b đọc trực tiếp `core.merchant_pricing`, `core.merchant_profile`, `core.fx_rate`. Ngoài ra, `core/merchant_pricing.sql`, `core/merchant_profile.sql`, `core/fx_rate.sql` hiện chọn file tham chiếu mới nhất mà chưa lọc theo `as_of` / `ingested_at_max` (khác với `core/connector_cost.sql:28-31`); điều này được ghi rõ ở mục §5 về backfill. |

---

## 3. Phân tích nguyên nhân gốc (Root Cause Analysis)

Đối chiếu trực tiếp codebase tại baseline S9a (trước khi sửa cho S9b, commit `1b4a950`) ở `pipelines/transform/dbt/models/marts/` và `simulator/src/tohaku_sim/`:

1. **`marts.fee_cost` bị khoá cứng cho Ibis và bỏ qua hạt `captures` (`fee_cost.sql:97-168`):**
   - `fee_cost.sql:163` gán cứng `WHEN p.connector <> 'ibis' THEN 'no_cost_source'` và `fee_cost.sql:136-137` ép `cost.region_type IS NULL AND cost.card_funding IS NULL`, bỏ qua `fx_fee_pct`. Do đó toàn bộ giao dịch Kestrel và Heron rơi vào `no_cost_source`, khiến `margin_coverage_pct` của merchant D5 (`merchant_1720000002`, chỉ 22% qua Ibis) bị giới hạn ở ~22% và `fee_variance` bỏ sót mọi chênh lệch của Kestrel/Heron.
   - `fee_cost.sql:70-113` chỉ đọc `stg_payment_attempt`, chưa tách các dòng `manual_multiple` theo `stg_captures` như `core/money_event.sql:170-191` và `simulator` ledger, dẫn đến lệch số lượng attempt/GMV trên khoảng 2% đơn (`travel`, `hotel`, `airline`).
   - `fee_cost.sql` chưa lưu `settlement_date`, `file_cost_currency`, `file_fx_rate`, `expected_cost_file_ccy_minor`, `cost_currency` nên `fee_margin_daily` không biết quy đổi chi phí theo ngày quyết toán hay xử lý Kestrel USD tính phí bằng VND, và `fee_variance` không so sánh được cùng đơn vị tiền tệ.
2. **Macro làm tròn `fee_minor()` không dùng được cho doanh thu (`macros/fee_minor.sql:5-7`):**
   - `fee_minor()` làm tròn half-up ở từng attempt, phù hợp với chi phí connector vì file acquirer làm tròn theo từng dòng, nhưng sẽ gây sai số tích luỹ nếu dùng cho doanh thu MDR + phụ phí FX vốn phải giữ dạng `Decimal` rồi làm tròn một lần mỗi dòng ngày ([docs/06-fee-margin-rules.md](../../06-fee-margin-rules.md) §3).
3. **Bẫy khớp wildcard `card_funding` và lỗi correlated subquery trên Trino 484:**
   - Trong `core.merchant_pricing` (`models/core/merchant_pricing.sql:39`), `card_funding` được chuẩn hoá thành `NULL` (wildcard), trong khi `stg_payment_attempt.payment_method_type` mang `'credit'`/`'debit'`. Nếu join bằng `IS NOT DISTINCT FROM` thì mọi attempt `'credit'`/`'debit'` sẽ **không khớp** dòng wildcard `NULL` và rơi vào `missing_tariff`.
   - Với tra cứu tỷ giá fallback tối đa 7 ngày, **GIẢ ĐỊNH:** Trino 484 không hỗ trợ correlated scalar subquery có `LIMIT 1` hoặc điều kiện range (`BETWEEN`) và sẽ báo lỗi `Given correlated subquery is not supported` (cần xác minh trên Trino 484 khi chạy stack `lake`), nên thiết kế chọn phép join tập hợp kết hợp `max_by`.
4. **D4 `double_fee` & `downgrade` chưa có đường dẫn truyền vào `fee_variance` (`fee_variance.sql:36-48`):**
   - `fee_variance.sql:37` gán cứng `'other' AS variance_reason` và tính `file_cost_minor - expected_cost_minor` mà không quy đổi tiền tệ. Trên Kestrel USD, `file_fee_minor` là `VND` còn `expected_cost_minor` của `fee_cost` là `USD` cents — trừ trực tiếp sẽ sai lệch đơn vị hoàn toàn. Trong khi đó `core/recon_internal.sql:96-109, 138` đã tính sẵn `fee_in_file_currency` và gán `diff_type = 'fee_downgrade'` nhưng `fee_variance` chưa khai thác.
5. **Simulator `write_fee_expected` thiếu multi-connector, thiếu lọc `is_test`, và dùng sai tiền tệ cho Kestrel USD (`writers/answers.py:207-260`):**
   - `write_fee_expected` hiện chỉ chạy khi `connector == "ibis"` (`answers.py:356`), không lọc `is_test` (các `test_merchants` trong `simulator/config/default.yaml:45-47` chạy qua `kestrel` và `heron`), và nếu gọi cho `KestrelPlanned` sẽ lấy nhầm `p.fee_minor` (đã đổi sang `VND`) làm `expected_cost_minor` thay vì tính theo tiền tệ giao dịch (`USD` cents).

---

## 4. Phương án thiết kế & Lựa chọn

### 4.1 Nguồn sự kiện cho `fee_cost` và `fee_revenue`

| Phương án | Cách hoạt động | Chi phí vận hành | Rủi ro dữ liệu | Độ phức tạp |
|---|---|---|---|---|
| **A1 — Giữ nguyên cách S9a** | Chỉ đọc `stg_payment_attempt` (`status = 'charged'`), bỏ qua `stg_captures`. | Thấp (không quét `stg_captures`). | **Cao:** Lệch GMV và số dòng với `core.money_event` và `fee_expected.csv` trên nhánh `manual_multiple`; `assert_fee_revenue_cost_key_parity` với đáp án bị fail. | Thấp |
| **A2 — Đọc trực tiếp từ `core.money_event`** | Lấy `event_type = 'settled'` từ `core.money_event` thay vì tự đọc `stg_payment_attempt` + `stg_captures`. | Thấp nhất (không scan lại `stg_payment_attempt`). | **Không đạt yêu cầu:** `core/money_event.sql:309` dùng `INNER JOIN connector_cost`, làm rơi im lặng toàn bộ capture `no_cost_source` hoặc `estimated_missing_tariff` — vi phạm anti-goal S9 (`test_cost_status_of_each_case` fail). Sửa `money_event` sẽ phá vỡ ràng buộc giữ nguyên S6/S11. | Thấp |
| **A3 — Tái sử dụng logic `attempt_versions → live_attempt + stg_captures` trong `fee_cost` & `fee_revenue` (Khuyến nghị)** | Dùng chung hợp đồng tách `manual_multiple` qua `stg_captures` như `core/money_event.sql:97-191`, nhưng giữ nguyên capture thiếu biểu phí (`LEFT JOIN` `connector_cost` / `merchant_pricing`), bọc `load_relation(ref('stg_captures'))`. | Trung bình: quét `stg_payment_attempt` và `stg_captures` (cùng giới hạn bộ nhớ với S6 ở Task 0.3). | **Thấp:** Giữ nguyên S6/S11, không làm rơi im lặng capture thiếu biểu phí, đảm bảo 1-1 với `fee_expected.csv` và `money_event` trên phần có biểu phí. | Trung bình |

**Khuyến nghị:** Chọn **A3**.

### 4.2 Chiến lược materialization và xử lý thay đổi dữ liệu (`table + replace` vs `incremental`)

| Phương án | Cách hoạt động | Chi phí vận hành | Rủi ro dữ liệu | Độ phức tạp |
|---|---|---|---|---|
| **B1 — Tính năng sẵn có của `dbt-trino`: `materialized='table'`, `on_table_exists='replace'` (Khuyến nghị)** | Dùng `CREATE OR REPLACE TABLE` của `dbt-trino` ([dbt Trino configs](https://docs.getdbt.com/reference/resource-configs/trino-configs#on-table-exists)) trên Iceberg; đọc `as_of` và `source_lsn_max`/`captures_lsn_max` từ `core.recon_run_input`. | Ở 1x (1,1M attempt): `fee_dbt` ~21–32s, 250–330 MB; ở 10x (11M): ~55–59s, 2,6 GB (số đo Task 0.3, [2026-12-08-fee-margin-design.md](2026-12-08-fee-margin-design.md) §7.1). Không sinh delete files, không cần `optimize`. | **Rất thấp:** Tự động loại merchant chuyển sang `is_test`, tự cập nhật khi đổi `merchant_pricing`/`fx_rate`/`connector_cost`, nguyên tử không downtime. | Thấp |
| **B2 — `incremental` (`merge`)** | Thêm `marts.fee_run` và 3 tín hiệu `min_changed_pricing_date`, `min_changed_fx_date`, `min_changed_profile_date` vào `recon_load_run_context()`. | Giảm scan ở ngày thường nhưng tạo position-delete files cần compaction định kỳ. | **Cao:** `merge` của `dbt-trino` không tự xoá dòng khi merchant thành `is_test`; dễ bỏ sót các ngày D+1..D+7 mượn tỷ giá khi `fx_rate` về muộn. | Rất cao |
| **B3 — `incremental` (`delete+insert` theo `event_date_vn`)** | Xoá và ghi lại các partition/ngày bị ảnh hưởng. | Cần định kỳ `optimize` nếu rewrite nhiều ngày. | Trung bình–cao: vẫn phải xây hệ thống watermark riêng và theo dõi đầy đủ 4 nguồn thay đổi (CDC, settlement, pricing/profile, FX D+1..D+7). | Cao |
| **B4 — Giữ nguyên hiện trạng S9a** | Không thêm `fee_revenue`, `fee_margin_daily`, D4. | Không đổi. | Không đáp ứng mục tiêu S9b. | Không |

**Khuyến nghị:** Chọn **B1** (`table + replace`). Số đo Task 0.3 đã chứng minh giới hạn bộ nhớ thực sự nằm ở view `stg_payment_attempt` (`TopNRankingOperator` trong `cdc_dedup`), chứ không phải bước replace của `fee_dbt`. Chỉ chuyển sang B3 sau khi vật chất hoá `stg_payment_attempt` và có tải vượt 11 triệu attempt/năm.

### 4.3 Tra cứu tỷ giá FX fallback ≤ 7 ngày trên Trino 484

| Phương án | Cách hoạt động | Chi phí vận hành | Rủi ro dữ liệu | Độ phức tạp |
|---|---|---|---|---|
| **C1 — Correlated scalar subquery (`ORDER BY rate_date DESC LIMIT 1`)** | Viết subquery trong `SELECT` cho mỗi dòng `fee_margin_daily`. | Không chạy được nếu Trino từ chối correlated subquery. | **Rủi ro cao (`GIẢ ĐỊNH:` cần xác minh):** Trino 484 từ chối correlated subquery có `LIMIT 1` và điều kiện khoảng ngày (`Given correlated subquery is not supported`). | Thấp |
| **C2 — Join chính xác `rate_date = target_date` (Giữ nguyên kiểu S12 `assert_disp_fee_fx_present`)** | Chỉ nối đúng ngày, bỏ qua fallback 7 ngày. | Thấp. | **Sai nghiệp vụ:** Vi phạm [docs/06-fee-margin-rules.md](../../06-fee-margin-rules.md) §4; cuối tuần hoặc ngày lễ thiếu tỷ giá sẽ bị coi là `stale`/NULL. | Thấp |
| **C3 — Set-based `LEFT JOIN` trên tập khóa `(currency, target_date)` phân biệt + `max_by` (Khuyến nghị)** | Gom tập distinct `(currency, target_date)` cần tra (cả `event_date_vn` và `cost_fx_date`), `LEFT JOIN` `core.fx_rate` trong khoảng `[target_date - 7 ngày, target_date]`, tổng hợp bằng `max_by(fx.rate, fx.rate_date)` ([Trino Aggregate Functions](https://trino.io/docs/current/functions/aggregate.html#max_by)) và `date_diff('day', max(fx.rate_date), target_date)`. | Rất thấp: join theo tập khóa ngày đã khử trùng trước khi nối vào bảng ngày. | **Thấp:** Đúng chuẩn SQL phân tán của Trino 484, xử lý đồng bộ cả `capture_fx_rate` và từng sub-bucket `cost_fx_rate`. | Trung bình |

**Khuyến nghị:** Chọn **C3**.

### 4.4 Phân loại D4 `double_fee` & `downgrade` trong `marts.fee_variance`

| Phương án | Cách hoạt động | Chi phí vận hành | Rủi ro dữ liệu | Độ phức tạp |
|---|---|---|---|---|
| **D1 — Giữ nguyên `'other'` (S9a)** | Không phân loại nguyên nhân chênh phí. | Không đổi. | Không đáp ứng yêu cầu R2 / D4. | Không |
| **D2 — Sửa `core.recon_internal` để nhận diện `double_fee`** | Đổi `diff_type` trong `core/recon_internal.sql` thêm `'fee_double'`. | Trung bình. | Vi phạm ràng buộc giữ nguyên S6/S11 (`ORIGINAL_REQUEST.md` R2); làm vỡ các test/contract đang gắn với `diff_type` của `recon_internal` và `recon_mart`. | Cao |
| **D3 — Phân loại trong `marts.fee_variance` đọc `fee_cost` + `recon_internal` (Khuyến nghị)** | Tái sử dụng `ri.diff_type = 'fee_downgrade'` đã có sẵn ở `core/recon_internal.sql:138`, thêm điều kiện `double_fee` (`COALESCE(ri.diff_type, '') NOT IN ('amount', 'both') AND c.expected_cost_file_ccy_minor > 0 AND c.file_cost_minor = 2 * c.expected_cost_file_ccy_minor`), so sánh trong `file_cost_currency`. | Không tăng thêm đáng kể (chỉ thêm điều kiện trên `fee_cost`). | **Thấp:** Tách bạch rõ `fx_diff` (so trên `sf.fx_rate` nên không tạo variance giả), giữ nguyên S6/S11. | Thấp |

**Khuyến nghị:** Chọn **D3**.

---

## 5. Đặc tả kỹ thuật chi tiết các model, macro và đáp án

### 5.1 Hợp đồng tập capture dùng chung (`marts.fee_cost` & `marts.fee_revenue`)

Cả `fee_cost` và `fee_revenue` phải dùng **chính xác cùng một tập sự kiện capture hợp lệ và quy tắc loại trừ** để đảm bảo khớp khóa 1-1 (được cưỡng chế bằng singular test `assert_fee_revenue_cost_key_parity`):

1. **Mốc cắt thời gian & watermark:**
   - Khai báo `-- depends_on: {{ ref('recon_run_input') }}`, `-- depends_on: {{ ref('stg_payment_attempt') }}`, `-- depends_on: {{ ref('stg_captures') }}`, `-- depends_on: {{ ref('stg_merchant_connector_account') }}`.
   - Gọi `{% set reporting_date = require_as_of() %}` và `{% set ctx = fromjson(recon_load_run_context()) %}`.
   - Lọc `source_lsn <= ctx['source_lsn_max']` trên `stg_payment_attempt` và `source_lsn <= ctx['captures_lsn_max']` trên `stg_captures` khi `ctx.get('ready')` (`AND false` nếu `lsn_max is none`, khớp `core/money_event.sql:85-94`).
   - Giữ nhánh bảo vệ schema-only khi `execute and stg_attempt_rel is none` (`SELECT ... WHERE false`) để `dbt parse` và build trên DB rỗng không lỗi.
2. **Tổng hợp `attempt_versions` → `attempt` → `live_attempt` (khớp `core/money_event.sql:97-148`):**
   - `attempt_versions`: đọc `stg_payment_attempt` với `COALESCE(is_deleted, false) = false` và mốc `source_lsn`.
   - `latest_mca`: bản ghi mới nhất theo `(source_lsn DESC, kafka_offset DESC)` trên `stg_merchant_connector_account`, `COALESCE(is_deleted, false) = false`.
   - `attempt` (group by `v.merchant_id, v.attempt_id`):
     - `connector = max_by(v.connector, v.source_lsn) FILTER (WHERE v.connector IS NOT NULL)`
     - `txn_id = max_by(v.connector_transaction_id, v.source_lsn) FILTER (WHERE v.connector_transaction_id IS NOT NULL)`
     - `card_network = max_by(v.card_network, v.source_lsn) FILTER (WHERE v.card_network IS NOT NULL)`
     - `card_funding = max_by(NULLIF(v.payment_method_type, ''), v.source_lsn) FILTER (WHERE NULLIF(v.payment_method_type, '') IS NOT NULL)`
     - `payment_method = max_by(NULLIF(v.payment_method, ''), v.source_lsn) FILTER (WHERE NULLIF(v.payment_method, '') IS NOT NULL)`
     - `issuer_country = max_by(NULLIF(v.payment_method_data, ''), v.source_lsn) FILTER (WHERE NULLIF(v.payment_method_data, '') IS NOT NULL)` — hợp đồng PR #24 / [decisions/014](../../decisions/014-card-attributes-into-lake.md); thuộc tính bất biến theo attempt nên bất kỳ phiên bản snapshot/backfill nào cũng điền được `region_type` mà không làm trôi `event_date_vn`.
     - `capture_method = COALESCE(min_by(v.capture_method, v.source_lsn) FILTER (WHERE v.capture_method IS NOT NULL), 'automatic')`
     - `merchant_connector_id = min_by(v.merchant_connector_id, v.source_lsn) FILTER (WHERE v.merchant_connector_id IS NOT NULL)`
   - `live_attempt`: lọc `COALESCE(mca.test_mode, false) = false`.
   - *Lý do tổng hợp `attempt` trước khi nối `stg_captures`:* ở luồng `manual_multiple`, các dòng `captures` chuyển sang `status = 'charged'` trước khi `payment_attempt` cha chuyển sang `'charged'` ([lifecycle.py:428-438](../../../simulator/src/tohaku_sim/behavior/lifecycle.py#L428-L438), [money_event.sql:170-191](../../../pipelines/transform/dbt/models/core/money_event.sql#L170-L191)).
3. **Tách hạt theo `capture_method` (`manual_multiple` vs `automatic`/`manual`):**
   - **Nhánh A (`COALESCE(a.capture_method, 'automatic') <> 'manual_multiple'`):** nối `attempt_versions v` với `live_attempt a` theo `(merchant_id, attempt_id)` với `v.status = 'charged'`, lấy phiên bản `charged` đầu tiên theo `v.source_lsn ASC` (bảo toàn hành vi `test_partial_charged_is_excluded_and_rolled_back_capture_is_kept` và `test_attempt_with_several_charged_versions_gives_one_row_dated_by_the_first`); `external_ref = COALESCE(min_by(v.connector_transaction_id, v.source_lsn), a.txn_id)`, `parent_ref = a.txn_id`.
   - **Nhánh B (`a.capture_method = 'manual_multiple'` và `load_relation(ref('stg_captures')) is not none`):** nối `stg_captures c` (`COALESCE(c.is_deleted, false) = false`, mốc `captures_lsn_max`) với `live_attempt a` theo `a.merchant_id = c.merchant_id AND a.attempt_id = c.authorized_attempt_id`, group by `(a.merchant_id, a.attempt_id, c.capture_id)`, `HAVING count_if(c.status = 'charged') > 0`; lấy giá trị `charged` đầu tiên (`min_by(..., c.source_lsn) FILTER (WHERE c.status = 'charged')`), `external_ref = max_by(c.connector_capture_id, c.source_lsn) FILTER (WHERE c.connector_capture_id IS NOT NULL)`, `parent_ref = a.txn_id`, `event_date_vn = CAST(at_timezone(with_timezone(min_by(c.modified_at, c.source_lsn) FILTER (WHERE c.status = 'charged'), 'UTC'), 'Asia/Ho_Chi_Minh') AS date)`.
   - Lọc `external_ref IS NOT NULL AND parent_ref IS NOT NULL`, khử trùng theo `(connector, external_ref)` ưu tiên `source_lsn ASC`.
   - **Tương thích ngược cột khóa:** Xuất `connector_transaction_id = external_ref` (giữ nguyên tên cột S9a), đồng thời xuất `external_ref` và `parent_ref`. Với `automatic`/`manual`, `external_ref = connector_transaction_id = parent_ref`.
4. **Loại merchant `is_test` (`docs/06` §6):**
   - `LEFT JOIN {{ ref('merchant_profile') }} p ON p.merchant_id = c.merchant_id AND p.effective_from <= c.event_date_vn AND (p.effective_to IS NULL OR c.event_date_vn < p.effective_to)`
   - `WHERE COALESCE(p.is_test, false) = false`
5. **Dẫn xuất `region_type`:**
   - `CASE WHEN issuer_country IS NULL THEN CAST(NULL AS varchar) WHEN issuer_country = 'VN' THEN 'DOMESTIC' ELSE 'INTERNATIONAL' END AS region_type`

### 5.2 Cập nhật `marts.fee_cost` (`models/marts/fee_cost.sql`)

- **Cấu hình:** `materialized='table'`, `on_table_exists='replace'`, `partitioning: "ARRAY['month(event_date_vn)']"`, `format: "'PARQUET'"`, `compression_codec: "'ZSTD'"`, `target_max_file_size: "'256MB'"`, `tags=['fee']`.
- **Nối `connector_cost` theo độ đặc hiệu (khớp `core/money_event.sql:302-318`):**
  - Điều kiện nối: `cost.connector = c.connector AND cost.card_scheme = c.card_network AND cost.currency = c.currency AND cost.effective_from <= c.event_date_vn AND (cost.effective_to IS NULL OR c.event_date_vn < cost.effective_to) AND (cost.region_type IS NULL OR cost.region_type = c.region_type) AND (cost.card_funding IS NULL OR cost.card_funding = c.card_funding)`.
  - Xếp hạng bằng `row_number() OVER (PARTITION BY c.connector, c.external_ref ORDER BY (CASE WHEN cost.region_type IS NOT NULL THEN 1 ELSE 0 END) + (CASE WHEN cost.card_funding IS NOT NULL THEN 1 ELSE 0 END) DESC)` và chọn `rn = 1`.
  - Xác định `has_cost_source` động qua CTE `cost_connectors AS (SELECT DISTINCT connector FROM {{ ref('connector_cost') }})` thay cho hardcode `connector <> 'ibis'`.
- **Nối file settlement:**
  - `LEFT JOIN {{ ref('recon_internal') }} ri ON ri.connector = p.connector AND ri.event_type = 'settled' AND ri.external_ref = p.external_ref`
  - `LEFT JOIN first_settled_line sf` từ `{{ ref('settlement_line') }}` (`WHERE sl.event_type = 'settled' AND sl.external_ref IS NOT NULL`, `row_number() OVER (PARTITION BY sl.connector, sl.external_ref ORDER BY sl.delivered_at ASC, sl.file_name ASC, sl.line_no ASC) = 1`, trùng khớp `core/recon_internal.sql:35-65`) để lấy `settlement_date`, `file_cost_currency = sf.fee_currency`, `file_fx_rate = sf.fx_rate`.
- **Các cột phí & trạng thái:**
  - `expected_fee_exact` (`decimal(38, 10)`): `CAST(p.gross_minor AS decimal(38, 10)) * (p.expected_fee_pct + COALESCE(p.fx_fee_pct, 0)) / DECIMAL '100' + CAST(p.expected_fixed_fee_minor AS decimal(38, 10))` (trong `currency` giao dịch).
  - `expected_cost_minor` (`bigint`): `{{ fee_minor('p.gross_minor', '(p.expected_fee_pct + COALESCE(p.fx_fee_pct, 0))', 'p.expected_fixed_fee_minor') }}` (trong `currency` giao dịch).
  - `file_cost_minor` (`bigint`): `ri.file_fee_minor` (trong `file_cost_currency`, `NULL` nếu chưa có file).
  - `file_cost_currency` (`varchar`), `file_fx_rate` (`decimal(18, 8)`), `settlement_date` (`date`): lấy từ `sf` khi `ri.status IN ('matched', 'matched_with_diff')`, ngược lại `NULL`.
  - `expected_cost_file_ccy_minor` (`bigint`): khi `ri.file_fee_minor IS NOT NULL` và `p.expected_fee_exact IS NOT NULL`, gọi `{{ fee_in_file_currency('p.expected_fee_exact', 'sf.fx_rate', "COALESCE(sf.fee_currency <> p.currency, false)") }}`.
  - `cost_minor` (`bigint`): `NULL` nếu `p.expected_fee_pct IS NULL`; `ri.file_fee_minor` nếu có trong file; ngược lại `expected_cost_minor`.
  - `cost_currency` (`varchar`): `NULL` nếu `p.expected_fee_pct IS NULL`; `COALESCE(sf.fee_currency, p.currency)` nếu `ri.file_fee_minor IS NOT NULL`; ngược lại `p.currency`.
  - `cost_status`: `no_cost_source` (khi `has_cost_source = false`) → `estimated_missing_tariff` (`expected_fee_pct IS NULL`) → `actual` (`ri.status IN ('matched', 'matched_with_diff')`) → `estimated_missing_in_file` (`ri.status = 'missing_in_file'`) → `estimated_pending`.
- **Bảo toàn cột S9a:** Giữ nguyên tên và kiểu của toàn bộ 14 cột S9a (`attempt_id`, `connector`, `connector_transaction_id`, `merchant_id`, `card_network`, `currency`, `gross_minor`, `event_date_vn`, `due_date`, `expected_cost_minor`, `file_cost_minor`, `cost_minor`, `cost_status`, `as_of`) và bổ sung `external_ref`, `parent_ref`, `settlement_date`, `file_cost_currency`, `file_fx_rate`, `expected_cost_file_ccy_minor`, `cost_currency`.

### 5.3 Macro `fee_decimal` (`macros/fee_minor.sql`)

Thêm macro không làm tròn cho doanh thu:
```sql
{% macro fee_decimal(gross, pct, fixed) -%}
(CAST({{ gross }} AS decimal(38, 0)) * CAST({{ pct }} AS decimal(9, 4)) * DECIMAL '0.01' + CAST({{ fixed }} AS decimal(38, 6)))
{%- endmacro %}
```
Kiểu `decimal(38, 6)` đảm bảo cộng dồn chính xác mọi khoản MDR và phụ phí FX theo từng dòng ngày trước khi làm tròn half-up một lần ở `fee_margin_daily`.

### 5.4 `marts.fee_revenue` (`KPI-FEE-01`, `models/marts/fee_revenue.sql`)

- **Cấu hình & Hạt:** `materialized='table'`, `on_table_exists='replace'`, `partitioning: "ARRAY['month(event_date_vn)']"`, `PARQUET`, `ZSTD`, `256MB`, `tags=['fee']`. Khóa duy nhất `(connector, connector_transaction_id)`.
- **Nối `core.merchant_pricing`:**
  - `mp.merchant_id = c.merchant_id AND mp.card_scheme = c.card_network AND mp.region_type = c.region_type AND mp.currency = c.currency AND mp.pricing_model = 'BLENDED'`
  - `AND (mp.card_funding IS NULL OR mp.card_funding = c.card_funding)` — xếp hạng `CASE WHEN mp.card_funding IS NOT NULL THEN 1 ELSE 0 END DESC`, chọn `rn = 1`. (**Không** dùng `IS NOT DISTINCT FROM` vì `merchant_pricing.card_funding` là `NULL` wildcard).
  - `AND mp.effective_from <= c.event_date_vn AND (mp.effective_to IS NULL OR c.event_date_vn < mp.effective_to)`.
  - Bảo vệ `load_relation(ref('merchant_pricing'))` khi `execute=false` hoặc DB chưa có bảng `merchant_pricing`.
- **Thứ tự ưu tiên `pricing_status`:**
  1. `WHEN COALESCE(NULLIF(c.payment_method, ''), 'card') <> 'card' OR c.card_network IS NULL THEN 'non_card'`
  2. `WHEN c.region_type IS NULL THEN 'missing_region'`
  3. `WHEN mp.blended_pct IS NULL THEN 'missing_tariff'`
  4. `ELSE 'matched'`
- **Công thức (`docs/06` §2–3):**
  - `mdr_fee_decimal` (`decimal(38, 6)`): `{{ fee_decimal('c.gross_minor', 'mp.blended_pct', 'mp.fixed_fee_minor') }}` khi `pricing_status = 'matched'`, ngược lại `NULL`.
  - `fx_surcharge_decimal` (`decimal(38, 6)`): `{{ fee_decimal('c.gross_minor', 'mp.fx_surcharge_pct', '0') }}` khi `pricing_status = 'matched'` và `c.currency <> 'VND'`; `CAST(0 AS decimal(38, 6))` khi `pricing_status = 'matched'` và `c.currency = 'VND'`; ngược lại `NULL`.
  - `revenue_decimal` (`decimal(38, 6)`): `mdr_fee_decimal + fx_surcharge_decimal`.
- **Danh sách cột:** `attempt_id`, `connector`, `connector_transaction_id`, `external_ref`, `parent_ref`, `merchant_id`, `card_network`, `card_funding`, `region_type`, `currency`, `gross_minor`, `event_date_vn`, `pricing_status`, `blended_pct`, `fixed_fee_minor`, `fx_surcharge_pct`, `mdr_fee_decimal`, `fx_surcharge_decimal`, `revenue_decimal`, `as_of`.
- **Các singular guard tests (`pipelines/transform/dbt/tests/`):**
  - `assert_fee_pricing_blended_only.sql` (`severity: error`): fail nếu `core.merchant_pricing` có dòng `pricing_model <> 'BLENDED'`.
  - `assert_no_refund_mdr_returned.sql` (`severity: error`): fail nếu `core.merchant_pricing` có `COALESCE(refund_mdr_returned, false) = true` (từ chối rõ ràng bằng test dbt, không dùng `raise_compiler_error`).
  - `assert_fee_revenue_pricing_unique_match.sql`: fail nếu một capture `matched` khớp nhiều hơn 1 dòng `merchant_pricing` ở cùng mức đặc hiệu cao nhất.
  - `assert_fee_revenue_cost_key_parity.sql`: fail nếu tập khóa `(connector, connector_transaction_id)` khác nhau giữa `fee_revenue` và `fee_cost`.

### 5.5 `marts.fee_margin_daily` (`KPI-FEE-03`, `models/marts/fee_margin_daily.sql`)

- **Cấu hình & Hạt:** `materialized='table'`, `on_table_exists='replace'`, `partitioning: "ARRAY['month(event_date_vn)']"`, `PARQUET`, `ZSTD`, `256MB`, `tags=['fee']`.
- **Khóa nhóm:** `(event_date_vn, merchant_id, connector, card_network, currency)` (`unique` test trong `schema.yml` dùng `"CAST(event_date_vn AS varchar) || '|' || merchant_id || '|' || connector || '|' || COALESCE(card_network, '__NULL__') || '|' || currency"`).
- **Định nghĩa độ phủ (`margin_coverage_pct`):**
  - `is_priced = (r.pricing_status = 'matched')`, `is_costed = (c.cost_status NOT IN ('no_cost_source', 'estimated_missing_tariff'))`, `is_covered = (is_priced AND is_costed)`.
  - `gmv_orig_minor = sum(r.gross_minor)` (toàn bộ capture hợp lệ); `costed_gmv_orig_minor = sum(CASE WHEN is_covered THEN r.gross_minor ELSE 0 END)`; `margin_coverage_pct = 100.0 * CAST(costed_gmv_orig_minor AS double) / NULLIF(CAST(gmv_orig_minor AS double), 0)`.
- **Tiền tệ gốc & Thứ tự làm tròn (`docs/06` §3):**
  - `revenue_orig_minor`: `CAST(floor(sum(r.revenue_decimal) + DECIMAL '0.5') AS bigint)` khi `count_if(is_priced) > 0`, ngược lại `NULL` (làm tròn half-up **một lần** mỗi dòng ngày).
  - `expected_cost_orig_minor`: `sum(c.expected_cost_minor)` (trong `currency` giao dịch).
  - `cost_orig_minor` và `margin_orig_minor`: chỉ có giá trị khi `count_if(is_costed) > 0` (hoặc `count_if(is_covered) > 0`) **và** mọi dòng có chi phí trong nhóm đều có `c.cost_currency = r.currency`; nếu nhóm trộn lẫn `VND` (ví dụ Kestrel USD `actual` được quyết toán bằng `VND`) thì để `NULL` để không cộng lẫn USD cent và VND đồng. `margin_vnd` luôn được tính đầy đủ cho các trường hợp này.
- **Tra cứu FX set-based ≤ 7 ngày (Trino 484):**
  - Tập hợp distinct `(currency, target_date)` gồm `(r.currency, r.event_date_vn)` và `(c.cost_currency, cost_fx_date)` với `cost_fx_date = CASE WHEN c.cost_status = 'actual' AND c.settlement_date IS NOT NULL THEN c.settlement_date ELSE c.event_date_vn END` cho mọi bản ghi `c.cost_currency <> 'VND'`.
  - `LEFT JOIN {{ ref('fx_rate') }} fx ON fx.base_currency = k.currency AND fx.quote_currency = 'VND' AND fx.rate_date BETWEEN date_add('day', -7, k.target_date) AND k.target_date`, nhóm theo `(k.currency, k.target_date)`:
    - `max_by(fx.rate, fx.rate_date) AS rate`
    - `date_diff('day', max(fx.rate_date), k.target_date) AS fx_age_days`
  - `fx_status` (`accepted_values: ['ok', 'fallback', 'stale']`):
    - `'stale'` nếu `capture_fx_rate IS NULL` (khi `r.currency <> 'VND'`) hoặc có bất kỳ dòng chi phí nào thiếu tỷ giá trong cửa sổ 7 ngày (`cost_fx_rate IS NULL` khi `c.cost_currency <> 'VND'`).
    - `'fallback'` nếu không `'stale'` nhưng có `capture_fx_age_days > 0` hoặc `cost_fx_age_days > 0`.
    - `'ok'` trong các trường hợp còn lại.
  - Khi `fx_status = 'stale'`, toàn bộ các cột VND (`gmv_vnd`, `costed_gmv_vnd`, `revenue_vnd`, `cost_vnd`, `margin_vnd`, `margin_pct_of_costed_gmv`, `margin_pct_of_total_gmv`) phải bằng `NULL`.
  - Quy đổi `cost_vnd`: tổng theo các sub-bucket phân biệt `(cost_currency, cost_fx_date)` trong nhóm ngày, làm tròn half-up từng sub-bucket (`round_half_up(bucket_cost_minor * cost_fx_rate / 100)`, hoặc giữ nguyên khi `cost_currency = 'VND'`). Quy tắc làm tròn theo sub-bucket này được ghi rõ vào [docs/06-fee-margin-rules.md](../../06-fee-margin-rules.md) §3.
  - `margin_vnd = covered_revenue_vnd - covered_cost_vnd` (khi `both_priced_and_costed_count > 0` và `fx_status <> 'stale'`, ngược lại `NULL`).
  - `margin_pct_of_costed_gmv = 100.0 * CAST(margin_vnd AS double) / NULLIF(CAST(costed_gmv_vnd AS double), 0)`.
  - `margin_pct_of_total_gmv = 100.0 * CAST(margin_vnd AS double) / NULLIF(CAST(gmv_vnd AS double), 0)`.
- **Schema tests có điều kiện (`models/marts/schema.yml`):**
  - `not_null` vô điều kiện: `gmv_orig_minor`, `attempt_count`, `priced_attempt_count`, `costed_attempt_count`, `both_priced_and_costed_count`, `fx_status`, `as_of`.
  - `not_null` có điều kiện `config: {where: ...}`:
    - `revenue_orig_minor`: `priced_attempt_count > 0`
    - `cost_orig_minor`: `costed_attempt_count > 0 AND NOT (connector = 'kestrel' AND currency <> 'VND')`
    - `gmv_vnd`: `fx_status <> 'stale'`
    - `revenue_vnd`: `priced_attempt_count > 0 AND fx_status <> 'stale'`
    - `cost_vnd`: `costed_attempt_count > 0 AND fx_status <> 'stale'`
    - `margin_vnd`: `both_priced_and_costed_count > 0 AND fx_status <> 'stale'`
    - `margin_pct_of_costed_gmv`: `both_priced_and_costed_count > 0 AND fx_status <> 'stale' AND costed_gmv_vnd > 0`
    - `margin_pct_of_total_gmv`: `both_priced_and_costed_count > 0 AND fx_status <> 'stale' AND gmv_vnd > 0`
  - Cấu hình `where` giúp `dbt test --select marts --vars '{"ci_guards": true}'` pass ngay cả trên fixture `test_cost_status_of_each_case` vốn có chủ đích tạo nhóm `missing_region` / `no_cost_source`.
- **Đối chiếu với `fee_expected.csv` (`test_dbt_fee_answers.py`):**
  - `fee_expected.csv::expected_revenue_minor` ↔ `fee_margin_daily.revenue_orig_minor`
  - `fee_expected.csv::expected_cost_minor` (tiền tệ giao dịch) ↔ `fee_margin_daily.expected_cost_orig_minor`
  - `fee_expected.csv::expected_margin_minor` ↔ `fee_margin_daily.revenue_orig_minor - fee_margin_daily.expected_cost_orig_minor`
  - Với các dòng Kestrel `USD` có chi phí `actual` (tính bằng `VND`), khẳng định tường minh `fee_margin_daily.cost_orig_minor IS NULL` và `fee_margin_daily.margin_orig_minor IS NULL` (không cộng lẫn USD cent và VND đồng), trong khi `fee_margin_daily.margin_vnd` luôn có giá trị (`IS NOT NULL` khi đủ tỷ giá).

### 5.6 Cập nhật `marts.fee_variance` (`KPI-FEE-04`, D4 `double_fee` & `downgrade`)

- **Nguồn:** `{{ ref('fee_cost') }} c LEFT JOIN {{ ref('recon_internal') }} ri ON ri.connector = c.connector AND ri.event_type = 'settled' AND ri.external_ref = c.external_ref`.
- **Điều kiện lọc:** `WHERE c.cost_status = 'actual' AND c.expected_cost_file_ccy_minor IS NOT NULL AND abs(c.file_cost_minor - c.expected_cost_file_ccy_minor) > {{ threshold }}` (mặc định `threshold = 1`).
- **Tiền tệ & Số tiền:**
  - `currency`: tiền tệ giao dịch (`c.currency`).
  - `fee_currency`: `COALESCE(c.file_cost_currency, c.currency)`.
  - `expected_cost_minor`: `c.expected_cost_file_ccy_minor` (trong `fee_currency`).
  - `file_cost_minor`: `c.file_cost_minor` (trong `fee_currency`).
  - `variance_minor`: `c.file_cost_minor - c.expected_cost_file_ccy_minor` (trong `fee_currency`).
- **Phân loại `variance_reason` (`accepted_values: [double_fee, downgrade, other]`):**
  1. `WHEN ri.diff_type = 'fee_downgrade' THEN 'downgrade'` (tái sử dụng điều kiện 3 bước của `core/recon_internal.sql:103-109, 138`: lệch phí + capture > 48h sau `authorized_at_utc` + `sl_fee_interchange_minor == expected_interchange * 1.5`).
  2. `WHEN COALESCE(ri.diff_type, '') NOT IN ('amount', 'both') AND c.expected_cost_file_ccy_minor > 0 AND c.file_cost_minor = 2 * c.expected_cost_file_ccy_minor THEN 'double_fee'` (nhận diện chính xác các dòng D4 2× phí của Kestrel trên cả VND và USD mà không bắt nhầm các dòng `fee_diff` ngẫu nhiên ±5%..50%).
  3. `ELSE 'other'`
- **Lưu ý `fx_diff` khi đối chiếu `recon_breaks.csv`:** Trong `simulator/src/tohaku_sim/settle/kestrel.py`, các dòng `fx_diff` có `file_fee_minor` khớp đúng với biểu phí khi quy đổi bằng `sf.fx_rate` của chính dòng đó (chỉ lệch tỷ giá so với VCB spread). Do `expected_cost_file_ccy_minor` dùng `sf.fx_rate` ([recon_internal.sql:98](../../../pipelines/transform/dbt/models/core/recon_internal.sql#L98)), `file_cost_minor - expected_cost_file_ccy_minor = 0`, nên chúng **không phải** sai lệch phí trong `fee_variance`. Vì vậy khi đối chiếu đáp án ở `test_dbt_fee_answers.py`, `recon_breaks.csv` phải lọc `break_type IN ('fee_diff', 'fee_downgrade')` (và loại các merchant `is_test`).
- **Lưu ý dòng trùng lặp (`duplicate_in_file`, `duplicate_across_files`):** Đã được `core.recon_file_line` và S11 (`marts.fct_recon_file_line`, `kpi_recon_02`, `kpi_recon_04`) phát hiện và đếm đầy đủ. Giữ `fee_variance` ở hạt `recon_internal` (`first_settled_line`) + quy tắc `2 * expected` giúp nhất quán hoàn toàn với D4 của [docs/05-fake-data-rules.md](../../05-fake-data-rules.md) §9 và `kestrel.py` mà không làm phức tạp hoặc phá vỡ S6/S11.

### 5.7 Bảng kiểm chứng kịch bản D5 (`merchant_1720000002`) theo tỷ trọng thẻ

Kiểm chứng trực tiếp từ `simulator/config/default.yaml:14, 77-81`, `simulator/src/tohaku_sim/world/cards.py:137-138` (`if network == "napas": card_type = "debit"` — tỷ trọng `credit_share_domestic` chỉ áp dụng cho Visa/MC/JCB, không áp dụng cho Napas), `simulator/src/tohaku_sim/world/merchant_ref.py`, `simulator/src/tohaku_sim/world/connector_cost.py`, và `simulator/tests/unit/test_fee_d5.py`:
- Merchant D5 là `merchant_1720000002` (`segment: large`, `industry: food_delivery`, `usd_share: 0.0`, phân bổ connector `{kestrel: 0.44, heron: 0.34, ibis: 0.22}` trong `default.yaml:14` — lưu ý `docs/05` §3.2 văn bản nêu 70% Ibis nhưng cấu hình thực tế là `0.22`, giữ nguyên `default.yaml`). Vì `fee_cost` ở S9b tính chi phí cho cả 3 connector, `margin_coverage_pct` của `merchant_1720000002` đạt **100%**.
- **Biên kỳ vọng (VND) tại `GROSS_VND = 1_000_000`** với tỷ trọng thẻ trong `default.yaml:77-81` (`VND intl = 0.15`; nội địa `{visa: 0.4375, mastercard: 0.30, jcb: 0.075, napas: 0.1875}`; quốc tế `{visa: 0.50, mastercard: 0.30, jcb: 0.20}`; `credit_share_domestic = 0.55` trên Visa/MC/JCB và `napas` luôn là `debit`; `credit_share_international = 0.80`):

| Connector / Nhóm | `2025-12-31` (trước D5) | `2026-01-01` (cắt MDR D5) | `2026-03-01` (Heron +0.10%) | `2026-04-01` (tăng chi phí Ibis) |
|---|---:|---:|---:|---:|
| **Ibis — Nội địa** | `+2,525.00` | `+25.00` *(Visa `-500`, MC `-1,500`, JCB `-4,500`; Napas `+5,500`)* | `+25.00` | **`-1,381.25`** |
| **Ibis — Quốc tế** | `+8,900.00` | `+4,400.00` | `+4,400.00` | `+2,900.00` |
| **Ibis — Tổng hợp tỷ trọng thẻ** | **`+3,481.25`** | **`+681.25`** | **`+681.25`** | **`-739.0625`** |
| **Heron — Nội địa** | `0.00` | `-2,500.00` | `-3,500.00` | `-3,500.00` |
| **Heron — Quốc tế** | `+1,000.00` | `-3,500.00` | `-4,500.00` | `-4,500.00` |
| **Heron — Tổng hợp tỷ trọng thẻ** | **`+150.00`** | **`-2,650.00`** | **`-3,650.00`** | **`-3,650.00`** |
| **Kestrel — Nội địa** | `+4,958.75` | `+2,458.75` | `+2,458.75` | `+2,458.75` |
| **Kestrel — Quốc tế** | `+3,640.00` | `-860.00` | `-860.00` | `-860.00` |
| **Kestrel — Tổng hợp tỷ trọng thẻ** | **`+4,760.9375`** | **`+1,960.9375`** | **`+1,960.9375`** | **`+1,960.9375`** |
| **Toàn bộ connector (`0.44 kestrel + 0.34 heron + 0.22 ibis`)** | **`+2,911.6875`** | **`+111.6875`** | **`-228.3125`** | **`-540.78125`** |

*Diễn giải dấu biên D5:* Ngày `2026-01-01` (cắt MDR D5), tại `1_000_000 VND`, biên tổng hợp toàn connector bị nén mạnh từ `+2,911.6875 VND` xuống **`+111.6875 VND`** (trong đó Heron đảo chiều âm ngay lập tức `-2,650.00 VND`, Ibis nội địa Visa/MC/JCB âm hoặc giữ âm, Kestrel quốc tế đảo chiều âm `-860.00 VND`), và biên tổng hợp toàn connector **chuyển hẳn sang âm từ `2026-03-01` (`-228.3125 VND`)** rồi âm sâu hơn từ `2026-04-01` (`-540.78125 VND`). Tại median `120,000 VND` của `food_delivery`, phần chênh phí cố định (`1,500 VND` MDR so với `500..1,500 VND` chi phí) bù đắp cho phần lỗ theo tỷ lệ % trên các giao dịch nhỏ. Vì vậy `test_fee_d5.py` kiểm chứng bảng tỷ trọng tại `1_000_000 VND`, còn integration test (`test_dbt_fee_variance.py`) kiểm chứng sự nén/đảo chiều biên pre/post `2026-01-01` trên `fee_margin_daily` kèm `margin_coverage_pct`.

### 5.8 Đáp án độc lập Simulator (`fee_expected.csv`)

- **Files:** `simulator/src/tohaku_sim/writers/answers.py`, `simulator/src/tohaku_sim/cli.py`, `simulator/src/tohaku_sim/settle/kestrel.py`, `simulator/src/tohaku_sim/settle/heron.py`.
- **Chữ ký tương thích ngược:**
  `write_fee_expected(out_dir, planned, breaks, *, connector="ibis", pricing_rows=None, profile_rows=None)`
  Gọi từ `write_settle_answers(...)` cho cả `ibis`, `kestrel`, `heron` (và truyền `pricing_rows=build_merchant_pricing(cfg)`, `profile_rows=build_merchant_profiles(cfg)` từ `cli.py::_settle`).
- **Quy tắc tính toán độc lập bằng `Decimal` theo `docs/06`:**
  1. **Loại merchant `is_test`:** Khi có `profile_rows`, tra cứu SCD2 theo `(ev.merchant_id, ev.event_date_vn)` (`effective_from <= d < effective_to`) và bỏ qua nếu `is_test == True` (vì `MoneyLedger` chỉ lọc `sandbox_accounts`, trong khi `test_merchants` đi qua `kestrel` và `heron`).
  2. **Chi phí kỳ vọng (`expected_cost_minor`) theo tiền tệ giao dịch:** Dùng `cost = event_cost(ev)` và `round_half_up(abs(ev.amount_minor) * (cost.expected_fee_pct + cost.fx_fee_pct) / 100) + cost.expected_fixed_fee_minor`. **Không** dùng `KestrelPlanned.fee_minor` cho cột này vì `KestrelPlanned.fee_minor` đã nhân tỷ giá sang `VND` cho sự kiện `USD`.
  3. **Chi phí file (`file_cost_minor`) & `file_cost_currency`:** `file_cost_currency = "VND"` cho `kestrel` và `ev.currency` cho `ibis`/`heron`. Mặc định khi không có break là `p.billed.total` đối với `KestrelPlanned` (ghi nhận cả `fee_downgrade`) và `p.fee_minor` đối với `Planned`.
  4. **Doanh thu & Biên (`expected_revenue_minor`, `expected_margin_minor`):** Tra cứu `MerchantPricingRow` khớp `(merchant_id, card_network, region_of(issuer_country), card_funding or None, currency)` tại `event_date_vn`, cộng dồn `Decimal` theo nhóm ngày rồi làm tròn half-up **một lần** mỗi nhóm → `expected_revenue_minor`; `expected_margin_minor = expected_revenue_minor - expected_cost_minor` (tính trong **tiền tệ giao dịch**; khi đối chiếu với `fee_margin_daily` ở `test_dbt_fee_answers.py`, so sánh với `revenue_orig_minor - expected_cost_orig_minor`, không phải `margin_orig_minor` khi Kestrel USD `actual` được quyết toán bằng `VND`; để rỗng `""` nếu thiếu `pricing_rows` hoặc trong nhóm có sự kiện thiếu biểu phí/vùng).
- **12 cột của `fee_expected.csv`:**
  `date_vn, merchant_id, connector, card_network, currency, gmv_minor, expected_cost_minor, file_cost_minor, file_attempts, file_cost_currency, expected_revenue_minor, expected_margin_minor` (giữ nguyên thứ tự 9 cột S9a và nối thêm 3 cột mới ở cuối).

### 5.9 Kết nối Dagster, `maintenance.py` và `dbt_project.yml`

- `pipelines/transform/dbt/dbt_project.yml`: khai báo `+tags: ['fee']` riêng cho `fee_revenue` và `fee_margin_daily` dưới `models.tohaku_lake.marts` (không đặt `+tags` ở thư mục cha `marts` để tránh kéo `perf`/`recon`/`disp` vào `fee_dbt`).
- `pipelines/orchestration/dagster/src/tohaku_lake/assets_dbt.py`: `fee_dbt` đã dùng `select="tag:fee"` và `recon_as_of(lake)` trong `recon_fee_dbt_job` (`recon_dbt` → `fee_dbt`, `recon_mart_dbt`), không cần sửa logic orchestration.
- `pipelines/orchestration/dagster/src/tohaku_lake/maintenance.py:36`: cập nhật `MART_TABLES = ("fct_payment_attempt", "fct_payment_order", "fee_cost", "fee_variance", "fee_revenue", "fee_margin_daily")` để dọn snapshot cũ và orphan files cho 2 bảng mart mới.

---

## 6. Yêu cầu vận hành, Chất lượng dữ liệu & Tài nguyên (`AGENTS.md` §4)

1. **Idempotency (`AGENTS.md` §7):**
   - Cả 4 bảng `fee_cost`, `fee_revenue`, `fee_margin_daily`, `fee_variance` đọc `as_of` và `source_lsn_max`/`captures_lsn_max` từ `core.recon_run_input` và rebuild hoàn toàn bằng `on_table_exists='replace'`.
   - Cùng đầu vào và cùng `as_of`, lần chạy thứ hai cho ra đúng cùng tập dòng từng byte. Phải có integration test chạy model 2 lần liên tiếp và kiểm tra không đổi kết quả trong `test_dbt_fee.py`, `test_dbt_fee_variance.py`, và `test_dbt_fee_answers.py`.
2. **Chạy lại & Backfill:**
   - Khi cần backfill hoặc chạy lại một ngày `as_of` cũ, chạy `recon_dbt` với `as_of` tương ứng rồi chạy `fee_dbt`.
   - **Giới hạn ghi nhận:** Trong S8, `core/merchant_pricing.sql`, `core/merchant_profile.sql`, và `core/fx_rate.sql` hiện lấy file tham chiếu mới nhất trong `raw.landing_file` mà chưa lọc `delivered_at <= as_of` và `ingested_at <= ingested_at_max` (khác `core/connector_cost.sql:28-31`). Vì vậy, chạy lại `as_of` quá khứ sau khi đã có snapshot reference mới hơn sẽ áp dụng snapshot mới đó; việc thêm cắt `as_of` cho 3 bảng S8 thuộc phạm vi hardening S8/S9 sau này.
3. **Dữ liệu đến muộn & Đổi schema:**
   - CDC đến muộn (hoặc `captures` đến muộn) tăng `source_lsn_max`/`captures_lsn_max` ở lần recon kế tiếp; file settlement đến muộn cập nhật `recon_internal.status` (`estimated_pending` → `actual`) và `settlement_line`; `fx_rate` đến muộn cập nhật `fx_status` (`stale`/`fallback` → `ok`). Tất cả tự động cập nhật ở lần chạy `fee_dbt` kế tiếp do rebuild toàn phần.
   - Đổi schema ở nguồn CDC được kiểm tra bởi `gen-type-map.py` và `schema_contract.assert_contract` trước khi vào `events`/`core`. Các model `marts.fee_*` chọn danh sách cột tường minh và dùng `CREATE OR REPLACE TABLE`, nên không bị gãy khi bảng nguồn thêm cột mới không liên quan.
4. **Múi giờ (VN UTC+7 so với UTC):**
   - Thời điểm capture từ `stg_payment_attempt.modified_at` và `stg_captures.modified_at` ở UTC được đổi sang ngày VN bằng `CAST(at_timezone(with_timezone(ts, 'UTC'), 'Asia/Ho_Chi_Minh') AS date)` (nhất quán với `core/money_event.sql:271`).
   - Mọi so khớp hiệu lực SCD2 (`merchant_pricing`, `merchant_profile`, `connector_cost`) và tỷ giá ngày capture (`fx_rate`) đều dùng `event_date_vn`. Riêng `cost_fx_date` cho chi phí `actual` dùng `settlement_date` của file settlement.
5. **Kiểm chứng & Độc lập đáp án:**
   - Offline gates: `bash scripts/check-gates.sh --no-stdin`, unit `simulator`, unit `dagster`, và `dbt parse`.
   - Integration & E2E: `test_dbt_fee.py` (fixture tự kiểm chứng bằng `Decimal` trong Python, gồm `23:30 UTC`, `pricing_status`, FX 7 ngày fallback & `stale`, A6 refund invariance & `refund_mdr_returned=true` fail, `pricing_model != 'BLENDED'` fail, idempotency 2 lần), `test_dbt_fee_variance.py` (D4 VND+USD, `downgrade` với lịch sử CDC `authorized`→`charged`, D5 pre/post `2026-01-01`, idempotency 2 lần), `test_dbt_fee_answers.py` (đối chiếu 3 connector với `fee_expected.csv` & `recon_breaks.csv`, idempotency 2 lần), và hồi quy S6/S11 (`test_dbt_recon.py`, `test_dbt_recon_mart.py`).
   - Độc lập đáp án: `simulator` và `dbt` không share code; `fee_expected.csv` không bao gồm cột quy đổi FX nên đường FX fallback/stale được kiểm chứng độc lập bằng fixture tỷ giá cố định trong `test_dbt_fee.py`.
6. **Partition, Compaction & Giới hạn tài nguyên:**
   - **Partition & Lưu trữ:** Cả 4 bảng `marts.fee_*` dùng `ARRAY['month(event_date_vn)']`, format `PARQUET`, nén `ZSTD`, `target_max_file_size = '256MB'`.
   - **Compaction & Hết hạn snapshot:** Vì dùng `on_table_exists='replace'`, không chạy `EXECUTE optimize` (tránh tranh chấp/vô ích khi replace toàn bảng). Job `maintenance` (`maintenance.py:36, 235-263`) chạy `expire_snapshots(retention_threshold => '7d')` và `remove_orphan_files(retention_threshold => '7d')` ([Trino Iceberg Maintenance](https://trino.io/docs/current/connector/iceberg.html#expire_snapshots)). Thêm `fee_revenue` và `fee_margin_daily` vào `MART_TABLES` để không phình metadata/object storage.
   - **Tài nguyên & Nút thắt bộ nhớ:** Theo số đo Task 0.3 ([2026-12-08-fee-margin-design.md](2026-12-08-fee-margin-design.md) §7.1), Trino cỡ dev (768 MB/node) chịu được ~1,1M attempt lịch sử (`fee_dbt`: 21–32s, 250–330 MB) và Trino 5 GB/node chịu được ~11M attempt (`fee_dbt`: 55–59s, 2,6 GB). `fee_revenue` quét cùng khối lượng `stg_payment_attempt` như `fee_cost` (chạy tuần tự trong `fee_dbt` với `pool=RECON_DBT_POOL`), còn `fee_margin_daily` đọc từ `fee_revenue` và `fee_cost` đã vật chất hoá. Do đó ngưỡng giới hạn bộ nhớ vẫn là `TopNRankingOperator` trong view `stg_payment_attempt` (~240 MB / triệu attempt); trước go-live nếu vượt tải phải thực hiện task vật chất hoá incremental cho `stg_payment_attempt` trước khi xét chuyển `marts.fee_*` sang incremental.

---

## 7. Danh sách giả định cần xác minh (`UNVERIFIED` / `BLOCKED`)

1. **Hợp đồng `payment_method_data` trên Postgres OLTP thật (`BLOCKED` cùng S2):** `CardIssuingCountryConverter.java` ([decisions/014](../../decisions/014-card-attributes-into-lake.md)) giả định mã quốc gia phát hành nằm tại JSON path `card.card_issuing_country_code` dạng ISO alpha-2; cần xác minh trên nguồn OLTP thật khi được bàn giao `TOHAKU_SOURCE_HANDOFF_FILE`.
2. **Biểu phí Kestrel, Heron & Ibis vùng thẻ:** Biểu phí Kestrel và Heron trong `connector_cost` là giá trị giả định nội bộ ([docs/STATUS.md](../../STATUS.md) dòng 44); chi phí Ibis không phụ thuộc vùng là nợ kỹ thuật ([decisions/015](../../decisions/015-ibis-cost-region-independent.md)) chờ lát IC++.
3. **Tính sẵn sàng stack `lake` tại local:** Tại thời điểm thiết kế (`2026-12-17`), môi trường local không có sẵn image Docker `lake` (`trino`, `lakekeeper`, `rustfs`, `tohaku-lake-dagster`), `.secrets/` chưa sinh, và ổ đĩa `/` còn 2,6 GB trống (99% đã dùng). Nếu không giải phóng dung lượng đĩa local, toàn bộ integration tests tầng `lake` (`test_dbt_fee.py`, `test_dbt_fee_variance.py`, `test_dbt_fee_answers.py`, `dbt test --select marts --vars '{"ci_guards": true}'`) sẽ được ghi nhận trạng thái chưa thể chạy local và uỷ quyền cho CI `.github/workflows/lake-integration.yml`.
4. **`GIẢ ĐỊNH:` Hạn chế correlated scalar subquery của Trino 484:** Cần xác nhận trên Trino 484 khi chạy integration test rằng thiết kế set-based `LEFT JOIN` + `max_by` không vướng hạn chế correlated subquery và trả kết quả fallback 7 ngày chính xác.
