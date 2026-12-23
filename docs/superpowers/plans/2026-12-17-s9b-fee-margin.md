# Kế hoạch triển khai S9b — Doanh thu phí MDR, Biên lợi nhuận ngày và Chênh lệch D4/D5

> **Lưu ý vận hành:** Triển khai theo từng milestone có phạm vi file tách biệt (disjoint ownership). Mọi khẳng định, lệnh kiểm chứng và kết quả phải đối chiếu bằng lần chạy thật.

**Mục tiêu:** Xây dựng và kiểm chứng đầy đủ S9b gồm `marts.fee_revenue` (`KPI-FEE-01`), `marts.fee_margin_daily` (`KPI-FEE-03`), mở rộng `marts.fee_cost` (`KPI-FEE-02`, đa connector + `captures` cho `manual_multiple`) và `marts.fee_variance` (`KPI-FEE-04`, D4 `double_fee` & `downgrade`), đáp án độc lập `fee_expected.csv` cho 3 connector (`ibis`, `kestrel`, `heron`), bảng D5 theo tỷ trọng thẻ, test idempotency 2 lần chạy liên tiếp (`AGENTS.md` §7), và cập nhật `docs/STATUS.md`.

**Kiến trúc:** dbt-trino 1.11.0 trên Apache Iceberg (Trino 484 + Lakekeeper + RustFS), Dagster (`recon_fee_dbt_job` chạy `recon_dbt` → `fee_dbt`, `recon_mart_dbt`), simulator Python 3.12 (`uv`). Không import chéo giữa `simulator/` và `pipelines/`. Tái sử dụng `card_issuing_country` / `region_type` đã hợp nhất ở PR #24 ([decisions/014](../../decisions/014-card-attributes-into-lake.md)); giữ nguyên S6/S11 (`core.recon_internal`, `core.recon_file_line`, `core.money_event`, `marts.fct_recon_*`, `marts.kpi_recon_*`).

**Spec kỹ thuật:** [2026-12-17-s9b-fee-margin-design.md](../specs/2026-12-17-s9b-fee-margin-design.md)

---

## Định nghĩa hoàn thành (Definition of Done)

| # | Tiêu chí nghiệm thu | Cách kiểm chứng |
|---|---|---|
| B1 | `marts.fee_cost`, `marts.fee_revenue`, `marts.fee_margin_daily` khớp `fee_expected.csv` trên cả `ibis`, `kestrel`, `heron` (bao gồm `region_type`, `manual_multiple` qua `captures`, loại `is_test`, làm tròn nửa lên theo nhóm ngày) | `test_dbt_fee_answers.py` + `test_dbt_fee.py` |
| B2 | `marts.fee_variance` phân loại đúng `double_fee` (VND & USD), `downgrade` (`fee_downgrade` từ `recon_internal`), `other`, so sánh trong `fee_currency`, khớp `recon_breaks.csv` (`break_type IN ('fee_diff', 'fee_downgrade')`) | `test_dbt_fee_variance.py` + `test_dbt_fee_answers.py` |
| B3 | Kịch bản D5 (`merchant_1720000002`): bảng tỷ trọng thẻ ở `1_000_000 VND` khớp simulator (trên `2026-01-01` biên tổng hợp bị nén mạnh xuống `+111.6875 VND`, Heron đảo chiều âm `-2,650.00 VND`, Ibis nội địa Visa/MC/JCB âm, và biên tổng hợp chuyển âm từ `2026-03-01` `-228.3125 VND`), kèm kiểm chứng pre/post `2026-01-01` trên `fee_margin_daily` với `margin_coverage_pct = 100%` | `test_fee_d5.py` + `test_dbt_fee_variance.py` |
| B4 | Idempotency 2 lần chạy liên tiếp không có input mới cho kết quả không đổi trên mọi model mới hoặc sửa đổi (`fee_cost`, `fee_revenue`, `fee_margin_daily`, `fee_variance`) (`AGENTS.md` §7) | `test_dbt_fee.py`, `test_dbt_fee_variance.py`, `test_dbt_fee_answers.py` |
| B5 | Offline gates, unit test `simulator`, unit test `dagster`, `dbt parse`, `dbt test --select marts --vars '{"ci_guards": true}'`, hồi quy S6/S11 (`test_dbt_recon.py`, `test_dbt_recon_mart.py`) đạt 100% (hoặc ghi rõ lý do nếu stack `lake` không khả dụng tại local) | Xem mục Gates bên dưới |
| B6 | Spec & Plan được `plan-critic` rà soát với `0 BLOCKER` và `0 MAJOR`; `docs/06-fee-margin-rules.md` và `docs/STATUS.md` được cập nhật đầy đủ (kèm trạng thái `BLOCKED` của S2 CDC thật) | Kết quả `plan-critic` & diff `docs/` |

---

## Ràng buộc chung

- Không import giữa `simulator/` và `pipelines/` (kiểm soát bằng Ruff `banned-api`).
- Giữ nguyên S6/S11 (`core/money_event.sql`, `core/recon_internal.sql`, `core/recon_file_line.sql`, `models/marts/recon/`).
- Mọi tên model, macro, hàm, comment viết bằng tiếng Anh; tài liệu `docs/` viết bằng tiếng Việt.
- Không commit hay push khi chưa có yêu cầu.

---

## Milestone 1 — Tài liệu quy ước, Spec, Plan & `plan-critic` Review

**Phạm vi file sở hữu:**
- `docs/superpowers/specs/2026-12-17-s9b-fee-margin-design.md` (mới)
- `docs/superpowers/plans/2026-12-17-s9b-fee-margin.md` (mới)
- `docs/06-fee-margin-rules.md` (cập nhật)

**Các bước:**
- [x] **1.1** Viết spec kỹ thuật S9b (`docs/superpowers/specs/2026-12-17-s9b-fee-margin-design.md`) đầy đủ nguyên nhân gốc, 2–4 phương án cho từng quyết định thiết kế, hợp đồng §5.1–§5.9, bảng D5, vận hành/idempotency/backfill/múi giờ/partition/tài nguyên, và danh sách phụ thuộc `UNVERIFIED`/`BLOCKED` trong `docs/STATUS.md`.
- [x] **1.2** Viết kế hoạch triển khai (`docs/superpowers/plans/2026-12-17-s9b-fee-margin.md`) với các milestone rời nhau, lệnh kiểm chứng và kết quả kỳ vọng rõ ràng.
- [x] **1.3** Cập nhật `docs/06-fee-margin-rules.md`:
  - §1: ghi nhận hạt `captures` cho `manual_multiple` (khớp `core.money_event` và `settle` của simulator), trong khi `automatic`/`manual` giữ nguyên 1 dòng cho mỗi `payment_attempt` đã `charged`.
  - §3: bổ sung quy tắc làm tròn half-up theo từng sub-bucket `(cost_currency, cost_fx_date)` cho `fee_margin_daily.cost_vnd` khi một dòng ngày gộp nhiều ngày quyết toán hoặc nhiều tiền tệ chi phí.
  - §5: đổi điều kiện `no_cost_source` từ *"hiện mọi connector ngoài Ibis"* thành *"connector chưa có biểu phí trong `connector_cost`"*, và ghi chú chi phí thực tế Kestrel USD được xuất hóa đơn bằng `VND` (`fee_currency = 'VND'`).
  - §7: bổ sung quy tắc phân loại `double_fee` và `downgrade` bên cạnh `other`, và nêu rõ phép so sánh thực hiện trong `fee_currency`.
- [x] **1.4** Cho `plan-critic` (`docs/agents/plan-critic.md`) review cả spec và plan; sửa toàn bộ `BLOCKER` và `MAJOR` tới khi đạt `VERDICT: APPROVE` hoặc hết `BLOCKER`/`MAJOR`.

**Kiểm chứng M1:**
```bash
bash scripts/check-gates.sh --no-stdin
```
Kỳ vọng: `exit 0` (Ruff, `test_policy.py`, offline `dbt parse` xanh).

---

## Milestone 2 — Simulator `fee_expected.csv` Đa Connector & Bảng D5

**Phạm vi file sở hữu:**
- `simulator/src/tohaku_sim/writers/answers.py`
- `simulator/src/tohaku_sim/settle/kestrel.py`
- `simulator/src/tohaku_sim/settle/heron.py`
- `simulator/src/tohaku_sim/cli.py`
- `simulator/README.md`
- `simulator/tests/unit/test_settle_faults.py`
- `simulator/tests/unit/test_kestrel_sdr.py`
- `simulator/tests/unit/test_fee_d5.py`

**Các bước:**
- [x] **2.1** Cập nhật `write_fee_expected(out_dir, planned, breaks, *, connector="ibis", pricing_rows=None, profile_rows=None)` trong `answers.py`:
  - Giữ giá trị mặc định cho tham số keyword để không làm gãy các caller unit test hiện có (`test_settle_faults.py`).
  - Loại sự kiện thuộc merchant có `is_test == True` tại `event_date_vn` theo SCD2 khi `profile_rows` được truyền vào.
  - Tính `expected_cost_minor` theo **tiền tệ giao dịch** (`ev.currency`) bằng `event_cost(ev)` và `expected_fee_pct + cost.fx_fee_pct` (tuyệt đối không dùng `KestrelPlanned.fee_minor`).
  - Đặt `file_cost_currency = "VND"` cho `kestrel` và `ev.currency` cho `ibis`/`heron`; `default_file_fee` lấy `p.billed.total` cho `KestrelPlanned` và `p.fee_minor` cho `Planned`.
  - Tính `expected_revenue_minor` (cộng dồn `Decimal` theo nhóm ngày rồi làm tròn half-up 1 lần) và `expected_margin_minor = expected_revenue_minor - expected_cost_minor` khi có `pricing_rows` và toàn bộ sự kiện trong nhóm đều matched; ngược lại xuất `""`.
  - Ghi đủ 12 cột: `date_vn, merchant_id, connector, card_network, currency, gmv_minor, expected_cost_minor, file_cost_minor, file_attempts, file_cost_currency, expected_revenue_minor, expected_margin_minor`.
- [x] **2.2** Gọi `write_fee_expected` trong `write_settle_answers` cho cả 3 connector (`ibis`, `kestrel`, `heron`); truyền `pricing_rows=build_merchant_pricing(cfg)` và `profile_rows=build_merchant_profiles(cfg)` từ `cli.py::_settle` vào `write_settle_answers`, `write_kestrel_answers`, `write_heron_answers`.
- [x] **2.3** Mở rộng unit tests:
  - `test_settle_faults.py`: kiểm tra 12 cột `fee_expected.csv`, quy tắc làm tròn doanh thu 1 lần mỗi nhóm ngày, `is_test` exclusion, `expected_margin_minor`.
  - `test_kestrel_sdr.py`: kiểm tra Kestrel USD `expected_cost_minor` tính bằng USD cents trong khi `file_cost_minor` và `file_cost_currency` là VND, đồng thời giữ `fee_downgrade` trong `file_cost_minor`.
  - `test_fee_d5.py`: bổ sung kiểm tra bảng biên tổng hợp theo tỷ trọng thẻ của `default.yaml` (`0.44 kestrel + 0.34 heron + 0.22 ibis`, lưu ý `world/cards.py:137-138` ép `napas` luôn là `debit`) tại `1_000_000 VND`: Kestrel (`+4,760.9375` → `+1,960.9375`), Heron (`+150.00` → `-2,650.00` → `-3,650.00`), Ibis (`+3,481.25` → `+681.25` → `-739.0625`), và tổng hợp toàn connector (`2025-12-31`: `+2,911.6875`; `2026-01-01`: `+111.6875` bị nén mạnh khi Heron và nội địa Visa/MC/JCB chuyển âm; `2026-03-01`: `-228.3125` biên tổng hợp chuyển âm; `2026-04-01`: `-540.78125`).
- [x] **2.4** Cập nhật `simulator/README.md` mô tả các cột mới và 3 connector của `fee_expected.csv`.

**Kiểm chứng M2:**
```bash
uv run --project simulator pytest simulator/tests/unit -q
bash scripts/check-gates.sh --no-stdin
```
Kỳ vọng: toàn bộ unit tests `simulator` pass (`>= 286 passed`, `0 failed`), `check-gates.sh` exit `0`.

---

## Milestone 3 — dbt Models, Macros, Schema Tests & Singular Guards

**Phạm vi file sở hữu:**
- `pipelines/transform/dbt/dbt_project.yml`
- `pipelines/transform/dbt/macros/fee_minor.sql`
- `pipelines/transform/dbt/models/marts/fee_cost.sql`
- `pipelines/transform/dbt/models/marts/fee_revenue.sql` (mới)
- `pipelines/transform/dbt/models/marts/fee_margin_daily.sql` (mới)
- `pipelines/transform/dbt/models/marts/fee_variance.sql`
- `pipelines/transform/dbt/models/marts/schema.yml`
- `pipelines/transform/dbt/tests/assert_fee_pricing_blended_only.sql` (mới)
- `pipelines/transform/dbt/tests/assert_no_refund_mdr_returned.sql` (mới)
- `pipelines/transform/dbt/tests/assert_fee_revenue_pricing_unique_match.sql` (mới)
- `pipelines/transform/dbt/tests/assert_fee_revenue_cost_key_parity.sql` (mới)
- `pipelines/transform/dbt/README.md`

**Các bước:**
- [x] **3.1** Thêm macro `fee_decimal(gross, pct, fixed)` vào `macros/fee_minor.sql` trả về `decimal(38, 6)` không làm tròn.
- [x] **3.2** Đăng ký `+tags: ['fee']` cho `fee_revenue` và `fee_margin_daily` trong `dbt_project.yml` (dưới `models.tohaku_lake.marts`).
- [x] **3.3** Cập nhật `models/marts/fee_cost.sql`:
  - Áp dụng hợp đồng capture-scope chung (`attempt_versions` → `attempt` → `live_attempt` + nhánh `stg_captures` khi `manual_multiple`, bảo vệ bằng `load_relation`).
  - Nối `connector_cost` theo độ đặc hiệu (`region_type`, `card_funding`, cộng `fx_fee_pct`), xác định `has_cost_source` từ tập connector trong `connector_cost`.
  - Nối `recon_internal` và `first_settled_line` từ `settlement_line` để lấy `settlement_date`, `file_cost_currency`, `file_fx_rate`, tính `expected_cost_file_ccy_minor` qua `fee_in_file_currency`, giữ nguyên đủ 14 cột S9a và thêm các cột S9b.
- [x] **3.4** Tạo `models/marts/fee_revenue.sql`:
  - Dùng chính xác cùng tập capture hợp lệ như `fee_cost.sql` (chia sẻ hợp đồng §5.1).
  - Dẫn xuất `region_type` từ `issuer_country` (PR #24 / `decisions/014`).
  - Nối `merchant_pricing` (`BLENDED`, `currency`, `region_type`, `(mp.card_funding IS NULL OR mp.card_funding = c.card_funding)` xếp hạng ưu tiên đặc hiệu cao nhất, SCD2 ngày VN, bảo vệ `load_relation`).
  - Tính `pricing_status` (`non_card`, `missing_region`, `missing_tariff`, `matched`), `mdr_fee_decimal`, `fx_surcharge_decimal` (`currency <> 'VND'`), `revenue_decimal`.
- [x] **3.5** Tạo `models/marts/fee_margin_daily.sql`:
  - Nhóm `(event_date_vn, merchant_id, connector, card_network, currency)` từ `fee_revenue` JOIN `fee_cost`.
  - Tính GMV tổng, GMV có chi phí & định giá, `margin_coverage_pct`, `revenue_orig_minor` (half-up 1 lần mỗi dòng ngày), `cost_orig_minor` và `margin_orig_minor` (`NULL` khi mixed currency như Kestrel USD).
  - Tra cứu FX set-based ≤ 7 ngày (`core.fx_rate`) bằng `max_by(fx.rate, fx.rate_date)` trên tập `(currency, target_date)` phân biệt cho cả ngày capture và sub-bucket `(cost_currency, cost_fx_date)`.
  - Tính `fx_status` (`ok`, `fallback`, `stale`), mọi cột `*_vnd`, `margin_pct_of_costed_gmv`, `margin_pct_of_total_gmv`.
- [x] **3.6** Cập nhật `models/marts/fee_variance.sql`:
  - So sánh `file_cost_minor` với `expected_cost_file_ccy_minor` trong `fee_currency`.
  - Phân loại `variance_reason`: `downgrade` (`ri.diff_type = 'fee_downgrade'`), `double_fee` (`COALESCE(ri.diff_type, '') NOT IN ('amount', 'both') AND expected_cost_file_ccy_minor > 0 AND file_cost_minor = 2 * expected_cost_file_ccy_minor`), `other`.
- [x] **3.7** Cập nhật `models/marts/schema.yml` (cập nhật `accepted_values` của `fee_variance.variance_reason` thành `[double_fee, downgrade, other]`, thêm mô tả & test `unique`/`not_null` có điều kiện `where` cho `fee_revenue` và `fee_margin_daily`), thêm 4 singular test trong `pipelines/transform/dbt/tests/`, và cập nhật mục "Mart phí (`marts`)" trong `pipelines/transform/dbt/README.md`.

**Kiểm chứng M3:**
```bash
dbt_tmp=$(mktemp -d) && cp pipelines/transform/dbt/profiles.yml.example "$dbt_tmp/profiles.yml"
DBT_SEND_ANONYMOUS_USAGE_STATS=false TOHAKU_TRINO_PORT=1 uv run --project pipelines/orchestration/dagster dbt parse \
  --project-dir pipelines/transform/dbt --profiles-dir "$dbt_tmp" --target-path "$dbt_tmp/target" --no-partial-parse
rm -rf "$dbt_tmp"
bash scripts/check-gates.sh --no-stdin
```
Kỳ vọng: `dbt parse` exit `0`, `check-gates.sh` exit `0`.

---

## Milestone 4 — Dagster Maintenance, Unit Tests & CI Workflow

**Phạm vi file sở hữu:**
- `pipelines/orchestration/dagster/src/tohaku_lake/maintenance.py`
- `pipelines/orchestration/dagster/tests/unit/test_maintenance_sql.py`
- `pipelines/orchestration/dagster/tests/unit/test_dbt_schedule.py`
- `pipelines/orchestration/dagster/tests/unit/test_marts_namespace.py`
- `.github/workflows/lake-integration.yml`

**Lưu ý phối hợp:** M3 và M4 phải cùng có mặt trước khi chạy unit tests `dagster` vì `test_dbt_schedule.py` và `test_marts_namespace.py` đọc manifest/config của dbt.

**Các bước:**
- [x] **4.1** Cập nhật `MART_TABLES` trong `maintenance.py` thành `("fct_payment_attempt", "fct_payment_order", "fee_cost", "fee_variance", "fee_revenue", "fee_margin_daily")`.
- [x] **4.2** Cập nhật `test_maintenance_sql.py`, `test_dbt_schedule.py` (`fee_dbt` keys gồm 4 bảng `marts/fee_*`), và `test_marts_namespace.py` (kiểm tra `+tags: ['fee']` cho 4 model phí).
- [x] **4.3** Thêm `tests/integration/test_dbt_fee_variance.py` vào danh sách chạy của `.github/workflows/lake-integration.yml`.

**Kiểm chứng M4 (chạy sau khi M3 + M4 cùng hoàn thành):**
```bash
uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit -q
bash scripts/check-gates.sh --no-stdin
```
Kỳ vọng: toàn bộ unit tests `dagster` pass (`>= 470 passed`, `0 failed`), `check-gates.sh` exit `0`.

---

## Milestone 5 — Integration Tests & Two-Run Idempotency Verification

**Phạm vi file sở hữu:**
- `pipelines/orchestration/dagster/tests/integration/test_dbt_fee.py`
- `pipelines/orchestration/dagster/tests/integration/test_dbt_fee_variance.py` (mới)
- `pipelines/orchestration/dagster/tests/integration/test_dbt_fee_answers.py`

**Các bước:**
- [x] **5.1** Cập nhật `test_dbt_fee.py`:
  - Cập nhật `_seed_world` và `_build` để nạp/chạy thêm `merchant_pricing` và `fx_rate` (ngoài `merchant_profile`).
  - Bổ sung tests cho `fee_revenue`: `pricing_status` (`matched`, `missing_tariff`, `missing_region`, `non_card`), capture lúc `23:30 UTC` rơi sang ngày VN hôm sau dùng biểu phí mới, wildcard `card_funding IS NULL`, A6 (refund không làm đổi doanh thu, và singular test `assert_no_refund_mdr_returned` fail khi `refund_mdr_returned = true`), và `assert_fee_pricing_blended_only` fail khi `pricing_model <> 'BLENDED'`.
  - Bổ sung tests cho `fee_margin_daily`: khớp tổng với `fee_revenue` & `fee_cost`, làm tròn 1 lần mỗi dòng ngày, quy đổi FX (`USD` cent / 100 × rate), fallback ≤ 7 ngày (`fx_status = 'fallback'`), quá 7 ngày (`fx_status = 'stale'` và mọi cột `*_vnd` = `NULL`), làm tròn sub-bucket `cost_vnd`, `margin_coverage_pct`.
  - Bổ sung kiểm tra **idempotency 2 lần chạy liên tiếp không có input mới** cho `fee_cost`, `fee_revenue`, `fee_margin_daily`, `fee_variance` (`AGENTS.md` §7).
- [x] **5.2** Tạo `test_dbt_fee_variance.py`:
  - Là nơi kiểm chứng tích hợp đầy đủ cho kịch bản **D4** (`double_fee` trên cả `VND` và `USD` theo quy tắc `2026-06-18..19` với `fee_currency = 'VND'` cho Kestrel USD), `downgrade` với lịch sử CDC đa phiên bản (`authorized` rồi `charged` > 48h và `sl_fee_interchange_minor = 1.5 * expected`), `other`, `gross_mismatch` (`diff_type = 'both'` với `include_in_total = false`).
  - Kiểm tra **D5** pre/post `2026-01-01` trên `fee_margin_daily` kèm `margin_coverage_pct = 100%` (kiểm chứng biến động biên trên `2026-01-01`: Heron đảo chiều âm và Ibis nội địa Visa/MC/JCB âm trong khi biên tổng hợp bị nén mạnh còn `+111.6875 VND` trên `1_000_000 VND` trước khi chuyển âm hẳn từ `2026-03-01`).
  - Kiểm tra **idempotency 2 lần chạy liên tiếp không có input mới** cho `fee_variance` và `fee_margin_daily` (`AGENTS.md` §7).
- [x] **5.3** Cập nhật `test_dbt_fee_answers.py`:
  - **Cố định cửa sổ chạy:** Giữ nguyên `_WINDOW_FROM = "2026-03-16"` .. `_WINDOW_TO = "2026-04-30"` (tránh nhân đôi thời gian chạy của `lake-integration.yml`); phần kiểm chứng tích hợp D4 `2026-06-18..19` nằm hoàn toàn ở `test_dbt_fee_variance.py` (Step 5.2).
  - **Xử lý ràng buộc snapshot `op='r'` của `_load_world` (dùng `_stream_oltp_table` lấy dòng cuối từ Postgres):**
    1. *`captures` và `lsn` đơn điệu tăng:* Stream thêm bảng `captures` nối tiếp chuỗi `start_lsn` đơn điệu liên tục qua `payment_intent` → `payment_attempt` → `captures` → `merchant_connector_account` → `merchant_account` để `manual_multiple` khớp giữa `fee_cost`/`fee_revenue` và `fee_expected.csv`.
    2. *Heron `status_rollback` (`charged -> authorized`):* Dòng rollback có trong `fee_expected.csv` (`MoneyLedger`) nhưng không có trong `fee_cost`/`fee_revenue` (vì Postgres chỉ giữ trạng thái cuối `authorized`); lọc/đối trừ bằng `support/recon_expected.py::rollback_settled_refs` (theo đúng mẫu của `test_dbt_recon_mart.py:123-132`).
    3. *`fee_downgrade` dưới `op='r'`:* Vì `op='r'` đặt `authorized_at_utc = event_at_utc`, các dòng `fee_downgrade` trong `recon_breaks.csv` xuất hiện với `variance_reason = 'other'` trong `test_dbt_fee_answers.py` (vẫn khớp `variance_minor`); hành vi `variance_reason = 'downgrade'` được kiểm chứng bằng lịch sử CDC đa phiên bản trong `test_dbt_fee_variance.py` (Step 5.2).
  - **Đối chiếu `fee_expected.csv` trên cả 3 connector (`ibis`, `kestrel`, `heron`):**
    - So sánh `fee_cost` + `fee_revenue` + `fee_margin_daily` với `fee_expected.csv` (12 cột):
      - `fee_margin_daily.revenue_orig_minor` ↔ `fee_expected.csv::expected_revenue_minor`
      - `fee_margin_daily.expected_cost_orig_minor` ↔ `fee_expected.csv::expected_cost_minor` (tiền tệ giao dịch)
      - `(fee_margin_daily.revenue_orig_minor - fee_margin_daily.expected_cost_orig_minor)` ↔ `fee_expected.csv::expected_margin_minor`
      - Khẳng định tường minh `fee_margin_daily.cost_orig_minor IS NULL` và `fee_margin_daily.margin_orig_minor IS NULL` cho các dòng Kestrel `USD` có chi phí `actual` (quyết toán bằng `VND`), trong khi `fee_margin_daily.margin_vnd IS NOT NULL`.
  - **Đối chiếu `fee_variance` với `recon_breaks.csv`:** Join theo `(connector, external_ref)` (dùng `connector_transaction_id = external_ref`, **không** join theo `parent_ref` đối với `manual_multiple`), lọc `break_type IN ('fee_diff', 'fee_downgrade')` (loại `fx_diff` vì so theo `sf.fx_rate`), và loại các merchant `is_test` thông qua `answers/money_events/`.
  - **Idempotency 2 lần chạy (`AGENTS.md` §7):** Chạy lại `tag:fee` lần 2 không có input mới và khẳng định toàn bộ 4 bảng `fee_cost`, `fee_revenue`, `fee_margin_daily`, `fee_variance` giống hệt từng dòng.

**Kiểm chứng M5 (khi stack `lake` Docker + `TOHAKU_TEST_OLTP_DSN` + đủ dung lượng đĩa khả dụng):**
```bash
uv run --project pipelines/orchestration/dagster pytest \
  pipelines/orchestration/dagster/tests/integration/test_dbt_fee.py \
  pipelines/orchestration/dagster/tests/integration/test_dbt_fee_variance.py \
  pipelines/orchestration/dagster/tests/integration/test_dbt_fee_answers.py -q
uv run --project pipelines/orchestration/dagster pytest \
  pipelines/orchestration/dagster/tests/integration/test_dbt_recon.py \
  pipelines/orchestration/dagster/tests/integration/test_dbt_recon_mart.py -q
```
Kỳ vọng: toàn bộ integration tests pass; nếu stack `lake` chưa sẵn sàng trên máy local (thiếu image / `.secrets` / dung lượng đĩa), ghi rõ lý do và danh sách test chưa chạy được vào `docs/STATUS.md`.

---

## Milestone 6 — Cập nhật `docs/STATUS.md`

**Phạm vi file sở hữu:**
- `docs/STATUS.md`

**Các bước:**
- [x] **6.1** Thêm/cập nhật dòng **S9b** trong `docs/STATUS.md` với:
  - Liên kết tới spec `2026-12-17-s9b-fee-margin-design` và plan `2026-12-17-s9b-fee-margin`.
  - Bằng chứng thực tế của các lệnh đã chạy (offline gates, unit `simulator`, unit `dagster`, `dbt parse`, hoặc integration tests nếu chạy trên stack `lake`).
  - Trạng thái chính xác theo quy ước của `docs/STATUS.md`: chỉ đánh dấu `DONE` khi đủ bằng chứng chạy thật trên stack `lake`; nếu chưa chạy integration `lake` do môi trường local không đủ dung lượng/stack thì ghi rõ trạng thái `UNVERIFIED` (hoặc `BLOCKED` cho phần nguồn CDC thật của S2) và liệt kê nguyên nhân cụ thể cùng các kiểm tra còn thiếu.
- [x] **6.2** Kiểm tra `git status` để chắc chắn không có file tạm, không commit/push khi chưa được yêu cầu, và chạy `bash scripts/check-gates.sh --no-stdin` lần cuối.
