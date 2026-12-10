# Lát B: file Kestrel, Heron, sao kê ngân hàng và thuộc tính thẻ — Implementation Plan

> **For agentic workers:** làm từng task theo thứ tự; mỗi task kết thúc bằng lệnh kiểm chứng và kết quả kỳ vọng. Steps dùng checkbox (`- [ ]`).

**Goal:** `region_type` vào lake không kèm PII; file Kestrel, Heron và sao kê ngân hàng đi trọn từ simulator tới `core`; đối soát ba connector và đối soát batch ↔ sao kê đạt A10 và khớp `bank_breaks`; hợp đồng, độ tươi, alert cho mọi nguồn landing.

**Spec:** `docs/superpowers/specs/2026-12-10-kestrel-heron-bank-statement-design.md`. **Phụ thuộc cứng:** Lát A (`docs/superpowers/plans/2026-12-10-money-event-recon-ibis-fraud.md`) đã xong và có bằng chứng ở `docs/STATUS.md`.

**Tech Stack:** như Lát A, thêm Maven + JDK cho custom converter Debezium 3.3.2.

## Global Constraints

- Như Lát A (branch riêng, không đụng `origin`, không commit khi chưa được yêu cầu, ranh giới import, quy tắc 7, `scripts/check-gates.sh` xanh).
- Không đổi schema các hợp đồng của Lát A (`settlement_line` v2, `connector_cost` v2, `money_event`, khoá đối soát). Cần đổi thì dừng và sửa Lát A trước.
- Không có PII trong topic, `raw`, `events`: mọi thay đổi CDC đi kèm privacy canary.
- Nghiệm thu CDC với Postgres nguồn thật vẫn `BLOCKED` cùng S2; mọi test CDC chạy trên `sim_test` và stack cô lập.

## Review Focus

1. Cổng privacy không bị nới: `payment_method_data` chỉ đi qua khi có converter đăng ký (Task 3).
2. Điền ngược `region_type` cho dữ liệu đã có (Task 5).
3. Lệch phí và lệch tỷ giá của dòng USD Kestrel tách đúng nhóm (Task 12).
4. Ký quỹ, cut-off UTC, attempt bị lùi trạng thái không bị báo lệch (Task 12, 15).
5. Đáp án theo thư mục connector, sao kê sinh từ cả ba connector (Task 9).

---

### Task 0: Điều kiện bắt đầu

- [ ] `docs/STATUS.md` có dòng Lát A với bằng chứng `test_money_event_recon_e2e.py` passed; nếu không, dừng.
- [ ] Mốc CDC: `pipelines/ingestion/debezium/scripts/test-stack.sh unit` và `... source` trên `sim_test` passed; ghi ngày. `source` cần `TOHAKU_SOURCE_HANDOFF_FILE`, `COMPOSE_PROJECT_NAME=tohaku-cdc-test-*`, `TOHAKU_ADMIN_PASSWORD_FILE`, `TOHAKU_SOURCE_PASSWORD_FILE`, `TOHAKU_CONNECT_SECRET_FILE`, `TOHAKU_SOURCE_NETWORK` (`test-stack.sh:17-27`); không có ⇒ ghi `BLOCKED` và dừng Task 2–5 (Task 6–15 vẫn làm được: `region_type` NULL khớp dòng wildcard, Lát A §3.3).
- [ ] S8 (`core.fx_rate`, `core.merchant_profile.onboarded_on`) và S6 còn `UNVERIFIED` ở `docs/STATUS.md`: cần bằng chứng `dbt test` của S8 còn xanh sau Lát A, hoặc ghi rõ chấp nhận rủi ro trong `docs/STATUS.md` trước khi làm Task 12, 13.

### Task 1: Ghi quyết định

**Files:** `docs/decisions/013-heron-payout-and-bank-statement-grain.md`, `docs/decisions/014-card-attributes-into-lake.md`; `docs/05-fake-data-rules.md` thêm [bổ sung] ở §7.3, §7.4 trỏ tới `013`.

- [ ] Viết theo spec §14 và bảng phương án T1–T4 (§3.1).
- [ ] Kiểm: `ls docs/decisions/01[34]-*.md` có 2 file; `grep -n "013" docs/05-fake-data-rules.md` có ít nhất 2 dòng.

### Task 2: Xác minh SPI và viết converter

**Files:** `pipelines/ingestion/debezium/converters/` (mới: `pom.xml`, `src/main/java/.../CardIssuingCountryConverter.java`, `src/test/java/...`), `README.md` của thư mục.

- [ ] Spike trước: converter tối thiểu đăng ký cho `payment_attempt.payment_method_data`, chạy với Debezium 3.3.2 + `pgoutput` trên `sim_test`, ở cả snapshot ban đầu, luồng streaming và incremental snapshot (spike tự cấu hình kênh signal tạm bằng tay; cấu hình chính thức ở Task 3). Tiêu chí: topic có chuỗi mã quốc gia, không có phần còn lại của JSON. Không đạt ⇒ dừng, ghi vào "Findings khi xây" và chuyển phương án T3 (spec §3.1) qua một sửa spec.
- [ ] Xác minh tên trường `card_issuing_country_code` trong `AdditionalCardInfo` ở Hyperswitch `1592793` (`crates/api_models/src/payments.rs`); không có thì thêm bảng ánh xạ tên → mã.
- [ ] JUnit: JSON đúng ⇒ mã; JSON thiếu `card` hoặc khoá ⇒ NULL; JSON hỏng ⇒ NULL và bộ đếm tăng; `__debezium_unavailable_value` ⇒ trả nguyên chuỗi; mọi khoá khác (`last4`, `card_isin`, `card_exp_*`) không bao giờ có trong đầu ra.
- [ ] Kiểm: `mvn -B -f pipelines/ingestion/debezium/converters/pom.xml verify` ⇒ BUILD SUCCESS.

### Task 3: Cổng privacy và cấu hình connector

**Files:** `pipelines/ingestion/debezium/src/tohaku_cdc/policy.py` (`ColumnRule.converter`, luật `jsonb` + converter đăng ký), `connector.py` (sinh `converters` và `signal.*`, `read.only=true`), `connectors/column-policy.yaml` (`payment_method_data` của `payment_attempt`: `include: true`, `converter: card_issuing_country`), `connectors/payments.json`, `src/tohaku_cdc/reconcile.py` (cột có converter: phía Postgres trích bằng SQL `payment_method_data->'card'->>'card_issuing_country_code'`), `tests/support.py` (`canary_payload` bơm cả cột có converter), `tests/unit/test_policy.py`, `tests/unit/test_reconcile.py` (bỏ khẳng định dòng 63, thêm ca cột có converter), `tests/unit/test_connector*.py`.

- [ ] Test: `include: true` cho `jsonb` không converter ⇒ `CdcError`; converter không đăng ký ⇒ `CdcError`; `test_no_sensitive_column_is_captured` vẫn liệt kê `payment_method_data` và chỉ qua khi có converter; cấu hình sinh ra có `converters=card_issuing_country`, `card_issuing_country.type=...`, `signal.enabled.channels` gồm `kafka`, `read.only=true`; `reconcile` tính digest cột có converter bằng SQL trích, cột thường không đổi.
- [ ] Kiểm: `uv run --project pipelines/ingestion/debezium pytest pipelines/ingestion/debezium/tests/unit -q` ⇒ passed; `scripts/check-gates.sh` xanh.

### Task 4: Image Connect, CI, schema Avro, type map

**Files:** `infra/services/kafka-connect/Dockerfile` (multi-stage: stage Maven pin digest build jar từ source, stage cuối chép vào thư mục plugin Debezium Postgres), `.github/workflows/cdc.yml` (job `mvn -B verify`), `pipelines/ingestion/debezium/tests/fixtures/avro/` (export lại), `pipelines/transform/dbt/type_maps/column_handling.yml` (`payment_attempt.toast.payment_method_data: fail`), `pipelines/transform/dbt/type_maps/payment_attempt.yml` (sinh lại), `models/core/stg_payment_attempt.sql` (cột `card_issuing_country_code`), `pipelines/ingestion/debezium/tests/integration/test_privacy.py`, `test_registry_ddl.py`, `pipelines/orchestration/dagster/tests/integration/test_dbt_stg_payment_attempt.py` (mới hoặc thêm vào file test `core` có sẵn), `docs/decisions/014` (ghi converter "incubating").

- [ ] Export lại fixture Avro theo `tests/fixtures/avro/README.md`; kiểm tương thích `FULL_TRANSITIVE` bằng ca mới `test_payment_attempt_converter_schema_is_compatible` trong `tests/integration/test_registry_ddl.py` (`test-stack.sh registry` chỉ chạy kịch bản restart/restore/hang/stop, không kiểm tương thích).
- [ ] Sinh lại type map (lệnh đầy đủ):
  `uv run --project pipelines/orchestration/dagster python pipelines/orchestration/dagster/scripts/gen-type-map.py <export>/payment_attempt.Value.avsc --policy pipelines/ingestion/debezium/connectors/column-policy.yaml --handling pipelines/transform/dbt/type_maps/column_handling.yml > pipelines/transform/dbt/type_maps/payment_attempt.yml`;
  `git diff` kỳ vọng: **thêm** một cột `payment_method_data` (varchar, `toast: fail`), không dòng nào khác đổi.
- [ ] Privacy canary: ca mới `test_converter_column_drops_card_details` trong `tests/integration/test_privacy.py` bơm `last4`, `card_isin`, `card_exp_*` vào `payment_method_data` ở `sim_test`; khẳng định không chuỗi nào có trong topic, `raw.payment_attempt`, `events.payment_attempt`, và topic có đúng mã quốc gia.
- [ ] Quy tắc 7: test hai lần liền cho `stg_payment_attempt` (cột mới), theo mẫu `test_second_run_without_new_input_merges_zero_rows` (`test_dbt_recon.py:1506`).
- [ ] Kiểm:
  - `test-stack.sh unit` ⇒ passed;
  - `test-stack.sh source -k "test_converter_column_drops_card_details"` ⇒ 1 passed; `test-stack.sh source` toàn bộ ⇒ passed (gồm reconcile 0/0/0);
  - `test-stack.sh source -k test_payment_attempt_converter_schema_is_compatible` (hoặc mode đúng của `test_registry_ddl.py`, xác định ở Task 0) ⇒ 1 passed;
  - `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/{test_fixture_registry,test_dbt_events,test_dbt_stg_payment_attempt}.py -q` ⇒ passed, 0 skipped.

### Task 5: `region_type` và điền ngược

**Files:** `models/core/money_event.sql` (`region_type` theo attempt), `schema.yml` (dbt test ERROR), `pipelines/ingestion/debezium/README.md` (runbook incremental snapshot qua kênh signal Kafka `read.only`), `src/tohaku_cdc/cli.py` (lệnh gửi signal, nếu chưa có).

- [ ] Runbook: bật kênh signal Kafka; gửi `execute-snapshot` cho `payment_attempt` (`type: incremental`); chờ xong; dựng lại `money_event`, `recon_internal` theo Lát A §6.
- [ ] Test CDC thật (mới, `pipelines/ingestion/debezium/tests/integration/test_snapshot.py::test_incremental_snapshot_backfills_country`): dữ liệu có trước khi bật converter; gửi signal `execute-snapshot` (`type: incremental`, `read.only`); khẳng định số bản ghi `op=r` của `payment_attempt` = `count(*)` ở `sim_test`, mọi giá trị là 2 ký tự hoặc NULL, không có canary thẻ.
- [ ] Test dbt trên fixture: phiên bản cũ không có cột ⇒ `region_type` NULL; thêm phiên bản `op=r` có cột ⇒ mọi attempt thẻ `charged` có `region_type`; `money_event` trước và sau chỉ khác cột `region_type` (`event_at_utc` không đổi); dbt test ERROR xanh; hai lần liền không đổi.
- [ ] Kiểm: `test-stack.sh source -k incremental_snapshot` ⇒ 1 passed; `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_money_event.py -k region -q` ⇒ passed.

### Task 6: Biểu phí Kestrel, Heron

**Files:** `simulator/src/tohaku_sim/world/connector_cost.py` (dòng Kestrel IC++, Heron blended, đổi markup Heron 2026-03-01, phí chargeback, `new_merchant_delay_days`, `day_cutoff_tz`), `simulator/tests/unit/test_connector_cost.py`, `models/core/schema.yml`.

- [ ] Test: mọi tổ hợp `(card_network, region_type, card_funding, currency)` mà simulator sinh ra có đúng một dòng khớp; Heron trước/sau 03-01 khác 0,10 điểm markup; IC++ tổng đúng.
- [ ] Dựng lại sau khi thêm biểu phí: watermark Lát A chỉ theo `source_lsn` CDC, nên sự kiện Kestrel, Heron nạp trước Task 6 không tự có dòng `money_event`. Chạy runbook dựng lại của Lát A (§6, Task 12 Lát A); không xây cơ chế mới.
- [ ] Test tích hợp (`test_dbt_money_event.py::test_tariff_added_after_events_requires_rebuild`): nạp sự kiện Kestrel/Heron, rồi nạp biểu phí, chạy runbook ⇒ có dòng Kestrel/Heron và kết quả = full-refresh.
- [ ] Kiểm: `uv run --project simulator pytest simulator/tests/unit/test_connector_cost.py -q` ⇒ passed; `dbt test --select core.connector_cost core.money_event` (theo cách chạy dbt của `test_dbt_connector_cost.py`) ⇒ mọi test ERROR pass; `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_money_event.py -k tariff -q` ⇒ passed.

### Task 7: Writer và lỗi cài Kestrel

**Files:** `simulator/src/tohaku_sim/writers/kestrel_sdr.py` (mới), `settle/faults.py` (theo connector), `settle/reserve.py` (mới), test `simulator/tests/unit/test_kestrel_sdr.py`, `test_settle_faults.py`.

- [ ] Test: header đúng danh sách `03` §3.2; `Batch Number` tăng mỗi ngày; `MerchantPayout` ghi ở `Net Debit` = Σ net (Credit − Debit) các dòng khác của batch (gồm ký quỹ); dòng `Fee` gross 0, phí ở `Markup`; tách phí theo đúng thứ tự làm tròn Lát A §5.2 và vector trong `simulator/README.md`; USD: phí quy VND bằng `Exchange Rate` của dòng, `Exchange Rate` = VCB − 100 bps; `fee_downgrade` khi capture > 48 giờ sau authorize; ký quỹ 10% trong 180 ngày, trả sau 90 ngày; D4 150 dòng 18–19/6; lỗi file gồm cắt cụt chỉ trên file không chia phần; lệch tỷ giá chỉ dòng USD; cùng seed cùng byte.
- [ ] Kiểm: `uv run --project simulator pytest simulator/tests/unit/test_kestrel_sdr.py simulator/tests/unit/test_settle_faults.py -q` ⇒ passed.

### Task 8: Writer và lỗi cài Heron

**Files:** `simulator/src/tohaku_sim/writers/heron_itemized.py` (mới), `settle/faults.py`, test `simulator/tests/unit/test_heron_itemized.py`.

- [ ] Test: một `automatic_payout_id` mỗi ngày mỗi tiền tệ; `source_id` = `external_ref`, `charge_id` = `parent_ref`; `balance_transaction_id` duy nhất; đơn vị lớn đúng số chữ số lẻ; gross âm cho refund, dispute; dòng `fee` cho phí chargeback; cut-off UTC: capture 00:00–06:59 VN quyết toán theo ngày UTC hôm trước + 2; T+7 cho merchant mới; không có lỗi cắt cụt.
- [ ] Kiểm: `uv run --project simulator pytest simulator/tests/unit/test_heron_itemized.py -q` ⇒ passed.

### Task 9: Sao kê ngân hàng và đáp án theo thư mục

**Files:** `simulator/src/tohaku_sim/writers/bank_statement.py` (mới), `writers/answers.py` (thư mục `answers/settle/<connector>/`, ghi tạm + `os.replace`), `cli.py` (`--connectors`, `--truncate` không xoá `landing/reference/`), test `simulator/tests/unit/test_bank_statement.py`, `test_answers.py`, `simulator/tests/integration/test_cli.py`.

- [ ] Test: một dòng mỗi `(connector, batch, tiền tệ)` có payout dương; `value_date` +0/+1 ngày làm việc; lỗi cài đúng số lượng `05` §7.4, ghi `bank_breaks.csv`; `settle --connectors kestrel` không đổi thư mục đáp án của Heron, Ibis nhưng sinh lại sao kê; `--truncate` chỉ xoá `landing/kestrel/`, `answers/settle/kestrel/`, `landing/bank_statement/`, `answers/settle/bank/`, giữ `answers/fraud/`, `answers/money_events/`, `landing/reference/` (bố cục Lát A §3.1); batch `payout_amount ≤ 0` ⇒ `not_expected`.
- [ ] Kiểm: `uv run --project simulator pytest simulator/tests/unit/test_bank_statement.py simulator/tests/unit/test_answers.py -q` và `TOHAKU_TEST_OLTP_DSN=... uv run --project simulator pytest simulator/tests/integration/test_cli.py -q` ⇒ passed, 0 skipped.

### Task 10: Parser và bảng `raw`

**Files:** `pipelines/.../landing/kestrel.py`, `heron.py`, `bank_statement.py` (mới, đọc theo luồng), `landing/ingest.py` (thêm ba dòng vào bảng điều phối), `landing/store.py` (ba bảng `raw`, ghi theo lô), `assets_landing.py`, `models/landing_sources.yml`; test `tests/unit/test_landing_kestrel.py`, `test_landing_heron.py`, `test_landing_bank_statement.py`, `tests/integration/test_landing_lake.py`.

- [ ] Test luật toàn vẹn spec §6.2 từng format: file Kestrel không `_part` mất `MerchantPayout` hoặc không cân ⇒ `rejected/truncated`; header lệch ⇒ `schema_mismatch`; dòng hỏng ⇒ nguyên văn + `bad_row_count`; Heron sai số chữ số lẻ ⇒ dòng hỏng.
- [ ] Test bộ nhớ: file Kestrel 2 triệu dòng sinh tổng hợp nạp được với giới hạn RSS cấu hình (đo `resource.getrusage`), ghi con số vào "Findings khi xây".
- [ ] Kiểm: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit -k "kestrel or heron or bank_statement" -q` và `.../tests/integration/test_landing_lake.py -q` ⇒ passed.

### Task 11: Staging ra `settlement_line` v2

**Files:** `models/core/stg_kestrel_settlement_line.sql`, `stg_heron_settlement_line.sql` (mới), `settlement_line.sql` (`UNION ALL`), `stg_settlement_keys.sql` (thêm hai nhánh), `settlement_batch.sql` (mới, view: `net_total`, `payout_amount` = `−gross_minor` dòng payout cho Ibis, Kestrel, = `net_total` cho Heron; `batch_complete`), `schema.yml` (thay test `batch_net_equals_payout` ở `tests/generic/recon_guards.sql` bằng test trên `settlement_batch`); test `tests/integration/test_dbt_settlement.py`.

- [ ] Test: ánh xạ `Type`, `reporting_category` → `event_type`; dấu; đơn vị lớn → minor; `fee_currency` của dòng USD Kestrel là VND; bản sửa thay đơn vị giao theo luật Ibis; batch Kestrel chia phần thiếu payout quá hạn ⇒ test `WARN`; Heron `payout_amount` = Σ net theo `automatic_payout_id`; Ibis không đổi so với S6; ca hai lần liền có tên cho `stg_kestrel_settlement_line`, `stg_heron_settlement_line`, `settlement_line`, `settlement_batch`.
- [ ] Kiểm: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_settlement.py -q` ⇒ passed.

### Task 12: Luật đối soát riêng

**Files:** `models/core/recon_internal.sql`, `recon_file_line.sql`, `macros/recon_helpers.sql` (so phí khác tiền tệ theo `fx_rate` dòng, `diff_type = fx`, `fee_downgrade`, biến `fx_tolerance`), `schema.yml`; test `tests/integration/test_dbt_recon.py`.

- [ ] Test: vector làm tròn phí khác tiền tệ (Lát A §5.2) cho macro dbt cho cùng kết quả với simulator; dòng USD lệch phí mà tỷ giá đúng ⇒ `fee`; lệch tỷ giá mà phí đúng ⇒ `fx`; `fee_downgrade` chỉ khi đủ ba điều kiện spec §7.2, interchange tính từ `expected_interchange_exact` của `money_event`; `reserve_adjustment` là `not_applicable`, không sinh `missing_internal`; Heron capture 00:00–06:59 VN `matched` đúng hạn; ca hai lần liền có tên cho `recon_internal`, `recon_file_line`; incremental = full-refresh.
- [ ] Kiểm: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_recon.py -q` ⇒ passed.

### Task 13: `core.bank_statement_line` và `core.recon_bank_batch`

**Files:** `models/core/bank_statement_line.sql`, `recon_bank_batch.sql` (mới, `table`), `recon_status_history.sql` (`subject = bank_batch`), `schema.yml`; test `tests/integration/test_dbt_bank_recon.py` (mới).

- [ ] Test: `batch_ref` tách đúng theo counterparty; `+` ⇒ nhiều ref ⇒ `merged`; trừ phí ⇒ `amount_diff` −11.000; không về ⇒ `pending` rồi `missing_in_bank`; `unreadable` khớp duy nhất theo số tiền ⇒ `matched_by_amount`, không duy nhất ⇒ `unidentified`; lịch sử chỉ ghi khi trạng thái đổi; chạy hai lần không đổi.
- [ ] Kiểm: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_dbt_bank_recon.py -q` ⇒ passed.

### Task 14: Hợp đồng, độ tươi, alert

**Files:** `landing/contracts.py` (hoặc mở rộng bảng điều phối: regex tên, header, nhịp giao, SLA), `checks.py` (check độ tươi theo nguồn thay `ibis_file_fresh` và check fraud report của Lát A: Lát B sở hữu phần độ tươi), `metrics.py`, `maintenance.py` (layer `landing`: `optimize` theo `ingested_at` 2 ngày gần nhất, `expire_snapshots`, không xoá dữ liệu), `infra/monitoring/prometheus/alerts.yml`, `alerts.test.yml` (rules `TohakuLandingStale`, `TohakuLandingSchemaMismatch`, `TohakuBankBatchMissing`); test `tests/unit/test_checks_sql.py`, `test_metrics.py`, `test_maintenance*.py` (`test_optimize_sql_landing_tables`).

- [ ] Test: với `now` giả lập, nguồn quá SLA theo lịch ⇒ ERROR, trong SLA ⇒ pass (mọi nguồn: ibis, kestrel, heron, bank_statement, fraud_reports, reference); metric có nhãn `source`; SQL `optimize` của layer `landing` lọc `ingested_at`, không có `DELETE`; promtool test cho mỗi rule.
- [ ] Kiểm: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit -k "checks_sql or metrics or maintenance" -q` ⇒ passed; promtool như job `alert-rules` của `cdc.yml`:
  `docker run --rm --entrypoint promtool -v "$PWD/infra/monitoring/prometheus:/rules:ro" prom/prometheus:v3.5.0 test rules /rules/alerts.test.yml` ⇒ SUCCESS.

### Task 15: Test toàn tuyến, đo, cập nhật trạng thái

**Files:** `tests/integration/test_settlement_three_connectors_e2e.py` (mới), `.github/workflows/lake-integration.yml`, `docs/STATUS.md`, `README.md`, `pipelines/README.md`.

- [ ] Hiện thực spec §10 mục 2: cửa sổ 2026-01-01 → 2026-06-30; mọi khẳng định A10, ký quỹ, cut-off UTC, attempt bị lùi, `region_type`, sao kê khớp `bank_breaks.csv` và `bank_expected.csv` tuyệt đối, incremental = full-refresh.
- [ ] Đo một run `recon_dbt` trên dữ liệu đủ ba connector; nếu quy đổi 12 tháng > 10 phút ⇒ mở việc chuyển `settlement_line` sang incremental (Lát A §5.1), ghi vào `docs/STATUS.md`.
- [ ] Kiểm: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_settlement_three_connectors_e2e.py -q` ⇒ passed; recall, báo nhầm, số khớp sao kê in ra và ghi vào `docs/STATUS.md` kèm ngày.
- [ ] `scripts/check-gates.sh` xanh; bàn giao theo `AGENTS.md`.
