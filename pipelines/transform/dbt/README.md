# dbt: `events` và `core.stg_<bảng>`

Project dbt biến `raw.<bảng>` (sink Iceberg ghi, lồng nhau, kiểu thô của Avro) thành hai lớp: `events.<bảng>` (mỗi event một dòng, kiểu đúng nghĩa, còn bản trùng kỹ thuật, ghi vĩnh viễn) và `core.stg_<bảng>` (view khử trùng `(pk, source_lsn)`). Thiết kế ở `docs/superpowers/specs/2026-11-07-bronze-raw-redesign-design.md` §4 và §5 (thay phần dbt của spec `2026-11-06`). dbt không có virtualenv riêng: `dbt-core` và `dbt-trino` là dependency của project Dagster (`pipelines/orchestration/dagster/`).

**Phụ thuộc:** Trino (profile `lake`) đọc/ghi catalog `iceberg` qua Lakekeeper. **Đầu vào:** `raw.<bảng>` (sink Iceberg ghi). **Đầu ra:** `events.<bảng>`, `core.stg_<bảng>` và kết quả data test. Lịch chạy do Dagster lo (`pipelines/orchestration/dagster/README.md`).

## Chạy

```bash
cp pipelines/transform/dbt/profiles.yml.example "$HOME/.dbt/profiles.yml"   # hoặc đặt DBT_PROFILES_DIR
uv run --project pipelines/orchestration/dagster dbt build \
  --project-dir pipelines/transform/dbt --select "events core"
# dựng lại events từ raw (raw giữ mọi event nên an toàn):
uv run --project pipelines/orchestration/dagster dbt run \
  --project-dir pipelines/transform/dbt --select events --full-refresh
```

Profile mẫu trỏ `127.0.0.1:${TOHAKU_TRINO_PORT:-18080}`, catalog `iceberg`, schema mặc định `events`, không xác thực. Khi chạy trong Dagster, profile thật do project Dagster cấp qua `DBT_PROFILES_DIR`.

| Biến | Tác dụng |
|---|---|
| `--vars '{schema_prefix: test_<run>_}'` | Thêm tiền tố vào cả nguồn `raw` lẫn schema đích (`test_<run>_raw`, `_events`, `_core`); test tích hợp dùng một bộ namespace cho mỗi lần chạy. Không đặt: dùng tên production `raw`, `events`, `core`. |

## Cách hoạt động

- **Type map là nguồn duy nhất cho kiểu cột.** `type_maps/<bảng>.yml` do `pipelines/orchestration/dagster/scripts/gen-type-map.py <Value.avsc>` sinh từ schema Avro (`uv run --project pipelines/orchestration/dagster python pipelines/orchestration/dagster/scripts/gen-type-map.py pipelines/orchestration/dagster/tests/fixtures/avro/payment_attempt.Value.avsc --policy pipelines/ingestion/debezium/connectors/column-policy.yaml --handling pipelines/transform/dbt/type_maps/column_handling.yml > pipelines/transform/dbt/type_maps/payment_attempt.yml`), commit vào repo, không sửa tay; test đơn vị so file đã commit với đầu ra của script. File là property file của dbt: khai báo `raw.<bảng>` như một source với `meta.type_map = [{name, raw_type, target_type, cast}]`. Macro `cdc_type_map()` đọc nó qua `graph.sources` lúc compile. Source, không phải model, mang type map vì dbt chỉ cho một mục property cho mỗi model và mục đó chứa test. **Chỉ cột có `cast` mới được ép kiểu**: `target_type` không có `cast` chỉ là tài liệu.
- **Bảng nguồn và khoá chính khai báo một lần** trong `type_maps/column_handling.yml` (`<bảng>: {primary_key: [...]}`). `gen-type-map.py` chép nó vào `meta.primary_key` (từ chối khi thiếu hoặc có cột không nằm trong type map). Model `core.stg_<bảng>` lấy khoá qua macro `cdc_primary_key('raw', '<bảng>')`; phía Dagster, `tohaku_lake.sources.SOURCE_TABLES` đọc cùng meta đó cho check, metric, bảo trì và hợp đồng schema. Unit test (`test_sources.py`) so khoá với Key schema của Debezium và so danh sách bảng với template sink và `table.include.list` của Debezium. Thêm bảng: khai báo trong `column_handling.yml`, sinh type map, thêm model `events/<bảng>.sql` và `core/stg_<bảng>.sql`, thêm bảng vào sink và Debezium (test đỏ cho tới khi đủ).
- **Cột TOAST và cột bỏ qua** (`type_maps/column_handling.yml`, viết tay, spec 6.2): `{<bảng>: {ignored_columns: [{name, reason}], toast: {<cột>: fail}}}`. Cột có kiểu nguồn dễ bị TOAST theo `pg_type` trong column policy (`TEXT`, `JSON`, `JSONB`, `BYTEA`, mảng, `VARCHAR` không độ dài) bắt buộc khai báo trong `toast:`, nếu không `gen-type-map.py` từ chối (exit 1). Giá trị duy nhất hỗ trợ là `fail`, chỉ cho cột string: mỗi mục type map có `toast: fail | null` và `cdc_flatten` bọc giá trị thô bằng `IF(<raw> = '__debezium_unavailable_value', CAST(fail('<bảng>.<cột>: unavailable TOAST value') AS varchar), <raw>)` trước khi cast, nên placeholder làm fail run với tên cột thay vì vào `events`. Cột trong `ignored_columns` không vào `type_map`, được chép vào `meta.ignored_columns`. Cách xử lý thật (mang giá trị từ phiên bản trước) làm khi có cột đầu tiên cần, ở lát silver.
- **Quy tắc kiểu:** `MicroTimestamp` (long) → `timestamp(6)`; `ZonedTimestamp` (string) → `timestamp(6) with time zone`; `Date` (int) → `date`; `MicroTime` (long) → `time(6)`; decimal giữ `decimal(38,s)`; còn lại giữ nguyên. Timestamp luôn đặt về UTC (`at_timezone(..., 'UTC')`) trước khi bỏ múi giờ, nên kết quả không phụ thuộc time zone của session Trino.
- **`cdc_flatten(raw_relation, type_map, from_sql=none, snapshot_columns=none)`** (`macros/cdc_flatten.sql`): với `op = 'd'` lấy cột từ `before`, còn lại từ `after`; thêm `op`, `is_deleted`, `source_lsn`, `source_ts` (`timestamp(6)` UTC), `source_txid`, `source_snapshot`, `kafka_offset`, `kafka_ts`, `raw_snapshot_id`, `raw_committed_at`, `events_loaded_at`. **Không khử trùng.** Cột mới ở nguồn đến `after` ngay nhưng chỉ vào struct `before` khi có event mang `before` khác null, nên cột chưa có trong `before` đọc `NULL` cho dòng delete thay vì lỗi `INVALID_COLUMN_REFERENCE` (`cdc_before_fields` đọc danh sách field từ `SHOW COLUMNS`).
- **Nạp theo snapshot của `raw`** (`macros/events_load.sql`, cách D của spec §4.2; `materialized='incremental'`, `incremental_strategy='append'`):
  - Lần đầu, `--full-refresh` hoặc `events` còn rỗng: đọc cả `raw`, mọi dòng mang snapshot mới nhất của `raw` (`raw_snapshot_id`, `raw_committed_at`).
  - Lần sau: mốc là `raw_snapshot_id` của dòng có `raw_committed_at` lớn nhất trong `events`; đọc `table_changes` của `raw` từ mốc đến snapshot mới nhất. Mốc nằm ngay trong `events`, ghi nguyên tử cùng dữ liệu, và theo thứ tự commit của sink chứ không theo giá trị cột, nên record commit muộn (`kafka_ts` cũ) vẫn được nạp ở lần chạy sau.
  - Không có snapshot mới: thêm 0 dòng. Snapshot mốc đã bị expire: lỗi biên dịch có câu `run: dbt run --full-refresh` (check `events_watermark_valid` của Dagster đỏ trước đó).
  - `table_changes` không đọc được snapshot có delete file: `raw` không bao giờ được `DELETE` (check `raw_has_no_delete_files`).
- **`core.stg_<bảng>`** (`macros/cdc_dedup.sql`, view): `row_number() OVER (PARTITION BY pk kép, source_lsn ORDER BY kafka_ts, kafka_offset) = 1`. Khóa là cặp cột (`payment_id, merchant_id` và `attempt_id, merchant_id`): mọi dòng snapshot dùng chung một `source.lsn`, nên khóa một cột sẽ làm mất dòng cùng id khác merchant. View đọc danh sách cột của `events` lúc chạy (`adapter.get_columns_in_relation`), nên `dbt compile` trên stack chưa có `events` sẽ báo lỗi. Có thành bảng hay không do spike S3 quyết (spec §8).
- **Partition:** `day(source_ts)`, đặt qua `properties.partitioning` (dbt-trino không có config `partitioned_by` cho Iceberg). Thuộc tính khác: Parquet, zstd, file đích 256 MB. Hết hạn snapshot 7 ngày do job `maintenance` của Dagster đảm nhiệm, không phải dbt: Trino 484 từ chối khoá `history.expire.max-snapshot-age-ms` trong `extra_properties`. Cố ý không dùng `post_hook`: nó thêm một commit catalog mỗi lần chạy và gắn bảo trì vào nạp dữ liệu.
- **Đổi schema** (`on_schema_change: append_new_columns`): cột mới ở nguồn (sink tự thêm vào `raw`, sinh lại type map) được `ALTER TABLE ... ADD COLUMN` vào `events.<bảng>`, dòng cũ đọc `NULL`. Cột bị bỏ khỏi type map vẫn nằm trong bảng (dòng mới `NULL`), không bao giờ bị xoá.

## Mart phí (`marts`)

Bốn bảng mart phí `marts.fee_cost`, `marts.fee_revenue`, `marts.fee_margin_daily` và `marts.fee_variance` (tag `fee`, không phải `recon`) được tính lại toàn bộ mỗi lần chạy theo `as_of` và watermark CDC (`source_lsn_max`, `captures_lsn_max`) của recon trong `core.recon_run_input`. Dagster chạy chúng sau `recon_dbt` trong `recon_fee_dbt_job`. Quy ước tính ở `docs/06-fee-margin-rules.md`.

- **Hạt và phạm vi dùng chung (`fee_cost` & `fee_revenue`):** một dòng cho mỗi giao dịch capture hợp lệ (khoá `(connector, connector_transaction_id)`, đồng bộ 1-1 kiểm tra bởi `assert_fee_revenue_cost_key_parity`): `automatic`/`manual` lấy phiên bản `charged` đầu tiên của `stg_payment_attempt` (hạt attempt); `manual_multiple` lấy từng capture `charged` trong `stg_captures` với `external_ref = connector_capture_id`, `parent_ref = connector_transaction_id` (hạt capture, khớp `core.money_event`). Loại bản ghi xoá mềm, tài khoản `test_mode = true`, và merchant `is_test = true` (SCD2 theo ngày VN). Suy ra `region_type` từ `payment_method_data` (`'VN'` → `'DOMESTIC'`, khác → `'INTERNATIONAL'`, `NULL` → `NULL`, theo `decisions/014`).
- `fee_cost`: đối chiếu `connector_cost` theo độ đặc hiệu (`region_type`, `card_funding`, cộng `fx_fee_pct`) cho mọi connector có biểu phí (`ibis`, `kestrel`, `heron`). `expected_cost_minor` (tiền tệ giao dịch) dùng macro `fee_minor()` làm tròn half-up từng dòng; `expected_cost_file_ccy_minor` quy đổi `expected_fee_exact` sang `file_cost_currency` bằng `file_fx_rate` của dòng đầu tiên trong `settlement_line`; `cost_minor` lấy `file_cost_minor` khi có file (`cost_currency = file_cost_currency`), ngược lại lấy `expected_cost_minor` (`cost_currency = currency`). `cost_status`: `actual`, `estimated_pending`, `estimated_missing_in_file`, `estimated_missing_tariff`, `no_cost_source` (connector chưa có biểu phí trong `connector_cost`).
- `fee_revenue` (KPI-FEE-01): ghép `core.merchant_pricing` (`pricing_model = 'BLENDED'`, cùng `currency`, `region_type`, SCD2 theo ngày VN, `card_funding` NULL làm wildcard theo độ đặc hiệu, tuyệt đối không dùng `IS NOT DISTINCT FROM`). `pricing_status`: `non_card`, `missing_region`, `missing_tariff`, `matched`. Giữ `mdr_fee_decimal`, `fx_surcharge_decimal` (chỉ tính khi `currency <> 'VND'`), và `revenue_decimal = mdr_fee_decimal + fx_surcharge_decimal` ở dạng `decimal(38, 6)` chưa làm tròn bằng macro `fee_decimal()`.
- `fee_margin_daily` (KPI-FEE-03): tổng hợp theo `(event_date_vn, merchant_id, connector, card_network, currency)`. Cộng dồn `revenue_decimal` trước rồi làm tròn half-up **một lần** cho mỗi dòng ngày (`revenue_orig_minor`). Biên tiền gốc (`margin_orig_minor = covered_revenue_orig_minor - cost_orig`) chỉ điền khi mọi dòng có chi phí cùng tiền tệ với giao dịch (`NULL` với Kestrel USD đã settled do file tính phí bằng `VND`, tránh cộng lẫn USD cent và VND đồng). Quy đổi sang `VND` dùng `LEFT JOIN` theo tập hợp vào `core.fx_rate` với fallback tối đa 7 ngày (`fx_status`: `ok`, `fallback`, `stale`; khi `stale` mọi cột `*_vnd` và `margin_pct_*` để `NULL`). `cost_vnd` và `covered_cost_vnd` quy đổi theo từng nhóm con `(cost_currency, cost_fx_date)` (`settlement_date` khi `actual`, `event_date_vn` khi ước tính), làm tròn half-up mỗi nhóm con rồi cộng tổng. Trả thêm `margin_pct_of_costed_gmv`, `margin_pct_of_total_gmv` và `margin_coverage_pct`.
- `fee_variance`: các giao dịch `actual` có `|file_cost_minor - expected_cost_file_ccy_minor|` vượt `fee_variance_threshold_minor` (mặc định 1 minor unit), so sánh trong `fee_currency`. `variance_minor = file_cost_minor - expected_cost_file_ccy_minor` (dương = file thu cao hơn kỳ vọng). `variance_reason`: `downgrade` (`recon_internal.diff_type = 'fee_downgrade'`), `double_fee` (`diff_type` không thuộc `amount`/`both` và `file_cost_minor = 2 * expected_cost_file_ccy_minor > 0`), hoặc `other`. Dòng `diff_type = 'both'` có `gross_mismatch = true` và `include_in_total = false`.
- **Kiểm tra bảo vệ (`tests/` & `schema.yml`):** `assert_fee_pricing_blended_only` (từ chối `pricing_model <> 'BLENDED'`), `assert_no_refund_mdr_returned` (từ chối `refund_mdr_returned = true` theo A6), `assert_fee_revenue_pricing_unique_match`, `assert_fee_revenue_cost_key_parity`, cùng kiểm tra `unique` / `relationships` bật khi `ci_guards: true` và `not_null` có điều kiện (`where`) trên `fee_revenue` và `fee_margin_daily`.
- **Giới hạn đã biết:** chỉ hỗ trợ `pricing_model = 'BLENDED'` và `refund_mdr_returned = false`; chưa tính phí refund/chargeback và chưa tách riêng `partial_charged`; `fee_variance` làm việc trên hạt `recon_internal` (dòng file trùng xử lý ở S6/S11 `recon_file_line`); tính lại toàn bộ mỗi lần chạy (xem số đo tải ở `docs/superpowers/specs/2026-12-08-fee-margin-design.md` §7.1); nghiệm thu CDC nguồn thật cho S2 (`card_issuing_country`) vẫn đang `BLOCKED`.

## Giới hạn đã biết

- `table_changes` là phụ thuộc vào Trino: bản 467 đổi tên tham số, bản 469 sửa kết quả thiếu. Ghim Trino 484; đổi phiên bản phải chạy lại IC-18 đến IC-20 trước.
- Chưa thử với nhiều task sink, nhiều partition Kafka và dữ liệu lớn (spec §8, §12).
- Nhiều bản copy project dùng chung một `--target-path` cần `--no-partial-parse` (test IC-16 và IC-21 làm vậy), nếu không dbt dùng lại manifest của bản kia.
- Không dùng `seeds/` (thư mục giữ chỗ).

## Test

- Đơn vị (không cần stack): `tests/unit/test_type_map.py`, `tests/unit/test_cdc_flatten_render.py`, `tests/unit/test_cdc_dedup_render.py` trong project Dagster.
- `dbt parse` không mở kết nối tới Trino, nên chạy được offline với profile mẫu (CI `.github/workflows/lake.yml` làm vậy, đặt `TOHAKU_TRINO_PORT=1` để mọi lần thử kết nối đều lỗi):

```bash
mkdir -p /tmp/dbt-profiles && cp pipelines/transform/dbt/profiles.yml.example /tmp/dbt-profiles/profiles.yml
TOHAKU_TRINO_PORT=1 uv run --project pipelines/orchestration/dagster dbt parse \
  --project-dir pipelines/transform/dbt --profiles-dir /tmp/dbt-profiles --no-partial-parse
```

- Tích hợp (cần stack profile `lake`): `tests/integration/test_dbt_events.py`: IC-04, IC-06, IC-08, IC-10, IC-16, IC-18 đến IC-21. Mỗi lần chạy dùng ba namespace `test_<run_id>_raw|_events|_core` và connector sink riêng, dọn khi xong.

## Check hợp đồng schema đỏ

Check `raw_schema_matches_type_map` (asset check của `events/<bảng>`, chạy trong `lake_checks_job`) và bước đầu của `lake_dbt` (`schema_contract.assert_contract`) so type map với nguồn thật: struct `after` của `raw.<bảng>` (đọc bằng `SHOW COLUMNS`), schema Avro mới nhất của subject `<topic>.Value` trên registry, và các cột của `events.<bảng>`. Struct `before` không bao giờ được so, vì sink chỉ thêm field vào `before` khi có event mang `before` khác null.

- **ERROR** (chặn dbt: run `lake_dbt` fail với `SchemaContractError`, không nạp gì vào `events`): cột trong type map mất ở nguồn, đổi kiểu ở `raw` so với `raw_type` của type map, hoặc cột `events` khác `target_type`. Sau 30 phút `LakeDbtStale` bắn mức critical, đó là chủ đích.
- **WARN** (không chặn): cột mới ở `raw` chưa có trong type map và chưa nằm trong `ignored_columns`. Cột mới mặc định không vào `events`, đó là hành vi đúng cho PII.

Gỡ:

1. Xem metadata `findings` của check (hoặc log lỗi của run `lake_dbt`): bảng, cột và lý do.
2. Sửa nguồn sự thật cho đúng: `.avsc` trong `tests/fixtures/avro/`, `column-policy.yaml` của Debezium, `type_maps/column_handling.yml` (cột TOAST, `ignored_columns`).
3. Sinh lại type map bằng `gen-type-map.py` (lệnh ở trên), kiểm tra bằng test đơn vị và `dbt parse`.
4. Mở PR và deploy.

Không có cờ bỏ qua check: cách gỡ duy nhất là sửa type map qua PR.

## Đổi khoá đối soát

Lát A (spec `docs/superpowers/specs/2026-12-10-money-event-recon-ibis-fraud-design.md` §6, quyết định `docs/decisions/011`) đổi khoá đối soát từ `(connector, connector_transaction_id)` sang `(connector, event_type, external_ref)`, thay `core.recon_capture_event` bằng `core.money_event` và thêm watermark CDC theo bảng vào `core.recon_run`. Trước go-live không ánh xạ `subject_key` cũ sang mới: bảng cũ được giữ chỉ để đọc rồi dựng lại.

Các bước trên một môi trường đã có dữ liệu (thay `<p>` bằng `schema_prefix`, rỗng ở production):

1. Dừng `recon_automation_sensor` và `recon_dbt_daily` (Dagster UI), chờ run `recon_dbt` đang chạy kết thúc.
2. Đổi tên bảng cũ sang `_v1` (Trino):

   ```sql
   ALTER TABLE iceberg.<p>core.recon_capture_event RENAME TO iceberg.<p>core.recon_capture_event_v1;
   ALTER TABLE iceberg.<p>core.recon_internal RENAME TO iceberg.<p>core.recon_internal_v1;
   ALTER TABLE iceberg.<p>core.recon_file_line RENAME TO iceberg.<p>core.recon_file_line_v1;
   ALTER TABLE iceberg.<p>core.recon_status_history RENAME TO iceberg.<p>core.recon_status_history_v1;
   ALTER TABLE iceberg.<p>core.recon_run RENAME TO iceberg.<p>core.recon_run_v1;
   ```

   `recon_run` cũng đổi tên: watermark cũ thuộc khoá cũ, run đầu tiên của bảng mới phải là run đầy đủ (không có `as_of_prev`). Lakekeeper không chuyển thư mục khi đổi tên, nên dữ liệu `_v1` vẫn nằm ở đường dẫn cũ; xoá các bảng `_v1` sau khi bằng chứng Lát A đã ghi vào `docs/STATUS.md`.
3. Dựng lại bằng chuỗi `as_of` tăng theo tháng từ đầu cửa sổ dữ liệu (mỗi run nhỏ, tránh `Exit 137` của Trino 2–3 GB ghi ở S6):

   ```bash
   for as_of in 2026-01-31 2026-02-28 2026-03-31 ...; do
     dbt build --select tag:recon --vars "{\"as_of\": \"$as_of\"}" || break
   done
   ```

   Run đầu tạo `core.recon_run` mới với đủ cột watermark (`captures_lsn_max`, `refund_lsn_max`, `dispute_lsn_max` và `_prev`). Trên một `recon_run` đã có từ trước mà không đổi tên, `on_schema_change='append_new_columns'` thêm các cột này ở run kế tiếp; dòng cũ có NULL, nghĩa là run sau đó tính lại toàn bộ sự kiện của ba bảng này một lần (an toàn, chỉ tốn thời gian).
4. So với một lần dựng đầy đủ vào schema riêng (job `recon_verify_job` làm đúng việc này, hoặc tay):

   ```bash
   dbt build --select tag:recon --full-refresh \
     --vars '{"as_of": "<as_of cuối>", "recon_schema": "<p>core_verify"}'
   ```

   So `money_event`, `recon_internal`, `recon_file_line` theo cột của `COMPARE_COLUMNS` (`pipelines/orchestration/dagster/src/tohaku_lake/recon_verify.py`): kỳ vọng 0 dòng khác. Xoá `core_verify` sau khi so.
5. Bật lại sensor và lịch. `docs/STATUS.md`: S6 về `UNVERIFIED` tới khi Lát A có bằng chứng mới.

Sau go-live, đổi khoá không được bỏ lịch sử: phải ánh xạ `subject_key` cũ sang mới trong `recon_status_history` (luật ghi ở `docs/decisions/011`).
