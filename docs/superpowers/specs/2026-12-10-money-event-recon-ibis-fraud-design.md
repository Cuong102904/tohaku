# Lát A: sổ sự kiện tiền, đối soát đa sự kiện, Ibis đầy đủ, fraud report — thiết kế

- Ngày: 2026-12-10
- Trạng thái: bản nháp, chờ duyệt
- Tài liệu nền: `docs/02` §6–8 (KPI-RECON, FEE, DISP), `docs/03` §3.2–3.4, §4.3, `docs/05` §5–7, §9 (D3), §10, §13.3, §14, §16; `docs/decisions/009`, `010`.
- Phương án và lịch sử review chéo 3 vòng: `docs/research/2026-12-10-input-flows-completion-options.md` (quyết định cuối P7, mục 6).
- Spec đi cặp: `2026-12-10-kestrel-heron-bank-statement-design.md` (Lát B). Lát A **không** phụ thuộc Lát B; Lát B dựa trên hợp đồng của Lát A.
- Phụ thuộc lát đang `UNVERIFIED` (`docs/STATUS.md`): S1 (simulator), S4 (raw/events/core), S6 (đối soát Ibis capture), S8 (nguồn 3). Task 0 của plan chạy lại test của S6 để có mốc xanh trước khi đổi gì.

Ký hiệu: **[chốt]** đã quyết qua review; **[phán đoán]** người viết spec tự quyết, builder được đổi nếu ghi lý do vào "Findings khi xây"; **GIẢ ĐỊNH:** chưa có nguồn, nằm trong danh sách cần xác minh (§11).

## 1. Mục đích

Đưa nốt các đầu vào còn thiếu **không cần format connector mới** vào ETL tới lớp `core`, và đổi đối soát từ "chỉ capture" sang "mọi sự kiện tiền", để Lát B chỉ còn việc thêm format.

**Mục tiêu**

1. Simulator ghi **sổ sự kiện tiền** (money event ledger) từ chính luồng sự kiện của engine; `tohaku-sim settle` sinh file và đáp án từ sổ này, **không đọc OLTP** (`05` §13.3).
2. Chốt **hợp đồng v2** của `core.settlement_line` và của file tham chiếu `connector_cost`, đủ cột cho cả Kestrel và Heron, để Lát B không đổi schema.
3. `core.money_event`: mọi sự kiện tiền nội bộ (capture, refund thành công, chargeback, phí chargeback, hoàn chargeback) lấy từ **lịch sử** CDC theo "lần đầu đạt trạng thái".
4. Đối soát theo khoá `(connector, event_type, external_ref)` (`02` §6.1), thay `recon_capture_event`.
5. File Ibis đủ loại dòng của `05` §7.1, câu chuyện D3 (`05` §9), payout theo tiền tệ.
6. Fraud report (`05` §7.4) đi trọn đường: sinh → landing → `raw.fraud_report_line` → `core.fraud_report`, với "fraud ground truth tối thiểu" (§3.5).
7. Bảng điều phối landing theo thư mục, để thêm nguồn file là thêm một dòng cấu hình và một parser.

**Không phải mục tiêu**

- Lỗi chất lượng OLTP cài sẵn khác (`05` §10.3, đáp án `dq_planted`): nguồn OLTP đã vào lake đủ 13 bảng (S7); bộ cài lỗi DQ và phép kiểm DQ là lát chất lượng dữ liệu riêng, không phải đầu vào mới. Lát B kiểm riêng "status regression" vì nó ảnh hưởng đối soát.
- Kestrel, Heron, sao kê ngân hàng, thuộc tính thẻ `region_type` (Lát B).
- Data mart, KPI tổng hợp, tỷ lệ kiểu VAMP, ngưỡng DISP-02, chi phí ước tính của FEE-02.
- Bộ sinh gian lận DS đầy đủ (`05` §11.2, D7, D8): ngoài phạm vi; hợp đồng file fraud report giữ nguyên khi nó thay cách chọn tập gian lận.
- Đổi định dạng mã phía connector trong OLTP **[chốt]**: `connector_refund_id = {txn}_r…`, `connector_capture_id = {txn}_c{n}`, `connector_dispute_id = cdsp_…` (`behavior/post_capture.py:136,203`, `behavior/lifecycle.py:431`) đã duy nhất; đổi chúng buộc sinh lại OLTP và làm mất bằng chứng S1, S7.

**Điều làm thiết kế này thất bại dù chạy được**: đáp án và pipeline cùng dẫn xuất từ OLTP nên "khớp nhau sai"; một refund một phần hoặc một capture nhiều lần thành cặp `missing_in_file` + `missing_internal` mà A10 vẫn xanh; sự kiện nội bộ lấy theo trạng thái hiện tại nên attempt bị lùi trạng thái (`05` §4.7, §10.3) thành `missing_in_file` giả.

## 2. Nguyên nhân gốc

- `settle/plan.py:17-25` đọc `payment_attempt` có `status = 'charged'` **hiện tại** và lấy `modified_at` hiện tại làm giờ capture. Đây là nguyên nhân của cả ba lỗi tiềm ẩn: đáp án không độc lập (`05` §13.3), bỏ sót attempt bị lùi trạng thái, lệch giờ với attempt bị sửa sau capture. Sửa gốc: sinh từ sự kiện của engine, không sửa câu SQL.
- `recon_capture_event` (khoá `(connector, connector_transaction_id)`) và `recon_file_line` (xếp hạng `duplicate` trên `(connector, external_ref)`, `recon_file_line.sql:26,46`) đúng với một loại sự kiện. Thêm loại sự kiện thứ hai mà giữ khoá cũ thì chargeback, phí chargeback và hoàn chargeback (cùng `connector_dispute_id`) bị coi là trùng. Sửa gốc: khoá theo `event_type` như `02` §6.1.
- `recon_affected_keys.sql:65` đọc `element_at(fields, 1)` trực tiếp từ `raw.ibis_stl_line`: tập khoá bị ảnh hưởng gắn với vị trí cột của một format. Sửa gốc: lấy khoá từ một model staging chung (§5.4).

## 3. Phần A: simulator

### 3.1 Sổ sự kiện tiền **[chốt]**

Ghi qua callback `on_event` của `run_backfill` (`engine.py:143-168`): callback thấy **mọi** sự kiện trong cửa sổ, kể cả phần trước `write_from` khi resume (docstring `engine.py:156-157`), nên sổ dựng lại được trọn vẹn sau resume.

Một bộ ghi (`ledger/money_events.py`, **[phán đoán]** tên) giữ trạng thái tối thiểu trong bộ nhớ (map `attempt → connector_transaction_id, card, merchant`, map `dispute_id → connector_dispute_id, amount, reason`), và phát **một dòng** khi một thực thể **lần đầu** đạt trạng thái:

| `event_type` | Điều kiện trên luồng sự kiện | `external_ref` | `parent_ref` | `amount_minor` (dấu theo phía PSP) |
|---|---|---|---|---|
| `settled` | `payment_attempt` lần đầu `status = charged` **và** `capture_method <> 'manual_multiple'`; hoặc `captures` lần đầu `status = charged` (chỉ có với `manual_multiple`) | `connector_transaction_id`; với `captures` là `connector_capture_id` | `connector_transaction_id` | `+amount` của attempt hoặc của dòng capture |
| `refund` | `refund` lần đầu `refund_status = success` | `connector_refund_id` | `connector_transaction_id` của attempt gốc | `−refund_amount` |
| `chargeback` | `dispute` lần đầu `dispute_stage = dispute` | `connector_dispute_id` | như trên | `−dispute_amount` |
| `chargeback_fee` | cùng thời điểm với `chargeback` | `connector_dispute_id` | như trên | `0` (phí ở cột phí, §3.3) |
| `chargeback_reversal` | `dispute` lần đầu `dispute_status = dispute_won` | `connector_dispute_id` | như trên | `+dispute_amount` |
| `dispute_opened` (không phải sự kiện tiền) | `dispute` insert (cả `pre_dispute`) | `connector_dispute_id` | như trên | `0`; kèm `is_fraud_reason` |

`dispute_opened` chỉ để bộ sinh fraud report biết ngày mở và cờ lý do gian lận (§3.5); không đi vào file settlement và không đi vào đối soát.

**Luật chọn cấp capture** **[chốt sau plan-critic]**: quyết định từ chính dòng attempt qua `capture_method`, ghi lúc insert (`lifecycle.py:304`) và đã có ở lake (`type_maps/payment_attempt.yml:83`); dòng `captures` chỉ được tạo khi `manual_multiple` (`lifecycle.py:407`). Nhờ vậy không phụ thuộc thứ tự CDC giữa hai bảng và khoá sự kiện không bao giờ phải rút lại. Bộ ghi kiểm bất biến "`manual_multiple` ⇒ có `captures` trước khi attempt `charged`" và dừng (exception) nếu bị vi phạm; phía lake có dbt test `WARN` cho attempt `manual_multiple` đã `charged` mà không có `captures`.

**Loại tài khoản sandbox** **[chốt sau plan-critic]**: sự kiện của attempt đi qua `merchant_connector_account` có `test_mode = true` (ví dụ `mca_sandbox_ibis_01`, `simulator/config/default.yaml:54`) không vào sổ, không vào file. Bộ ghi biết `merchant_connector_id` từ lúc insert attempt. Đây là cùng luật đang có ở `settle/plan.py:23` và `recon_capture_event.sql:76-85`; `money_event` giữ phép join `test_mode`.

Cột của sổ: `schema_version`, `event_type`, `connector`, `external_ref`, `parent_ref`, `payment_id`, `attempt_id`, `merchant_id`, `card_network`, `card_funding` (`payment_method_type`), `issuer_country` (chỉ đáp án và simulator dùng; không đi vào lake), `amount_minor`, `currency`, `event_at_utc`, `authorized_at_utc` (cho Kestrel `fee_downgrade` ở Lát B), `is_fraud_reason`.

**Bố cục đáp án** **[chốt sau review chéo, dùng chung với Lát B]**: `answers/money_events/` (sổ), `answers/settle/<connector>/` (`recon_breaks.csv`, `file_events.csv`, `settlement_expected.csv.gz`, `scenarios.csv` của connector), `answers/fraud/` (`fraud_labels.csv`, `fraud_reports_expected.csv`, `file_events.csv`), `answers/duplicate_charges.csv`. Mỗi thư mục ghi vào thư mục tạm rồi `os.replace`; `settle --truncate` chỉ xoá thư mục của connector được chọn và không đụng `landing/reference/` (`cli.py:244-245` hiện xoá cả thư mục này của S8). `duplicate_charges.csv` (`05` §14) ghi từ cặp double charge mà engine đã biết (`lifecycle.py:499-511`), để test khẳng định double charge không bị báo lệch (`05` §10.1).

Lưu sổ ở `.data/answers/money_events/<yyyy-mm-dd>.csv.gz` theo ngày mà engine báo qua `on_day_done`; mỗi file ghi tạm rồi `os.replace`, `gzip` với `mtime=0` (như `settlement_expected.csv.gz` của S6) nên chạy lại cùng seed ra cùng byte. Thư mục này là **đáp án**: pipeline không bao giờ đọc (`05` §14).

Lệnh mới `tohaku-sim money-log` **[chốt]**: chạy lại engine với `_NoopSink` (`engine.py:109`) cùng seed và cấu hình, kiểm `run_identity.json` khớp (`writers/answers.py:83-97`), chỉ ghi sổ. Dùng cho `.data` đã sinh trước lát này mà không phải backfill lại OLTP.

Khối lượng: khoảng 1,1 triệu dòng mỗi năm (`05` §16: capture ≈ attempt `charged` + 50 nghìn `captures`, 30 nghìn refund, 4–5 nghìn dispute). GIẢ ĐỊNH: vài chục MB nén; đo ở plan Task 2.

### 3.2 `schema_version` và kiểm fail-fast

`run_info.csv` (`05` §14) và mỗi file đáp án của `settle` thêm cột `schema_version` (lát này: `2`). Test đọc đáp án dừng với thông báo rõ nếu phiên bản khác phiên bản test mong đợi. Lý do: đổi schema `recon_breaks` (thêm `event_type`, `external_ref`, `parent_ref`) mà test cũ đọc nhầm đáp án mới thì A10 sai im lặng.

### 3.3 `connector_cost` v2 **[chốt]**

Header file tham chiếu `reference/connector_cost/*.csv` (hợp đồng với `landing/reference.py:20`) chốt một lần cho cả ba connector:

`connector, card_scheme, region_type, card_funding, pricing_model, expected_fee_pct, interchange_pct, scheme_fee_pct, markup_pct, expected_fixed_fee_minor, fx_fee_pct, chargeback_fee_minor, currency, settlement_delay_days, new_merchant_delay_days, day_cutoff_tz, effective_from, effective_to, data_origin`

- `pricing_model`: `BLENDED` (Ibis, Heron) hoặc `IC_PLUS_PLUS` (Kestrel). Với `IC_PLUS_PLUS`, `expected_fee_pct = interchange_pct + scheme_fee_pct + markup_pct`; dbt test kiểm đẳng thức này.
- `chargeback_fee_minor`: theo `03` §4.3; VND quy từ 10–15 USD theo tỷ giá hợp đồng cố định như `merchant_pricing` của S8 (spec S8 §"Đơn vị").
- `new_merchant_delay_days` (7) áp trong 90 ngày đầu kể từ `merchant_profile.onboarded_on` (`05` §7.1). Ibis không có merchant mới (spec S6 §3.3) nhưng cột vẫn có giá trị.
- `day_cutoff_tz`: múi giờ connector dùng để tính "ngày giao dịch" (`Asia/Ho_Chi_Minh` cho Ibis, Kestrel; `UTC` cho Heron, `05` §7.1). Đặt ở biểu phí vì đây là điều khoản hợp đồng với acquirer, không phải hằng số code.
- Ibis lát này: thêm `chargeback_fee_minor`, `pricing_model = BLENDED`, `day_cutoff_tz = Asia/Ho_Chi_Minh`; giá trị phí cũ giữ nguyên.

Vì chưa go-live, file v1 cũ trong landing không cần đọc song song: parser chỉ nhận header v2 và từ chối header khác với `reject_reason = schema_mismatch` **[phán đoán]**.

**Tiến hoá schema bảng `raw`** **[chốt sau plan-critic]**: `ensure_tables` hiện chỉ `create_table_if_not_exists` (`store.py:172-180`) và `append_rows` dựng Arrow theo schema **cũ** của bảng (`store.py:201-202`), nên cột mới bị bỏ im lặng. Sửa gốc: `ensure_tables` gọi `table.update_schema().union_by_name(<schema khai báo>)` của PyIceberg (chỉ thêm cột, không xoá, không đổi kiểu; https://py.iceberg.apache.org/api/#schema-evolution) khi bảng đã tồn tại; cột thừa trong dòng ghi mà schema không có thì lỗi (không bỏ im lặng). Test tích hợp: lake có sẵn `raw.ref_connector_cost` v1 → nạp file v2 → cột mới khác NULL. Dòng v1 cũ giữ NULL ở cột mới; `core.connector_cost` chỉ đọc ảnh chụp mới nhất nên không bị ảnh hưởng.

**Luật khớp dòng biểu phí** (dùng chung cho simulator, pipeline, Lát B) **[chốt]**: với một sự kiện có `(connector, card_scheme, region_type, card_funding, currency)` và ngày hiệu lực, chọn dòng có hiệu lực mà mỗi cột `region_type`, `card_funding` hoặc bằng giá trị sự kiện, hoặc NULL (wildcard); ưu tiên dòng khớp nhiều cột cụ thể hơn; nếu còn hơn một dòng thì là lỗi dữ liệu tham chiếu (dbt test ERROR). Luật này thay điều kiện cứng `region_type IS NULL AND card_funding IS NULL` hiện có ở `recon_capture_event.sql`. Ở Lát A, lake chưa có `region_type` (Lát B), nên sự kiện mang `region_type = NULL` và chỉ khớp dòng wildcard; Ibis chỉ có dòng wildcard nên không đổi kết quả.

### 3.4 File Ibis đầy đủ

Bộ mã sự kiện (giả lập, OQ-03-04) mở rộng `EVENT_CODES` (`writers/ibis_stl.py:39`), là một phần hợp đồng, ghi trong `simulator/README.md`:

| Mã | `event_type` | Chiều | `transaction_id` | `paypal_reference_id` | gross | phí |
|---|---|---|---|---|---|---|
| `I0001` | `settled` | `CR` | `external_ref` | rỗng | số capture | theo biểu phí |
| `I0002` | `refund` | `DR` | `connector_refund_id` | `connector_transaction_id` gốc | số refund | `0` |
| `I0003` | `chargeback` | `DR` | `connector_dispute_id` | gốc | `dispute_amount` | `0` |
| `I0004` | `chargeback_fee` | `DR` | `connector_dispute_id` | gốc | `0` | `chargeback_fee_minor` |
| `I0005` | `chargeback_reversal` | `CR` | `connector_dispute_id` | gốc | `dispute_amount` | `0` |
| `I0400` | `payout` | `DR` | rỗng | rỗng | tổng net của batch **theo tiền tệ** | `0` |

- `paypal_reference_id_type = TXN` khi có `paypal_reference_id` (`03` §3.2).
- Ngày quyết toán (`05` §7.1): `settled`, `refund` là ngày sự kiện (VN) + `settlement_delay_days` ngày làm việc; `chargeback`, `chargeback_fee`, `chargeback_reversal` là ngày sự kiện + 1 ngày làm việc. Dồn qua ngày nghỉ theo `business_calendar`.
- **Phí dòng refund = 0, phí gốc không được hoàn** **[phán đoán]** (GIẢ ĐỊNH theo mẫu Stripe không hoàn phí xử lý khi refund; cần xác minh với tài liệu chính thức, §11). Ghi luật vào `docs/decisions/012` và đoạn [bổ sung] của `05` §7.2.
- **Payout một dòng `I0400` cho mỗi tiền tệ có trong batch** **[chốt]**: thay dòng gộp hiện có, sửa cảnh báo `batch_net_equals_payout` `WARN` trên ngày có USD (spec S6, Findings). Footer `SF`/`RF` cộng như cũ.
- **D3** (`05` §9): từ 2026-03-01 tỷ lệ dòng Ibis về muộn hơn hạn tăng đều tới 25% ở tháng 9; dòng trễ nằm trong file của T+5..T+7. Dòng D3 không bị cài lỗi đối soát (`05` §10.1). Đáp án `scenarios.csv` ghi D3 và tập `external_ref` bị trễ.
- **Lỗi cài** (`05` §10.1) rải trên mọi `event_type` theo tỷ trọng sự kiện, trừ `payout`. `recon_breaks.csv` thêm `event_type`, `external_ref`, `parent_ref`; giữ `connector_transaction_id` là `parent_ref` cho tương thích đọc.
- **`unit_x100`** (`05` §10.2): file Ibis ngày 2026-08-07, mọi dòng VND × 100, footer vẫn khớp, bản sửa hôm sau thay trọn batch. Pipeline phát hiện bằng kiểm tra độ hợp lý ở `core` (§5.3), không ở parser (footer đúng).

### 3.5 Fraud ground truth tối thiểu và fraud report **[chốt]**

Lý do không làm bộ sinh gian lận đầy đủ: `05` §11.2, D7, D8 đổi hành vi OLTP (ảnh hưởng S1), còn KPI dùng nguồn này là "giai đoạn sau" (`05` §7.4). Lý do không lấy riêng dispute `is_fraud`: 30% số đơn có report không bao giờ có dispute và report thường đến trước dispute (`05` §7.4).

- Thêm `Domain.FRAUD = 5` vào `rng.py:16` (stream riêng, không làm lệch `ORDER`, `SETTLE`).
- **Tập gian lận F** = F_d ∪ F_nd:
  - F_d: đơn có `dispute_opened` với `is_fraud_reason = true` (`world/dispute_reasons.py`);
  - F_nd: chọn trong các đơn có `settled` và **không** có dispute nào, mỗi đơn độc lập với xác suất `p_nd`, rút từ `rng_for(seed, FRAUD, h)` với `h` = 8 byte đầu của `sha256(payment_id)` đổi thành số nguyên không âm. Khoá theo thực thể (nguyên tắc `rng.py:1-5`) nên nhãn không trượt khi đổi cửa sổ `--from` hay khối lượng.
- **Report**: mỗi đơn của F_d có report với xác suất `0,7`; mỗi đơn của F_nd có report. Chọn `p_nd` để kỳ vọng tỷ lệ "report không có dispute" bằng `0,3`. `p_nd` là tham số cấu hình, giá trị tính sẵn trong config từ tỷ lệ dispute gian lận; test kiểm tỷ lệ thực tế trong dung sai.
- **Ngày report** = ngày capture + U(5, 60) ngày; với đơn có dispute, kẹp để **trước** ngày mở dispute; nếu không kẹp được (dispute mở trước capture + 5) thì bỏ report của đơn đó và ghi lý do vào đáp án.
- **File** `landing/fraud_reports/fraud_report_<YYYY-MM-DD>.csv`, một file mỗi ngày lịch (`05` §7.4), cột theo `05` §7.4: `report_id, connector, connector_transaction_id, card_network, report_date, transaction_date, fraud_type, amount, currency`. `amount` ở minor unit **[phán đoán]** (`05` §7.4 không nói đơn vị; ghi vào `012`). `fraud_type` bộ mã tự đặt (4 mã). Giao 06:00 VN.
- **Lỗi file cài**: 1 file gửi lại y hệt, 1 file đến muộn 1 ngày, 5 dòng hỏng (thiếu cột hoặc `amount` không phải số). Không có footer nên không có ca "cắt cụt".
- **Đáp án**: `fraud_labels.csv` (`payment_id, merchant_id, fraud_kind = minimal, has_dispute, has_report, report_id`) và `fraud_reports_expected.csv`.
- **Lệch so với `05`** ghi vào `012`: khoảng 1.000 report mỗi năm thay vì 2.000 ở §16; không có phần D6 bổ sung, D7, D8.

## 4. Phần B: nạp file vào lake

### 4.1 Bảng điều phối landing **[chốt]**

Thay nhánh cứng ở `landing/ingest.py:45-75` bằng một bảng khai báo:

| Thư mục con | `kind` | `connector` | parser | bảng `raw` |
|---|---|---|---|---|
| `ibis/` | `settlement` | `ibis` | `parse_ibis` | `raw.ibis_stl_line` |
| `fraud_reports/` | `fraud_report` | NULL | `parse_fraud_report` | `raw.fraud_report_line` |
| `reference/<kind>/` | `reference` | `ref_<kind>` (giữ nguyên giá trị hiện có) | `parse_reference` | `raw.ref_<kind>` |

- `connector` của file tham chiếu **giữ** `ref_<kind>` như `ingest.py:57`, vì bốn model S8 lọc đúng giá trị này (`fx_rate.sql:14`, `mcc.sql:20`, `merchant_profile.sql:20`, `merchant_pricing.sql:20`). Test tích hợp khẳng định số dòng của bốn bảng S8 không đổi sau khi đổi sang bảng điều phối.
- Lát B thêm `kestrel/`, `heron/`, `bank_statement/`.
- `_iter_landing_candidates` (`ingest.py:61-75`) đổi sang quét mọi thư mục con cấp một của gốc landing; `_classify_path` (`ingest.py:45-58`) không còn `raise ValueError` mà trả về bản ghi `status = rejected`, `reject_reason = unknown_source` cho thư mục không có trong bảng. Run không dừng.
- `raw.landing_file.connector` đã cho phép NULL (`store.py:48`).

### 4.2 `raw.fraud_report_line`

Cùng hình dạng `raw.ibis_stl_line` (`store.py:59-73`): `file_hash, file_name, line_no, raw_line, field_count, fields array<varchar>, ingested_at` (phương án R1, `docs/research/...` Q2). Parser kiểm tên file, UTF-8, header đúng thứ tự; sai thì `rejected` (`schema_mismatch` hoặc `bad_name`). Dòng sai số cột hoặc `amount` không phải số nguyên không âm vẫn ghi nguyên văn và được đếm vào `bad_row_count` (cùng luật S6 §4.2 mục 4). Không partition (khoảng 1 nghìn dòng mỗi năm).

### 4.3 Thay đổi Ibis

Parser `landing/ibis.py` không đổi luật toàn vẹn. Không đổi bảng `raw.ibis_stl_line`. Ánh xạ mã sự kiện nằm ở dbt (§5.1), nên mã mới chỉ đổi SQL.

## 5. Phần C: `core` và đối soát (dbt)

Mọi model dưới đây mang tag `recon` và chạy trong asset `recon_dbt` (cơ chế của S6 §4.3), trừ khi ghi khác.

### 5.1 `core.settlement_line` v2 **[chốt]**

Cột (thứ tự là hợp đồng; Lát B thêm model staging ra đúng các cột này):

`connector, settlement_date, batch_id, part, event_type, external_ref, parent_ref, merchant_ref, source_line_id, gross_minor, currency, fee_total_minor, fee_interchange_minor, fee_scheme_minor, fee_markup_minor, fee_currency, net_minor, net_currency, fx_rate, file_name, line_no, delivered_at`

- `event_type` ∈ `settled, refund, chargeback, chargeback_fee, chargeback_reversal, reserve_adjustment, payout, fee_other`.
- Quy ước dấu theo phía PSP: tiền vào số dư của PSP tại acquirer dương. **Dòng `payout` âm** (tiền rời số dư acquirer về ngân hàng PSP), đúng như code hiện có (`I0400` là `DR`, `stg_ibis_settlement_line.sql:160-163`; test `batch_net_equals_payout` lấy `−SUM(payout)`, `tests/generic/recon_guards.sql:72`). Đại lượng dùng ở mọi nơi khác: `payout_amount = −gross_minor` của dòng payout **[chốt sau review chéo]**. `net_minor = gross_minor − fee_total_minor` khi `net_currency = currency`; khác tiền tệ (Kestrel USD → VND, Lát B) thì `net_minor` lấy theo file.
- Cột Ibis không có (`fee_interchange_minor`, `fee_scheme_minor`, `fee_markup_minor`, `fx_rate`, `merchant_ref`, `source_line_id`) là NULL. `net_currency = fee_currency = currency`.
- **`fee_currency`** **[chốt sau plan-critic Lát B]**: tiền tệ của mọi cột `fee_*_minor`. Kestrel ghi phí ở tiền tệ net (`(NC)`, `03` §3.2), nên với giao dịch USD thì `fee_currency = VND` khác `currency`. **Luật so phí khi `fee_currency <> currency`**: phí kỳ vọng (tính ở tiền tệ giao dịch theo biểu phí) được quy sang `fee_currency` bằng **`fx_rate` của chính dòng file**, làm tròn half-up tới minor unit; nhờ vậy lệch phí tách khỏi lệch tỷ giá (lệch tỷ giá kiểm riêng bằng `fx_rate` so với tỷ giá tham chiếu, Lát B). Simulator tính phí Kestrel USD theo đúng thứ tự này.
- `stg_ibis_settlement_line` ánh xạ bảng mã ở §3.4. Mã lạ: dòng đi vào `core.settlement_line_rejected` (view) với lý do `unknown_event_code`, và dbt test `WARN` khi có dòng. Không im lặng bỏ.
- Vẫn là `table` dựng lại mỗi run (phương án S3 của tài liệu phương án). **Ngưỡng chuyển sang incremental**: nếu một run `recon_dbt` trên dữ liệu 12 tháng đủ 3 connector (đo ở Lát B) vượt 10 phút trên stack local, Lát B mở task chuyển. Lát A ghi số đo trên Ibis 12 tháng.

### 5.2 `core.money_event` (thay `core.recon_capture_event`)

Nguồn: `core.stg_payment_attempt`, `core.stg_captures`, `core.stg_refund`, `core.stg_dispute`. Đây là **view lịch sử** khử trùng theo `(pk, source_lsn)` (`macros/cdc_dedup.sql`), không phải trạng thái hiện tại.

- Một sự kiện = **phiên bản đầu tiên** (theo `source_lsn`) đạt điều kiện ở bảng §3.1, cùng luật với sổ của simulator. Attempt bị lùi `charged → authorized` sau đó vẫn giữ sự kiện `settled` đã có.
- `settled` cấp attempt khi `capture_method <> 'manual_multiple'`; cấp capture từ `stg_captures` (§3.1). Khoá không phụ thuộc thứ tự CDC giữa hai bảng nên không bao giờ bị rút.
- Loại attempt qua tài khoản `test_mode` bằng phép join `latest_mca.test_mode` như `recon_capture_event.sql:76-85`.
- **Phạm vi connector**: chỉ connector có dòng trong `core.connector_cost` có hiệu lực tại ngày sự kiện mới sinh sự kiện. Lát A chỉ có biểu phí Ibis, nên sự kiện Kestrel, Heron không vào đối soát và không thành `missing_in_file`; Lát B thêm biểu phí cùng lúc với file. Thay bộ lọc cứng `connector = 'ibis'` ở `recon_capture_event.sql:79`, `recon_affected_keys.sql:87` bằng luật dữ liệu này.
- **"Phiên bản đầu tiên" khi chạy incremental** **[chốt sau plan-critic]**: sau khi `dispute_stage = dispute`, mọi update sau vẫn mang `dispute_stage = dispute` (`post_capture.py:282-342`). Vì vậy mỗi run lấy tập khoá bị ảnh hưởng trước (khoá có `source_lsn` mới ở bất kỳ bảng nguồn nào), rồi tính `min(source_lsn)` trên **toàn bộ lịch sử** của các khoá đó, không chỉ trên dòng mới; cùng mẫu với `recon_capture_event.sql:132-181`. Test đơn vị: một dispute có ≥ 3 phiên bản đến qua hai run, `event_at_utc` của `chargeback` không đổi ở run hai.
- Thời điểm sự kiện = `modified_at` của phiên bản đó, giá trị UTC không múi giờ (`type_maps/*.yml`), đổi sang ngày theo `day_cutoff_tz` của biểu phí: `event_date_contract`. Thêm `event_date_vn` cho mọi connector.
- `due_date` = `event_date_contract` + n ngày làm việc theo `core.business_calendar`; n theo §3.4 (chargeback và phí, hoàn: 1; còn lại `settlement_delay_days`, hoặc `new_merchant_delay_days` nếu trong 90 ngày từ `core.merchant_profile.onboarded_on` có hiệu lực).
- **Phí kỳ vọng** **[chốt sau review chéo]**: `money_event` lưu phần **chưa làm tròn** ở tiền tệ giao dịch: `expected_fee_exact`, `expected_interchange_exact`, `expected_scheme_exact` (`decimal(38,10)`; hai cột thành phần NULL với `BLENDED`), và `expected_fee_minor` = half-up của `expected_fee_exact` tới minor unit (dùng khi `fee_currency = currency`). `settled`: theo luật khớp biểu phí (§3.3); khi tiền tệ net khác tiền tệ giao dịch (chỉ Kestrel USD), cộng `fx_fee_pct` vào phần markup. `refund`, `chargeback`, `chargeback_reversal`: 0; `chargeback_fee`: `chargeback_fee_minor`.
- **Một thứ tự làm tròn duy nhất** cho phí khác tiền tệ: `total = half_up(expected_fee_exact × fx_rate)`, `interchange = half_up(expected_interchange_exact × fx_rate)`, `scheme = half_up(expected_scheme_exact × fx_rate)`, `markup = total − interchange − scheme` (phần lẻ dồn vào markup, `05` §7.2). Simulator và dbt cài cùng công thức; bảng vector kiểm (đầu vào, kết quả) ghi trong `simulator/README.md` và được chép vào test của cả hai phía (không import lẫn nhau).
- `region_type` là thuộc tính **của attempt** (bất biến), lấy từ giá trị khác NULL ở bất kỳ phiên bản nào của attempt, không theo phiên bản của sự kiện; Lát A để NULL, Lát B điền.
- Cột: `connector, event_type, external_ref, parent_ref, payment_id, attempt_id, merchant_id, card_network, card_funding, region_type (NULL ở Lát A), amount_minor, currency, event_at_utc, authorized_at_utc, event_date_vn, event_date_contract, due_date, expected_fee_minor, source_lsn`.
- `materialized = incremental`, `merge`, `unique_key = [connector, event_type, external_ref]`, partition `month(event_date_vn)`.

### 5.3 Đối soát

- `recon_internal`: khoá `[connector, event_type, external_ref]`, nguồn `money_event`. Ghép với dòng `settlement_line` cùng khoá (dòng đầu theo `delivered_at, file_name, line_no`). Trạng thái như S6 §5.4; `diff_type` ∈ `amount, fee, both` và thêm `fx`, `fee_downgrade` (Lát B dùng; Lát A không sinh). Lệch tỷ giá (Lát B) là một `diff_type`, không phải trạng thái mới.
- `recon_file_line`: khoá `(file_name, line_no)` không đổi. `duplicate` = rank > 1 trên `(connector, event_type, external_ref)` **sau khi** chọn batch hiện hành; dòng `payout`, `reserve_adjustment`, `fee_other` không xếp hạng, nhận trạng thái `not_applicable` và được kiểm ở mức batch.
- **Kiểm độ hợp lý số tiền** (cho `unit_x100`): test `WARN` khi trung vị gross VND của một file lớn hơn 20 lần trung vị 30 ngày trước của cùng connector **[phán đoán]** ngưỡng. Dòng của file đó vẫn được đối soát và lộ ra là `matched_with_diff` (`amount`); đáp án `file_events.csv` có `unit_x100` và `recon_breaks.csv` không đếm các dòng này là lỗi đối soát cài riêng. Bản sửa hôm sau thay batch nên trạng thái cuối là `matched`.
- `recon_affected_keys`: khoá `(connector, event_type, external_ref)`, nguồn: (1) dòng của mọi file thuộc batch có file mới, lấy qua `stg_*_settlement_line` (không đọc vị trí cột raw); (2) `money_event` có `source_lsn` lớn hơn watermark của **bất kỳ** bảng nguồn nào trong bốn bảng (`recon_run_input` lưu watermark theo bảng); (3) khoá `pending` đã quá hạn; (4) file có `delivered_at` trong (`as_of_prev`, `as_of`]; (5) biểu phí hoặc lịch đổi.
- `recon_status_history`: `subject` ∈ `money_event, file_line`; `subject_key` = `connector|event_type|external_ref` hoặc `file_name|line_no`.
- `recon_verify_job` (S6 §5.5): đổi danh sách bảng so sánh sang `money_event`, `recon_internal`, `recon_file_line`.

### 5.4 Staging chung cho khoá

`core.stg_settlement_keys` (view, `ephemeral` nếu Trino plan cho phép): `UNION ALL` của các `stg_<connector>_settlement_line` chỉ gồm `connector, batch_id, file_name, ingested_at, event_type, external_ref`. Lát A có một nhánh (Ibis), Lát B thêm hai.

### 5.5 `core.fraud_report`

- Từ `raw.fraud_report_line`, chỉ file `loaded` đã giao tới hết `as_of`. Khử trùng vật lý `(file_hash, line_no)`; khử trùng nghiệp vụ theo `report_id` giữ bản `delivered_at` mới nhất (file gửi lại và bản sửa).
- Ép kiểu; `amount_minor bigint`; `report_date`, `transaction_date` là `date`.
- Liên kết: `attempt_id`, `payment_id`, `merchant_id` qua `stg_payment_attempt` theo `(connector, connector_transaction_id)`; không khớp thì `link_status = unmatched` (không loại dòng).
- `table`, không partition. Tag `fraud`: asset dbt riêng `fraud_dbt` chạy sau `landing_ingest`, không cần `as_of` bắt buộc như `recon`; `lake_dbt` đổi `exclude` thành `tag:recon tag:fraud` để không hai asset cùng giữ một key, và `fraud_dbt` bỏ qua cập nhật CDC của `stg_payment_attempt` như `ReconTranslator` (`assets_dbt.py:147-164`) **[phán đoán]**.

## 6. Chuyển đổi bảng đang có dữ liệu **[chốt]**

Chưa go-live và không có lịch sử thật, nên **không ánh xạ** `subject_key` cũ sang mới:

1. Đổi tên bảng cũ `core.recon_*` sang `core.recon_*_v1` (chỉ đọc), giữ cho tới khi bằng chứng của Lát A được ghi.
2. Dựng lại bằng chuỗi `recon_dbt` incremental với `as_of` tăng theo tháng từ đầu cửa sổ (mỗi run nhỏ, tránh `Exit 137` của Trino 2–3g ghi ở S6, Findings), rồi một `--full-refresh` vào schema `core_verify` và so từng dòng.
3. Runbook ở `pipelines/transform/dbt/README.md`, mục "Đổi khoá đối soát". Ghi luật cho lần đổi khoá **sau go-live** vào `011`: khi đó phải ánh xạ lịch sử.
4. `docs/STATUS.md`: bằng chứng A10 cũ của S6 hết hiệu lực; S6 chuyển `UNVERIFIED` tới khi Lát A có bằng chứng mới.

## 7. Câu hỏi bắt buộc (`AGENTS.md` quy tắc 4)

| Câu hỏi | Trả lời |
|---|---|
| Idempotent | Simulator: cùng seed ra cùng byte (sổ, file, đáp án). Nạp: trùng hash ghi `duplicate`. dbt: mỗi model mới hoặc đổi có test chạy hai lần liền không đổi kết quả (`AGENTS.md` quy tắc 7). |
| Chạy lại, backfill | `money-log` dựng lại sổ; `settle --truncate`; dbt `--full-refresh` vào schema riêng; chuyển đổi theo §6. |
| Dữ liệu đến muộn | File muộn: `as_of` và tập khoá bị ảnh hưởng (4). Sự kiện nội bộ muộn (refund 30 ngày, dispute 120 ngày): tập khoá (2) theo watermark từng bảng, tính lại trên toàn lịch sử của khoá. CDC lệch thứ tự giữa `payment_attempt` và `captures`: không ảnh hưởng vì cấp capture quyết định từ `capture_method` (§5.2). |
| Schema đổi | `connector_cost` v2, fraud report: header lệch → `rejected` `schema_mismatch` + alert (cơ chế đã có cho file `rejected`). Mã sự kiện Ibis lạ → `settlement_line_rejected`. |
| Múi giờ | `event_at_utc` UTC; ngày hợp đồng theo `day_cutoff_tz`; `as_of` và `delivered_at` theo ngày VN như S6. |
| Kiểm chứng | A10 trên mọi loại sự kiện Ibis, `fraud_reports_expected`, `file_events`, incremental = full-refresh (§8). |
| Đáp án độc lập | Đáp án sinh từ luồng sự kiện engine trong bộ nhớ, không đọc OLTP, không đọc lake. Pipeline chỉ thấy OLTP qua CDC và file qua landing. |

## 8. Kiểm chứng

Test toàn tuyến mới `test_money_event_recon_e2e.py` (thay vai trò của `test_recon_ibis_e2e.py`, file cũ được sửa sang đáp án v2):

1. Cửa sổ `backfill` 2026-01-01 → 2026-09-30 **[phán đoán]**: đủ dài để có refund (≤ 30 ngày), chargeback (15–120 ngày), hoàn chargeback (thêm 30–75 ngày), D3 từ tháng 3 tới đỉnh tháng 9, đổi phí Ibis 2026-04-01, `unit_x100` ngày 2026-08-07. Chạy theo chuỗi `as_of` hằng tháng như §6 để giữ mỗi run nhỏ. Test này chạy ở `lake-integration` hằng đêm; test nhanh trong PR dùng cửa sổ 2026-03-16 → 2026-04-30 như S6 và chỉ khẳng định capture, refund.
2. `settle` sinh file từ sổ; fixture producer đưa `payment_attempt`, `payment_intent`, `captures`, `refund`, `dispute` vào Kafka như S6 §6 mục 2.
3. Chạy `recon_dbt` incremental theo `as_of` cuối mỗi tháng tới 2026-10-31 (sau file cuối); khẳng định ở 2026-05-15 (giữa cửa sổ) và 2026-10-31.
4. Khẳng định, so với đáp án:
   - A10 trên mọi `event_type`: recall ≥ 0,99, báo nhầm ≤ 0,01; mục tiêu thật của test là khớp tuyệt đối, chỉ chấp nhận lệch khi giải thích được bằng quy tắc đã ghi.
   - Mỗi refund một phần và mỗi capture nhiều lần ghép đúng khoá riêng (không có cặp `missing_in_file` + `missing_internal` cùng `parent_ref`).
   - Không có `external_ref` của tài khoản sandbox ở `money_event` lẫn file; Kestrel, Heron không có trong `recon_internal` (chưa có biểu phí).
   - `unit_x100`: các dòng của file 2026-08-07 bản gốc lộ `matched_with_diff` ở `as_of` = 2026-08-07 và `matched` sau bản sửa.
   - Attempt bị lùi trạng thái (`05` §4.7) chỉ xảy ra trên Heron (`lifecycle.py:453`), nên kiểm ở Lát B; Lát A kiểm luật "lần đầu đạt trạng thái" bằng test đơn vị trên chuỗi sự kiện tự dựng.
   - D3: tỷ lệ trễ theo tháng khớp `scenarios.csv` trong dung sai của `05` §9.
  - Double charge (`05` §4.7) trên Ibis: mọi cặp trong `duplicate_charges.csv` có hai sự kiện `settled` `matched`, không nằm trong khoản báo lệch.
   - `core.fraud_report` khớp `fraud_reports_expected.csv` (sau khử trùng), `file_events.csv` khớp `raw.landing_file`, tỷ lệ report không dispute trong `[0,25; 0,35]`.
   - Incremental = full-refresh từng dòng cho `money_event`, `recon_internal`, `recon_file_line`.
5. Đo thời gian mỗi run `recon_dbt` và ghi vào "Findings khi xây".

Test đơn vị và tích hợp chi tiết nằm trong plan.

## 9. Partition, compaction, tài nguyên

| Bảng | Vật liệu hoá | Partition | Ghi chú |
|---|---|---|---|
| `core.money_event` | incremental merge | `month(event_date_vn)` | khoảng 1,1 triệu dòng/năm |
| `core.recon_internal` | incremental merge | `month(due_date)` (giữ S6) | |
| `core.recon_file_line` | incremental merge | `month(settlement_date)` (giữ S6) | |
| `core.recon_status_history` | append | `month(computed_at)` (giữ S6) | |
| `core.settlement_line` | table | không | ngưỡng chuyển ở §5.1 |
| `core.fraud_report` | table | không | khoảng 1 nghìn dòng/năm |
| `raw.fraud_report_line` | append (PyIceberg) | không | |

Compaction của `money_event`, `recon_internal`, `recon_file_line`, `recon_status_history`: thêm layer `core` vào job `maintenance` (hiện `optimize_sql` chỉ nhận `raw`, `events`, `maintenance.py:50-66`), `optimize` trên partition tháng hiện tại và tháng trước theo đúng cột partition của từng bảng, `expire_snapshots` cùng ngưỡng của `events`; lý do: `merge` mỗi run sinh file nhỏ **[phán đoán]**. `threads: 1` như S6. `core.recon_run` là append `full_refresh=false`, nên cột watermark theo bảng cần `on_schema_change='append_new_columns'` và bước chuyển đổi ở §6.

## 10. Rủi ro

- Sổ sự kiện và `money_event` phải cùng một luật "lần đầu đạt trạng thái". Nếu lệch, A10 lộ ngay (đây là ý định); giảm rủi ro bằng bảng §3.1 dùng chung trong README và test đơn vị so hai bên trên cùng chuỗi sự kiện.
- Luật `capture_method` giả định Hyperswitch v1 luôn tạo `captures` cho `manual_multiple`; nếu dữ liệu thật trái, dbt test `WARN` (§5.2) lộ ra thay vì sai im lặng.
- Fraud ground truth tối thiểu khác `05` về khối lượng; mart dùng VAMP không có ý nghĩa cho tới khi có bộ sinh DS.
- Cửa sổ test 6 tháng có thể vượt tài nguyên CI `lake-integration`; giảm bằng chia `as_of`, không bằng cắt bớt loại sự kiện.
- Phí refund = 0 là giả định; nếu tài liệu chính thức nói khác, đổi luật ở simulator và `expected_fee_minor`, không đổi schema.

## 11. Cần xác minh

1. GIẢ ĐỊNH: acquirer không thu phí trên dòng refund và không hoàn phí gốc (tài liệu Stripe, Adyen).
2. GIẢ ĐỊNH: dung lượng sổ sự kiện 12 tháng và thời gian `money-log` (mục tiêu dưới 2 giờ, `05` §13.2).
3. GIẢ ĐỊNH: Trino 3g dựng lại được theo từng tháng `as_of`.
4. Số dispute lý do gian lận thực tế mỗi năm để đặt `p_nd`.
5. `pre_dispute` rồi `dispute_cancelled`: tính là "có dispute" cho cờ `has_dispute` (đề xuất: có, vì issuer đã hỏi).
6. API `AutomationCondition` cho asset dbt `fraud` ở Dagster 1.13.28.
7. Hyperswitch v1 luôn tạo dòng `captures` cho `manual_multiple` (`crates/router` ở `1592793`).
8. Task 0 phải chạy lại đủ `test_dbt_settlement.py`, `test_dbt_recon.py`, `test_dbt_recon_history.py`, `test_recon_verify_lake.py`, `test_recon_ibis_e2e.py`, `test_reference_source_3_lake.py`.

## 12. Quyết định ghi thành file

- `docs/decisions/011-multi-event-recon-key.md`: khoá `(connector, event_type, external_ref)`, `parent_ref`, luật cấp capture theo `capture_method`, phạm vi connector theo biểu phí, dựng lại không ánh xạ trước go-live và luật ánh xạ sau go-live.
- `docs/decisions/012-money-event-ledger-and-fraud-ground-truth.md`: sổ sự kiện là nguồn của `settle`; `money-log`; `schema_version`; fraud ground truth tối thiểu và chỗ lệch với `05`; phí refund; đơn vị `amount` của fraud report.
- `docs/05` thêm đoạn [bổ sung] trỏ tới `012` ở §7.2 và §7.4; không sửa nội dung đã duyệt.

## Findings khi xây

(để trống, builder ghi)

- **2026-12-10, Task 5 (fraud):** `p_nd = 0,3 × r_fd / (1 − r_d)` với `r_d = 0,003`, `r_fd = 0,003 × 0,85 × 0,35 = 0,0008925` ⇒ `p_nd ≈ 0,0002686` (`simulator/config/default.yaml`, `fraud`). Kỳ vọng khoảng 980 report mỗi năm ở 1,1 triệu `settled`. Test `test_share_of_reports_without_dispute_on_six_months` kiểm tỷ lệ trên quần thể 550 nghìn đơn rút theo tỷ lệ dispute của config; tỷ lệ trên dữ liệu thật đo ở Task 13.
- **2026-12-10, Task 7:** `stg_settlement_keys` thêm cột `delivered_at` ngoài danh sách §5.4: tập khoá bị ảnh hưởng cần lọc file theo `as_of`. Bảng mã Ibis nằm ở macro `ibis_event_type` (`macros/ibis_codes.sql`), dùng chung cho staging, khoá và luật hợp lệ của dòng.
- **2026-12-10, Task 8:** `money_event` có thêm `source_table` và `run_id` (không phải cột nghiệp vụ, không so ở `recon_verify`): `recon_affected_keys` nhánh (2) lấy đúng các dòng run hiện tại đã tính lại, kể cả sự kiện của bảng con được tính lại vì attempt mới đến sau (CDC lệch thứ tự). Khi biểu phí hoặc lịch đổi, `money_event` tính lại toàn bộ (shortcut ghi trong model; đổi tham chiếu hiếm). Kiểm độ hợp lý `unit_x100` là test `gross_median_within_ratio` (`WARN`, ngưỡng 20) trên `settlement_line`.
- **2026-12-10, Task 10:** `AutomationCondition.eager().ignore(AssetSelection)` có ở Dagster 1.13.28 (https://docs.dagster.io/api/dagster/assets#dagster.AutomationCondition), đã dùng cho `recon_dbt`. `test_fraud_dbt_runs_on_landing_not_on_cdc` kiểm hành vi bằng `evaluate_automation_conditions`: cập nhật `core/stg_payment_attempt` không yêu cầu run, cập nhật `raw/fraud_report_line` thì có. Danh sách CDC bị bỏ qua mở rộng thêm `stg_captures`, `stg_refund`, `stg_dispute` vì `money_event` đọc chúng.
- **2026-12-10, Task 13:** fixture CDC của test toàn tuyến phát trạng thái cuối của mỗi dòng OLTP (`op = r`), nên thời điểm dispute lần đầu sang `dispute` chỉ đúng khi dispute không đổi nữa; test PR chỉ khẳng định trạng thái theo khoá cho `settled`, `refund` ở `as_of` giữa (đúng §8 mục 1). Test 9 tháng (`test_money_event_recon_e2e.py`) bật bằng `TOHAKU_RUN_LONG_E2E=1`; job `lake-integration` hiện giới hạn 90 phút nên chưa chạy được ở CI.
