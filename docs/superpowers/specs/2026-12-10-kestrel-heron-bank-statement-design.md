# Lát B: file Kestrel, Heron, sao kê ngân hàng và thuộc tính thẻ — thiết kế

- Ngày: 2026-12-10
- Trạng thái: bản nháp, chờ duyệt
- Tài liệu nền: `docs/02` §6–7, `docs/03` §3.1–3.4, §4.1, §4.3, `docs/05` §3.1, §7, §8, §9 (D4), §10, §14, §16; `docs/research/2026-10-09-settlement-formats.md`.
- Phương án và review chéo: `docs/research/2026-12-10-input-flows-completion-options.md` (P7, mục 6).
- **Phụ thuộc cứng: Lát A** (`2026-12-10-money-event-recon-ibis-fraud-design.md`): sổ sự kiện tiền (§3.1), `connector_cost` v2 và luật khớp biểu phí (§3.3), `core.settlement_line` v2 (§5.1), `core.money_event` (§5.2), khoá đối soát và `stg_settlement_keys` (§5.3–5.4), bảng điều phối landing (§4.1). Lát B **không đổi schema** của các hợp đồng đó; nếu cần đổi thì sửa Lát A trước.
- Phụ thuộc lát khác: S2 (CDC, `BLOCKED` với nguồn thật) cho §3; S8 (`UNVERIFIED`) cho `core.fx_rate`, `core.merchant_profile`.

Ký hiệu như Lát A.

## 1. Mục đích

Đưa nốt các nguồn file của `docs/03` §3 và `docs/05` §7.4 vào ETL tới lớp `core`, và bổ sung thuộc tính thẻ còn thiếu để mọi biểu phí theo `region_type` tính được.

**Mục tiêu**

1. Quốc gia phát hành thẻ (`card_issuing_country_code`, không nhạy cảm) đi vào lake qua CDC mà không đưa PII vào lake (§3).
2. `connector_cost` của Kestrel (IC++) và Heron (blended), kèm đổi markup Heron 2026-03-01 và luật merchant mới T+7 (`05` §7.1, §8).
3. File Kestrel kiểu Adyen SDR và Heron kiểu Stripe itemized: simulator sinh từ sổ sự kiện của Lát A, có lỗi cài và đáp án; pipeline nạp, chuẩn hoá ra `core.settlement_line` v2, đối soát bằng cơ chế của Lát A.
4. Các luật riêng: tách phí IC++ và `fee_downgrade` (Kestrel), tỷ giá và lệch tỷ giá (Kestrel USD), ký quỹ (Kestrel), cut-off UTC (Heron), đơn vị lớn (Heron), câu chuyện D4.
5. Sao kê ngân hàng: sinh, nạp, chuẩn hoá `core.bank_statement_line`, ghép với payout của batch ở `core.recon_bank_batch`, kiểm bằng đáp án `bank_breaks`.
6. Hợp đồng dữ liệu, độ tươi và alert cho **mọi** nguồn landing (G9).

**Không phải mục tiêu**: data mart, KPI; câu chuyện D8 (cần bộ sinh gian lận DS, ngoài phạm vi theo Lát A); hạ tầng nhận file thật.

**Điều làm thiết kế này thất bại dù chạy được**: phí kỳ vọng của thẻ quốc tế sai vì không có `region_type`, nên A10 báo nhầm hàng loạt "lệch phí"; ký quỹ hoặc cut-off UTC bị báo là lệch (`05` §10.1 cấm); file Kestrel cắt cụt được nạp vì không có footer; sao kê "khớp" vì so tổng ngày thay vì từng batch.

## 2. Hiện trạng và nguyên nhân gốc

- Không có code Kestrel, Heron, sao kê ở `simulator/` và `pipelines/` (kiểm bằng grep ở tài liệu phương án §1).
- `region_type` không có ở lake vì quốc gia phát hành chỉ nằm trong `payment_attempt.payment_method_data` (JSONB, gồm `last4`, `card_isin`, hạn thẻ: `world/cards.py:152-166`), bị loại toàn cột ở `pipelines/ingestion/debezium/connectors/column-policy.yaml:709`. Spec S8 hoãn việc này (`2026-12-03-reference-data-source-3-design.md:139`). `card_funding` đã có qua `payment_method_type` (`behavior/lifecycle.py:300`).
- Mâu thuẫn trong `05`: §7.3 "Heron một `automatic_payout_id` cho mỗi merchant mỗi ngày" trái với §7.4 "mỗi dòng sao kê ứng với một batch" và §16 "khoảng 750 dòng sao kê mỗi năm". Payout theo merchant chỉ đúng khi acquirer trả thẳng cho merchant, khi đó tiền không về tài khoản PSP.

## 3. Thuộc tính thẻ vào lake

### 3.1 Phương án

| Phương án | Cách hoạt động | Chi phí vận hành | Rủi ro dữ liệu | Độ phức tạp |
|---|---|---|---|---|
| **T1. Giữ nguyên** | `region_type = NULL`; biểu phí Kestrel/Heron chỉ có dòng wildcard theo region | Không | Trái `03` §4.3 (phí khác nhau theo region); FEE-02/03 sai cho thẻ quốc tế; `merchant_pricing` S8 có dòng theo region không dùng được | Không |
| **T2. Dùng tính năng sẵn có: Debezium custom converter** cho cột `payment_attempt.payment_method_data` (SPI `CustomConverter`, https://debezium.io/documentation/reference/3.3/development/converters.html), xuất **một giá trị vô hướng** là mã quốc gia phát hành ISO 3166-1 alpha-2 lấy từ đường dẫn `card.card_issuing_country_code` | Converter chạy trong worker Connect; phần còn lại của JSON không rời worker | Một build Java mới (§3.3), jar trong thư mục plugin Debezium của image Connect, job CI chạy test Java | Thấp nếu danh sách cho phép là mặc định từ chối; `raw` chỉ nhận JSON đã lọc | Trung bình |
| **T3. SMT viết riêng** (`Transformation`) tách khoá JSON thành cột mới | Như T2 nhưng ở mức bản ghi | Như T2 | Như T2; SMT chạy sau khi cả JSON đã thành bản ghi Kafka Connect trong bộ nhớ | Trung bình, phải tự xử lý schema Avro |
| **T4. Suy từ tiền tệ** (USD ⇒ quốc tế) | Không đổi CDC | Không | Sai: thẻ quốc tế vẫn trả VND được; không có nguồn | Thấp |

**Khuyến nghị: T2** **[phán đoán]**. Lý do: đúng điểm cắt "loại ngay ở cấu hình CDC" của `03` §2 (cột vẫn bị lọc trước khi rời connector), là SPI chính thức của Debezium nên không thêm thành phần hạ tầng, và chỉ đụng một cột. T3 chỉ chọn nếu Task xác minh SPI (plan Task 1) thấy converter không áp được cho kiểu `jsonb` của plugin `pgoutput`. GIẢ ĐỊNH: `CustomConverter` nhận cột `jsonb` của Postgres connector qua `RelationalColumn.typeName()`; plan kiểm trước khi làm tiếp.

### 3.2 Hợp đồng

- **Converter chỉ xuất một chuỗi** `card_issuing_country_code` (varchar, 2 ký tự hoặc NULL) **[chốt sau plan-critic]**. Đầu vào là JSON lồng `{"card": {...}}` (`world/cards.py:154-165`); mọi đường dẫn khác bị bỏ. `card_network` đã là cột riêng (`type_maps/payment_attempt.yml:238`), funding đã có qua `payment_method_type`, nên không lấy thêm. JSON hỏng hoặc thiếu đường dẫn ⇒ NULL và tăng một metric JMX của converter, không làm dừng connector. GIẢ ĐỊNH: `AdditionalCardInfo` của Hyperswitch ở `1592793` có `card_issuing_country_code`; nếu chỉ có `card_issuing_country` (tên quốc gia) thì converter ánh xạ tên → mã bằng bảng ISO 3166 đóng gói cùng jar.
- Tên cột trong topic vẫn là `payment_method_data` (converter đổi giá trị và schema của cột, không đổi tên); `core.stg_payment_attempt` đổi tên thành `card_issuing_country_code`. Không sửa tay `type_maps/payment_attempt.yml` (sinh từ `.avsc`, dòng 1 "do not edit by hand"): chạy lại `scripts/gen-type-map.py` sau khi export lại `.avsc`.
- **Cổng privacy thiết kế lại, không nới** **[chốt sau plan-critic]**:
  - `policy.py:82-87` hiện từ chối mọi cột `jsonb` có `include: true`. Luật mới: cột `jsonb` chỉ được `include: true` khi khai báo `converter: <tên>` có trong danh sách converter đã đăng ký trong code (`policy.py`), và kiểu xuất của converter là vô hướng. `ColumnRule` (`policy.py:13-18`) thêm trường `converter`.
  - `test_no_sensitive_column_is_captured` (`tests/unit/test_policy.py:199`) giữ `payment_method_data` trong regex và chỉ cho qua khi cột có converter đăng ký; thêm ca âm: `include: true` không converter ⇒ đỏ.
  - `render_connector` (`connector.py:58-74`) sinh thuộc tính `converters` và `<tên>.type` từ policy.
  - Privacy canary mở rộng: bơm `last4`, `card_isin`, `card_exp_*` vào `payment_method_data` ở `sim_test`; khẳng định không chuỗi nào xuất hiện trong topic, trong `raw` và trong `events`.
- Export lại 41 fixture Avro từ Debezium thật (`tests/fixtures/avro/README.md:3`) cho schema `payment_attempt` mới; kiểm tương thích `FULL_TRANSITIVE` của registry (S2b) trước khi đăng ký.
- `region_type = CASE WHEN card_issuing_country_code = 'VN' THEN 'DOMESTIC' ELSE 'INTERNATIONAL' END`, NULL nếu thiếu (khớp dòng wildcard theo luật Lát A §3.3). Định nghĩa "trong nước" theo quốc gia phát hành khớp simulator (`world/cards.py:44-45`).
- `core.money_event.region_type` (cột đã có ở Lát A, đang NULL) bắt đầu có giá trị, lấy **theo attempt** (giá trị khác NULL ở bất kỳ phiên bản nào, Lát A §5.2), vì quốc gia phát hành là bất biến của attempt.
- **Điền ngược dữ liệu đã có** **[chốt sau plan-critic]**: đổi `column.include.list` chỉ có tác dụng với thay đổi sau thời điểm đổi; phiên bản cũ trong `raw` và `events` không có cột này. Chuyển đổi chạy **incremental snapshot** của `payment_attempt` qua kênh signal Kafka ở chế độ `read.only` (không cần bảng signal ở nguồn; https://debezium.io/documentation/reference/3.3/connectors/postgresql.html#postgresql-incremental-snapshots), sinh bản ghi `op = r` có cột mới cho mọi attempt. Sau đó dựng lại `money_event` và `recon_internal` theo Lát A §6. Bản ghi `r` mang `source_lsn` mới nên có thể lọt vào tập khoá bị ảnh hưởng, nhưng chưa xác minh (§13); dựng lại cho kết quả đúng bất kể. Bản ghi `r` là một phiên bản thừa cùng trạng thái: luật sự kiện của Lát A §5.2 lấy "lần đầu đạt trạng thái" nên `event_at_utc` không đổi; test khẳng định `money_event` trước và sau snapshot chỉ khác cột `region_type` **[chốt sau plan-critic vòng 2]**.
- **Kênh signal** **[chốt sau plan-critic vòng 2]**: `payments.json` hiện không có `signal.*` (`connectors/payments.json`). Thêm `signal.enabled.channels=source,kafka`, `signal.kafka.topic`, `signal.kafka.bootstrap.servers`, `read.only=true` (cần Postgres ≥ 13; local 17) qua `render_connector`, có unit test render (https://debezium.io/documentation/reference/3.3/configuration/signalling.html).
- **Kiểm đối chiếu CDC không được hỏng** **[chốt sau plan-critic vòng 2]**: `reconcile.py:24-49` tính digest từ giá trị Postgres của mọi cột include; với cột có converter, phía Postgres trích bằng SQL `payment_method_data->'card'->>'card_issuing_country_code'` (độc lập với code Java). `canary_payload` (`tests/support.py:396-401`) hiện bỏ qua cột include: bơm canary cả vào cột có converter. `test_reconcile.py:63` đổi theo.
- **TOAST**: `column_handling.yml` khai `payment_method_data: fail`; converter trả nguyên chuỗi `__debezium_unavailable_value` để bước flatten dừng run như cột TOAST khác, không đổi thành NULL im lặng. dbt test ERROR: không còn attempt thẻ `charged` nào có `region_type` NULL với `modified_at` trước mốc chuyển đổi, sau khi snapshot xong. Lệnh và kết quả kỳ vọng ở plan.
- Nguồn thật: Hyperswitch v1 ghi `card_issuing_country` trong `payment_method_data` (`crates/api_models/src/payments.rs` ở commit `1592793`, đã trích ở `world/cards.py:153`). Không cần đổi schema nguồn, không trái `decisions/001`.
- Nghiệm thu với Postgres nguồn thật vẫn `BLOCKED` cùng S2; ở lát này kiểm trên `sim_test` và stack cô lập như S7.

### 3.3 Build và triển khai converter

- Repo chưa có toolchain Java. Thêm project Maven `pipelines/ingestion/debezium/converters/` (pin `debezium-api` đúng 3.3.2, JDK theo image Connect **[phán đoán]**, plugin `maven-enforcer` chặn phụ thuộc không pin), test JUnit.
- Image Connect (`infra/services/kafka-connect/Dockerfile`) thành **multi-stage** **[chốt sau plan-critic vòng 2]**: stage build dùng image Maven pin theo digest, build jar từ source trong repo, stage cuối chép jar vào **thư mục plugin của Debezium Postgres** (tài liệu Debezium: đặt jar converter trong thư mục con của connector). Checksum pin cho phụ thuộc Maven, không cho jar đầu ra (jar tự build không có sha256 ổn định nếu không bật reproducible build); `test-stack.sh` (`up -d --build`) chạy được trên checkout sạch.
- Custom converter của Debezium đang ở trạng thái **incubating** (https://debezium.io/documentation/reference/3.3/development/converters.html): mỗi lần nâng Debezium phải chạy lại JUnit, privacy canary và test incremental snapshot; ghi vào `014`.
- CI: job mới trong `.github/workflows/cdc.yml` chạy `mvn -B verify`. `scripts/check-gates.sh` không chạy Java (cổng nhanh, offline); CI là lớp chặn.

## 4. `connector_cost` Kestrel và Heron

Theo header v2 của Lát A §3.3:

| Connector | `pricing_model` | Dòng | Giá trị (`03` §4.3) | Thay đổi |
|---|---|---|---|---|
| Kestrel | `IC_PLUS_PLUS` | `card_scheme` × `region_type` × `card_funding` × `currency` | interchange 1,35–2,00% (theo funding), scheme 0,08–0,15%, cộng 0,6–1,15% với `INTERNATIONAL`, markup 0,10–0,60% | — |
| Heron | `BLENDED` | `card_scheme` × `region_type` × `currency`, `card_funding` NULL | tổng 2,2–3,2% | **2026-03-01** markup +0,10 điểm (`05` §8) |

- `settlement_delay_days`: Kestrel 1, Heron 2; `new_merchant_delay_days` 7; `day_cutoff_tz`: Kestrel `Asia/Ho_Chi_Minh`, Heron `UTC` (`05` §7.1).
- Phí xuyên biên giới 0,6–1,15% của thẻ `INTERNATIONAL` nằm trong `scheme_fee_pct` của dòng Kestrel `INTERNATIONAL` (không thêm cột); `fx_fee_pct` chỉ áp khi tiền tệ net khác tiền tệ giao dịch (Kestrel USD), cộng vào markup (Lát A §5.2).
- `chargeback_fee_minor`: Kestrel 10 USD, Heron 15 USD (`03` §4.2 nguồn Adyen, Stripe), quy VND như Lát A.
- dbt test: mọi `(connector, card_network, region_type, card_funding, currency)` xuất hiện ở `money_event` có đúng một dòng biểu phí khớp theo luật Lát A §3.3.

## 5. Phần A: simulator

Mọi file sinh từ sổ sự kiện của Lát A (`answers/money_events/`), không đọc OLTP. `settle` nhận `--connectors kestrel,heron,ibis` (mặc định cả ba). Lịch, đổi phí, tỷ giá đọc từ cùng nguồn mà `tohaku-sim reference` xuất ra landing (tỷ giá: cache `.data/vendor` của S8), để simulator và pipeline dùng cùng con số tham chiếu.

### 5.1 Kestrel (`docs/03` §3.2, kiểu Adyen SDR)

- File `kestrel/settlement_detail_report_<YYYY-MM-DD>.csv`, một file mỗi ngày làm việc; chia phần thì `..._part<N>.csv` (`05` §7.3). Header đúng danh sách cột ở `03` §3.2 (có `Reserved4`…`Reserved10`).
- `Batch Number` tăng 1 mỗi ngày (mỗi file, kể cả khi chia phần, là một batch). Dòng `MerchantPayout` cuối batch, ở phần cuối, ghi ở cột **Net Debit** = tổng net của mọi dòng khác trong batch (kể cả `ReserveAdjustment`), net là VND; sau chuẩn hoá là dòng `payout` âm theo luật dấu Lát A §5.1, `payout_amount = Σ net` các dòng khác.
- Dòng `Fee` (phí chargeback): gross 0, phí đặt ở `Markup (NC)`, `Interchange`, `Scheme Fees` = 0, `Net Debit` = phí.
- `Type` theo `05` §7.1; khoá: `Psp Reference` = `parent_ref` (`connector_transaction_id`), `Modification Reference` = `external_ref` của sự kiện (mã capture, refund, dispute) **[chốt]**. `Merchant Account` = `merchant_id` (thành `merchant_ref`).
- Phí: `Commission` rỗng; `Interchange`, `Scheme Fees`, `Markup` = làm tròn half-up của gross × từng tỷ lệ; tổng = làm tròn half-up của gross × `expected_fee_pct` + phí cố định; phần lẻ dồn vào `Markup` (`05` §7.2).
- **USD**: `Gross Currency = USD`, `Net Currency = VND`, `Exchange Rate` = tỷ giá chuyển khoản Vietcombank ngày sự kiện trừ 100 bps (`05` §7.2). Phí: tính từng thành phần trên gross USD (cent) theo biểu phí USD, quy sang VND bằng chính `Exchange Rate` của dòng, làm tròn half-up; `fee_currency = VND` (luật so phí ở Lát A §5.1). Net VND = làm tròn(gross × rate) − tổng phí VND. GIẢ ĐỊNH: cách quy đổi này giống Adyen; ghi vào `013`.
- **`fee_downgrade`**: capture muộn hơn 48 giờ sau authorize (`authorized_at_utc` của sổ) có interchange × 1,5 (`05` §7.2). Đáp án `recon_breaks` loại `fee_downgrade`, nhóm "lệch có giải thích".
- **Ký quỹ**: merchant trong 180 ngày đầu kể từ `onboarded_on` (4 merchant mới, `simulator/config/default.yaml:33-36`) bị giữ 10% gross mỗi ngày bằng dòng `ReserveAdjustment` âm cùng ngày, trả lại bằng dòng dương sau 90 ngày (`05` §7.1). `external_ref` = `RSV-<merchant>-<ngày giữ>` **[phán đoán]**. Đáp án `reserve_expected.csv`.
- **D4**: 2026-06-18 và 19, 150 dòng `Settled` có cả 3 thành phần phí gấp đôi; `scenarios.csv` ghi D4; tính vào A10 (`05` §10.1).
- **Lỗi cài**: 7 loại của `05` §10.1 (gồm lệch tỷ giá chỉ ở dòng USD của Kestrel); lỗi file: 2 file muộn, 2 gửi lại, 1 bản sửa, **1 file cắt cụt mất phần cuối** (mất dòng `MerchantPayout`), 1 ngày chia 2 phần, khoảng 17 dòng hỏng (`05` §10.2). File cắt cụt chỉ cài trên file **không** chia phần **[phán đoán]**, để parser phát hiện được (xem §6.2).

### 5.2 Heron (`docs/03` §3.2, kiểu Stripe itemized)

- File `heron/payout_reconciliation_itemized_<YYYY-MM-DD>.csv`, `_part<N>` khi chia phần.
- **Một `automatic_payout_id` cho mỗi ngày quyết toán và mỗi tiền tệ, trả về tài khoản PSP** **[chốt, sửa `05` §7.3 qua `013`]**. `merchant_id` không nằm trong batch; lấy qua khoá giao dịch.
- Cột: tập ở `03` §3.2 **thêm `source_id`** (cột có thật trong báo cáo itemized của Stripe, `research/2026-10-09-settlement-formats.md:56`). `source_id` = `external_ref` (mã capture, refund, dispute); `charge_id` = `parent_ref`; `balance_transaction_id` duy nhất mỗi dòng (thành `source_line_id`).
- `reporting_category`: `charge`, `refund`, `dispute`, `dispute_reversal`, `fee` (phí chargeback, `source_id` = mã dispute). Số tiền đơn vị lớn theo số chữ số lẻ ISO 4217 (VND 0, USD 2); `gross` âm với refund, dispute (`03` §3.2, OQ-03-03); dòng `fee`: gross 0, fee dương, net âm.
- **Cut-off UTC**: ngày giao dịch theo UTC, ngày quyết toán = ngày UTC + 2 ngày làm việc (lịch VN) (`05` §7.1). Không phải lỗi; đáp án không ghi.
- Merchant mới T+7 trong 90 ngày đầu (`05` §7.1).
- Lỗi cài: 6 loại của `05` §10.1 (không có lệch tỷ giá); lỗi file như Kestrel trừ cắt cụt (Heron không có dòng tổng nên không phát hiện được; `05` §10.2 chỉ cài cắt cụt cho Ibis, Kestrel).

### 5.3 Sao kê ngân hàng (`docs/05` §7.4)

- File `bank_statement/bank_statement_<YYYY-MM-DD>.csv` mỗi ngày làm việc; cột `statement_date, value_date, amount, currency, counterparty, description`.
- **Một dòng cho mỗi `(connector, batch_id, tiền tệ)` có `payout_amount > 0`** (định nghĩa ở §7.1, `core.settlement_batch`) **[chốt, `013`]**: Kestrel một dòng VND mỗi batch; Heron, Ibis một dòng cho mỗi tiền tệ của batch. Khoảng 750–900 dòng mỗi năm. `amount` đơn vị lớn theo ISO 4217 **[phán đoán]** (cách ngân hàng ghi; pipeline đổi về minor).
- `value_date` = ngày quyết toán + 0 hoặc 1 ngày làm việc. `description` = `<CONNECTOR> <batch_ref>` với `batch_ref` = `Batch Number` (Kestrel), `automatic_payout_id` (Heron), tên file STL không phần (Ibis).
- Batch có `payout_amount ≤ 0` (Kestrel khi chargeback lớn hơn tiền về) không có dòng sao kê, ghi trong đáp án là `not_expected` **[phán đoán]**.
- Lỗi cài (`05` §7.4): 3 khoản trừ phí chuyển khoản 11.000đ, 2 khoản không về, 2 lần hai batch liên tiếp của cùng connector gộp một khoản (`description` liệt kê hai `batch_ref` nối bằng `+` **[phán đoán]**), 5 khoản `description` bị cắt còn 12 ký tự. Đáp án `bank_breaks.csv` (`05` §14).

### 5.4 Đáp án **[chốt sau plan-critic]**

- Mỗi connector một thư mục `answers/settle/<connector>/` (`recon_breaks.csv`, `file_events.csv`, `settlement_expected.csv.gz`, Kestrel thêm `reserve_expected.csv`), schema v2 của Lát A. `settle` ghi vào thư mục tạm rồi `os.replace` cả thư mục của connector được chọn; không gộp file (thay `open(..., "w")` hiện có ở `writers/answers.py:176,206`). Test đọc đáp án ghép các thư mục.
- Sao kê và đáp án của nó (`answers/settle/bank/bank_breaks.csv`, `bank_expected.csv`) **luôn sinh lại từ sổ của cả ba connector**, độc lập với `--connectors`, vì "gộp hai batch" và số dòng phụ thuộc mọi connector.
- Bố cục thư mục đáp án đã chốt ở Lát A §3.1; Lát B chỉ thêm `answers/settle/kestrel/`, `heron/`, `bank/`. `--truncate` chỉ xoá `landing/<connector>/` và `answers/settle/<connector>/` của connector được chọn, cùng `landing/bank_statement/` và `answers/settle/bank/`; không đụng `answers/fraud/`, `answers/money_events/`, `landing/reference/`.

## 6. Phần B: nạp

### 6.1 Bảng điều phối (thêm vào Lát A §4.1)

| Thư mục | `kind` | `connector` | parser | `raw` |
|---|---|---|---|---|
| `kestrel/` | `settlement` | `kestrel` | `parse_kestrel` | `raw.kestrel_sdr_line` |
| `heron/` | `settlement` | `heron` | `parse_heron` | `raw.heron_itemized_line` |
| `bank_statement/` | `bank_statement` | NULL | `parse_bank_statement` | `raw.bank_statement_line` |

Ba bảng cùng hình dạng `raw.ibis_stl_line` (phương án R1). Không partition **[phán đoán]**: khoảng 1 triệu dòng settlement mỗi năm, chia đều ba bảng; xem lại khi đo (§9).

### 6.2 Luật toàn vẹn theo format

| Format | Từ chối cả file (`rejected`) khi | Dòng hỏng (nạp nguyên văn, đếm `bad_row_count`) khi |
|---|---|---|
| Kestrel | tên sai; header khác hợp đồng (`schema_mismatch`); file **không** có hậu tố `_part` mà không kết thúc bằng đúng một dòng `MerchantPayout` hoặc `Net Debit` của `MerchantPayout` ≠ Σ net (Credit − Debit) các dòng còn lại (`truncated`) | sai số cột; số tiền không đọc được; `Commission` và ba cột phí tách cùng có giá trị |
| Heron | tên sai; header khác hợp đồng | sai số cột; số tiền sai số chữ số lẻ theo tiền tệ; `reporting_category` lạ |
| Sao kê | tên sai; header khác hợp đồng | sai số cột; số tiền không đọc được |

- Batch Kestrel chia phần: parser không biết phần nào là cuối, nên kiểm cân bằng ở dbt: `core.settlement_batch` (view) có `batch_complete` = có `MerchantPayout` và cân; dbt test `WARN` khi batch quá hạn một ngày làm việc mà chưa `batch_complete`.
- Parser đọc theo luồng (`csv.reader` trên file mở theo dòng), không nạp cả file vào bộ nhớ: chế độ stress của `05` §16 có file khoảng 2 triệu dòng. Ghi PyIceberg theo lô **[phán đoán]** kích thước lô.

## 7. Phần C: `core` (dbt)

### 7.1 Staging ra `core.settlement_line` v2

- `stg_kestrel_settlement_line`, `stg_heron_settlement_line`: chọn bản hiện hành theo **đơn vị giao** `(connector, ngày trong tên file, part)` với đúng luật của Ibis (spec S6 §4.2), vì mỗi file vẫn là một đợt giao một ngày; `batch_id` là cột riêng (`Batch Number`, `automatic_payout_id`).
- Ánh xạ: Kestrel `Type` → `event_type` (`Settled→settled`, `Refunded→refund`, `Chargeback→chargeback`, `Fee→chargeback_fee`, `ChargebackReversed→chargeback_reversal`, `ReserveAdjustment→reserve_adjustment`, `MerchantPayout→payout`); dấu = Credit − Debit; `fee_*` từ ba cột tách; `net_currency`, `fx_rate` từ file. Heron `reporting_category` → `event_type`; tiền × 10^số lẻ; `source_line_id` = `balance_transaction_id`.
- `settlement_line` = `UNION ALL` ba staging; `stg_settlement_keys` thêm hai nhánh (Lát A §5.4).
- **`core.settlement_batch`** (view) **[chốt sau review chéo]**: một dòng mỗi `(connector, batch_id, currency)` của batch hiện hành, `net_total = Σ net` các dòng không phải payout, `payout_amount` = `−gross_minor` của dòng `payout` nếu connector có dòng payout (Ibis, Kestrel), ngược lại = `net_total` (Heron: báo cáo itemized không có dòng payout, số tiền payout của Stripe là tổng net theo `automatic_payout_id`), `batch_complete` (có payout và `payout_amount = net_total`, hoặc Heron). Thay test `batch_net_equals_payout` hiện có bằng test trên view này.

### 7.2 Đối soát (dùng nguyên cơ chế Lát A §5.3)

- `fx`: dòng USD của Kestrel, `fx_rate` file so với `core.fx_rate` (S8) ngày sự kiện × (1 − 0,01); lệch quá ngưỡng `fx_tolerance` (biến dbt, mặc định 0,0001 tương đối **[phán đoán]**, `02` §6.2 "cấu hình được") ⇒ `matched_with_diff`, `diff_type = fx`.
- `fee_downgrade`: phí lệch **và** capture muộn hơn 48 giờ sau authorize **và** `fee_interchange_minor` = `half_up(expected_interchange_exact × 1,5 [× fx_rate nếu khác tiền tệ])` (cột của `money_event`, Lát A §5.2) ⇒ `diff_type = fee_downgrade`, không phải `fee`.
- Ký quỹ: `reserve_adjustment` là `not_applicable` ở mức dòng; kiểm mức batch ở `core.settlement_batch`. Không sinh `missing_internal`.
- Cut-off UTC: `due_date` của Heron theo `event_date_contract` (Lát A §5.2), nên khớp theo khoá không bị lệch ngày.

### 7.3 `core.bank_statement_line`

- Khử trùng `(file_hash, line_no)`; ép kiểu; `amount_minor` theo số chữ số lẻ; tách `batch_ref` bằng regex theo `counterparty`; nhiều `batch_ref` nối `+` thành mảng; không đọc được ⇒ `ref_status = unreadable`.

### 7.4 `core.recon_bank_batch`

- Một dòng mỗi dòng `core.settlement_batch` có `payout_amount > 0`.
- **`table` dựng lại mỗi run, không partition** **[chốt sau plan-critic]**: khoảng 900 dòng mỗi năm; incremental thì phải thêm nguồn "`pending` quá hạn", và phép ghép theo số tiền có tính toàn cục (một dòng sao kê mới đổi kết quả của batch ngoài tập khoá), nên incremental là over-engineering (`AGENTS.md` quy tắc 5). Lịch sử: so với bản trước theo khoá, ghi dòng đổi trạng thái vào `recon_status_history` với `subject = bank_batch`.
- Trạng thái: `matched`; `amount_diff` (kèm `diff_minor`, ví dụ −11.000); `merged` (một dòng sao kê có nhiều `batch_ref` và số tiền bằng tổng); `pending` (chưa có, `as_of` ≤ ngày quyết toán + 1 ngày làm việc); `missing_in_bank` (quá hạn đó).
- Dòng sao kê `unreadable`: ghép theo `(counterparty, currency, amount_minor)` trong cửa sổ ngày quyết toán ±1 ngày làm việc; khớp duy nhất ⇒ `matched_by_amount`; không duy nhất ⇒ dòng sao kê `unidentified` ở `core.bank_statement_line`.

## 8. Hợp đồng, độ tươi, alert cho mọi nguồn landing

- **Sổ hợp đồng** trong code (`landing/contracts.py` **[phán đoán]**): mỗi nguồn khai báo regex tên file, header hoặc luật toàn vẹn, nhịp giao (`business_day` hoặc `calendar_day`), SLA độ tươi. Đây là cùng bảng điều phối của Lát A §4.1 thêm cột, không thêm tầng mới.
- Lát B **sở hữu** phần độ tươi chung: check độ tươi fraud report của Lát A và `ibis_file_fresh` của S6 được thay bằng check theo nguồn dưới đây.
- **Asset check** độ tươi cho từng nguồn (thay check `ibis_file_fresh` riêng): file mới nhất quá `SLA` theo ảnh chụp `business_calendar` mới nhất ⇒ ERROR; `now` là tham số để test. Ở local dữ liệu giả lập dừng ở quá khứ nên luôn đỏ, như S6.
- **Metric và alert** (`tohaku_lake/metrics.py`, `infra/monitoring/`): `tohaku_landing_last_file_age_seconds{source}`, `tohaku_landing_rejected_total{source,reason}`; alert `TohakuLandingStale`, `TohakuLandingSchemaMismatch`, `TohakuBankBatchMissing`; test `promtool` cho mỗi rule.
- **Tương thích khi nguồn đổi**: header khác ⇒ `rejected` `schema_mismatch` + alert, không tự thích nghi. Đổi hợp đồng là một PR đổi sổ hợp đồng, parser, staging và test cùng lúc.

## 9. Câu hỏi bắt buộc (`AGENTS.md` quy tắc 4)

| Câu hỏi | Trả lời |
|---|---|
| Idempotent | Như Lát A; mỗi model dbt mới có test chạy hai lần liền (`AGENTS.md` quy tắc 7). |
| Chạy lại, backfill | `settle --connectors ... --truncate`; dbt `--full-refresh` vào schema riêng; `region_type` mới **hoặc biểu phí `connector_cost` đổi** (thêm Kestrel, Heron) ⇒ dựng lại theo Lát A §6, vì watermark chỉ theo `source_lsn` CDC nên đổi dữ liệu tham chiếu không lọt tập khoá bị ảnh hưởng **[chốt sau plan-critic vòng 2]**. |
| Dữ liệu đến muộn | File muộn, bản sửa, file gửi lại theo cơ chế `as_of` của Lát A; dòng sao kê đến T+1 nằm trong cửa sổ `pending`. |
| Schema đổi | §8. CDC: cột mới của `payment_attempt` đi qua cơ chế tương thích Avro của S2b; converter mặc định từ chối khoá JSON lạ. |
| Múi giờ | Heron theo UTC qua `day_cutoff_tz`; ký quỹ, D4, `as_of` theo ngày VN. |
| Kiểm chứng | §10. |
| Đáp án độc lập | File và đáp án sinh từ sổ sự kiện, không đọc OLTP hay lake; tỷ giá kỳ vọng ở pipeline lấy từ `core.fx_rate`, simulator lấy từ cache vendor: cùng số gốc nhưng hai đường tính độc lập. |

## 10. Kiểm chứng

1. Test đơn vị: writer và parser từng format (khứ hồi; mỗi luật từ chối và dòng hỏng; đơn vị lớn VND/USD; dấu); custom converter (danh sách cho phép, JSON lạ, NULL); luật khớp biểu phí.
2. Test toàn tuyến `test_settlement_three_connectors_e2e.py`, cửa sổ 2026-01-01 → 2026-06-30 (có đổi markup Heron 03-01, merchant mới 02-01 và 04-01, ký quỹ, D4 18–19/6): A10 trên cả ba connector và mọi loại sự kiện; `fee_downgrade` ở nhóm riêng; dòng USD Kestrel: lệch phí và lệch tỷ giá tách đúng nhóm; ký quỹ, cut-off UTC không bị báo lệch (`05` §10.1); tổng `reserve_adjustment` theo merchant và ngày khớp `reserve_expected.csv`; attempt Heron bị lùi `charged → authorized` (`05` §4.7, `lifecycle.py:453`) có sự kiện `settled` `matched`; `region_type` không NULL với mọi attempt thẻ sau incremental snapshot; file cắt cụt Kestrel `rejected` rồi bản đầy đủ thay; `core.recon_bank_batch` khớp `bank_breaks.csv` và `bank_expected.csv` tuyệt đối; incremental = full-refresh.
3. Privacy: canary của §3.2 trên topic và `raw`.
4. Hiệu năng: đo một run `recon_dbt` trên 12 tháng đủ ba connector; vượt 10 phút ⇒ mở task chuyển `settlement_line` sang incremental (Lát A §5.1).

## 11. Partition và tài nguyên

| Bảng | Vật liệu hoá | Partition |
|---|---|---|
| `raw.kestrel_sdr_line`, `raw.heron_itemized_line`, `raw.bank_statement_line` | append | không |
| `core.bank_statement_line` | table | không |
| `core.recon_bank_batch` | table | không |
| `core.settlement_batch` | view | — |

Compaction bảng `core` theo Lát A §9. **Bảng `raw` của landing** (`ibis_stl_line`, `fraud_report_line`, `kestrel_sdr_line`, `heron_itemized_line`, `bank_statement_line`, `ref_*`) hiện không được `maintenance` đụng tới (vòng lặp chỉ trên bảng CDC, `maintenance.py:139-141`; predicate `raw` lọc theo `kafka_ts`, `:54-57`, bảng landing không có cột này): Lát B thêm layer `landing` với `optimize` theo `ingested_at` của 2 ngày gần nhất và `expire_snapshots` cùng ngưỡng, **không** xoá dữ liệu (`raw` giữ vĩnh viễn, `decisions/009`).

## 12. Rủi ro

- Custom converter đụng lát CDC đang `BLOCKED` và thêm toolchain Java vào chuỗi cung ứng: pin phiên bản và digest image build, checksum phụ thuộc, chạy lại test CDC-01..14 trên `sim_test` và privacy canary; nghiệm thu nguồn thật vẫn chờ.
- Lát A chưa có code; Lát B chỉ bắt đầu khi Lát A có bằng chứng ở `docs/STATUS.md`. Lát A lại dựa trên S6 (`UNVERIFIED`) cho `recon_affected_keys`, `as_of` và landing ingest.
- Khối lượng `settlement_line` gấp khoảng 3 lần Ibis; Trino local có thể thiếu bộ nhớ (S6, Findings).
- Ghép sao kê theo số tiền cho dòng `unreadable` có thể khớp nhầm khi hai batch cùng số tiền; chỉ nhận khớp duy nhất.
- Các luật `[phán đoán]` về phí USD, payout âm, cách ghi "gộp batch" là của ta, không có nguồn.

## 13. Cần xác minh

1. GIẢ ĐỊNH: `CustomConverter` áp được cho cột `jsonb` với plugin `pgoutput` của Debezium 3.3.2, cả trong snapshot và incremental snapshot.
1b. GIẢ ĐỊNH: `AdditionalCardInfo` ở Hyperswitch `1592793` có `card_issuing_country_code` (nếu không, ánh xạ từ tên).
1c. GIẢ ĐỊNH: Stripe tạo một payout cho mỗi tiền tệ; Stripe đặt dispute fee ở dòng `fee` riêng hay trong cột `fee` của dòng `dispute` (nếu là cái sau, dòng `fee` riêng của Heron là lệch có chủ đích, ghi ở `013`).
2. `source_id` có thật trong báo cáo itemized ("The Stripe object to which this transaction is related", https://docs.stripe.com/reports/report-types/payout-reconciliation); đã kiểm ở plan-critic.
3. GIẢ ĐỊNH: cách Adyen quy phí IC++ cho giao dịch ngoại tệ.
4. Phí chargeback Kestrel 10 USD, Heron 15 USD đúng với `03` §4.2.
5. Thời gian một run `recon_dbt` 12 tháng.
6. Bản ghi `op = r` của incremental snapshot có lọt tập khoá bị ảnh hưởng của Lát A không; dung lượng thêm một phiên bản cho mọi attempt ở quy mô production.
7. `test-stack.sh source` chạy được với handoff file tạo local cho `sim_test` (script từ chối CSDL thay thế, `test-stack.sh:17-20`).
8. Converter nhận `__debezium_unavailable_value` thế nào với nguồn thật (local dùng `REPLICA IDENTITY FULL`).

## 14. Quyết định ghi thành file

- `docs/decisions/013-heron-payout-and-bank-statement-grain.md`: Heron một payout mỗi ngày mỗi tiền tệ (thay `05` §7.3), cột `source_id`, dòng `fee` riêng cho phí chargeback của Heron (lệch có chủ đích nếu Stripe khác), sao kê một dòng mỗi `(connector, batch, tiền tệ)` kể cả USD (lệch với `05` §7.4 "amount (VND)", số dòng khoảng 750–900 thay vì 750 ở §16), payout âm không có dòng sao kê, phí IC++ ngoại tệ quy theo `Exchange Rate` của dòng.
- `docs/decisions/014-card-attributes-into-lake.md`: custom converter xuất một mã quốc gia vô hướng từ `payment_method_data`; luật cổng privacy mới cho `jsonb` có converter; điền ngược bằng incremental snapshot; định nghĩa `region_type`; build Java và CI.
- `docs/05` thêm đoạn [bổ sung] trỏ tới `013` ở §7.3, §7.4; không sửa nội dung đã duyệt.

## Findings khi xây

- Task 10, đo bộ nhớ: file Kestrel tổng hợp 2.000.000 dòng nạp qua `ingest_file` (băm theo luồng, kiểm toàn vẹn một lượt, rồi đọc lại lượt hai và ghi PyIceberg theo lô 50.000 dòng) đạt RSS đỉnh khoảng 178 MB (`resource.getrusage`, tiến trình riêng, `append_rows` giả lập); giới hạn trong test là 400 MB (`test_two_million_rows_ingest_under_rss_limit`). Số này chưa gồm bộ nhớ của PyArrow/Iceberg khi ghi thật; đo lại trong Task 15.
- Task 10, cột Heron: `source_id` đặt cuối danh sách cột (sau `card_funding`), tổng 17 cột. Kestrel: 29 cột đúng thứ tự `03` §3.2. Số tiền Kestrel nhận số thập phân có dấu; tổng cân bằng chỉ kiểm khi mọi dòng đọc được số net (có dòng hỏng thì bỏ qua kiểm cân bằng, `batch_complete` của dbt kiểm lại; thiếu `MerchantPayout` cuối file thì vẫn `truncated`).
- **BLOCKED (2026-12-10): spike Debezium 3.3.2 và mọi kiểm `test-stack.sh source`.** Không có `TOHAKU_SOURCE_HANDOFF_FILE`, nên chưa chạy converter với `pgoutput` ở snapshot, streaming, incremental snapshot, và chưa kiểm được GIẢ ĐỊNH §3.1 (converter nhận cột `jsonb` qua SPI). Mới có JUnit và `mvn -B verify` (Docker `maven:3.9-eclipse-temurin-21`). Chưa được dùng converter ở môi trường thật trước khi spike đạt; nếu không đạt thì chuyển T3 qua một sửa spec.
- Xác minh: `card_issuing_country_code` có trong `AdditionalCardInfo` ở Hyperswitch `1592793` (`crates/api_models/src/payments.rs:4231`, cạnh `card_issuing_country` ở dòng 4230), nên không cần bảng ánh xạ tên → mã.
- Converter tự lọc theo `dataCollection()` và `name()` (chỉ `public.payment_attempt.payment_method_data`), ngoài `selector` của connector; đầu ra phải đúng hai chữ cái hoa, ngược lại NULL và tăng bộ đếm.
- Tên thuộc tính `<tên>.selector` của Debezium 3.3 chưa kiểm trên worker thật (BLOCKED như trên).
- Task 3: connector sinh `signal.kafka.topic` = `<topic.prefix>.signal` (không nằm trong `output_topics`). Broker không tự tạo topic, nên `infra/services/kafka/init-topics.sh` phải tạo topic này trước khi áp cấu hình (chưa làm, thuộc Task 4/5; chưa kiểm vì `test-stack.sh source` BLOCKED).
- Task 3: `test_source_overlay.py` có 2 ca fail sẵn ở `feat/money-event-recon` (`docker compose config` lỗi trong môi trường này), không do Lát B.
- **2026-12-15, Task 4–5 (phần không cần nguồn bàn giao):**
  - `money_event.region_type` lấy từ `payment_method_data` (đã qua converter, mã alpha-2): `VN` là `DOMESTIC`, mã khác là `INTERNATIONAL`, NULL thì khớp dòng wildcard.
  - Image Connect thêm stage Maven build jar converter. CI `cdc.yml` thêm job `converter` (`mvn verify`).
  - Type map được sinh lại: chỉ thêm 1 cột. `column_handling` đặt TOAST `fail`.
  - Fixture `payment_attempt.Value.avsc` được thêm tay trường `payment_method_data` (ghi trong README fixture), phải export lại khi có nguồn.
  - Harness test (`_stream_oltp_table`) áp đúng hợp đồng converter bằng SQL.
  - Phát hiện lỗi simulator: settlement Heron (và `plan_settlement` chung) bỏ qua `region_type`, nên luôn tính giá trong nước. Đã sửa, dùng chung `event_cost` với Kestrel.
  - Kết quả `test_dbt_recon_mart.py`: Kestrel khớp đáp án từng sự kiện, trừ 1.052 khoản giảm hạng phí (harness chỉ có phiên bản cuối nên `authorized_at` bằng thời điểm capture; điều kiện "quá 48 giờ" được test có lịch sử ở `test_fee_downgrade_needs_all_three_conditions`) và 2 khoản lệch làm tròn USD.
  - Vẫn **BLOCKED**: spike và `test-stack.sh source`, export lại Avro, kiểm tương thích registry, privacy canary, incremental snapshot điền ngược, digest mới của image trong `versions.lock.json`.
