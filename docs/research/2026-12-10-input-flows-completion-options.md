# Hoàn thiện mọi luồng dữ liệu đầu vào tới lớp `core`: các phương án

- Ngày: 2026-12-10
- Trạng thái: bản đề xuất, đang review chéo (vòng 0)
- Mục đích: chốt cách chia việc và các quyết định kiến trúc trước khi viết 2 spec và 2 plan, để mọi nguồn đầu vào `docs/03` và `docs/05` §7 đi vào ETL tới lớp `core`, **dừng trước** data mart (KPI, dashboard).

## 1. Hiện trạng và khoảng trống (đối chiếu code ở `a778013`)

| # | Đầu vào (`docs/03`, `docs/05`) | Đã có | Còn thiếu |
|---|---|---|---|
| G1 | File Kestrel (kiểu Adyen) | Mã giao dịch Kestrel trong OLTP (`world/connectors.py`) | Writer simulator, parser landing, bảng `raw`, staging dbt |
| G2 | File Heron (kiểu Stripe) | Như trên | Như trên, thêm luật cut-off UTC, đơn vị lớn, payout theo merchant |
| G3 | Dòng sau capture trong file: refund, chargeback, phí chargeback, hoàn chargeback, ký quỹ (Kestrel), payout | Ibis chỉ có `I0001` thanh toán, `I0400` rút tiền (`writers/ibis_stl.py:39`); OLTP đã có `refund`, `dispute`, `captures` | Simulator sinh dòng; parser và staging ánh xạ `event_type` |
| G4 | `connector_cost` của Kestrel, Heron; luật merchant mới T+7 | `connector_cost` chỉ có Ibis (`world/connector_cost.py:37`); `merchant_profile.onboarded_on` đã ở `core` | Biểu phí 2 connector, đổi markup Heron 2026-03-01, phí chargeback, ngày đến hạn T+7 |
| G5 | Lỗi cài cho 3 connector: lệch tỷ giá (Kestrel), D3, D4, `fee_downgrade`, file cắt cụt Kestrel, `_part<N>`, `unit_x100` Ibis | Ibis: 6 loại lỗi đối soát, 6 loại lỗi file | Phần còn lại |
| G6 | Sự kiện tiền nội bộ: capture (bảng `captures` khi có), refund `success`, chargeback | `recon_capture_event` lấy attempt `charged` đầu tiên của Ibis | Model chung cho cả 3 loại sự kiện, 3 connector |
| G7 | Fraud report (`docs/05` §7.4) | Không có | Toàn bộ: generator, landing, `raw`, `core` |
| G8 | Sao kê ngân hàng (`docs/05` §7.4) | Không có | Toàn bộ, kèm đáp án `bank_breaks` |
| G9 | Hợp đồng dữ liệu cho từng nguồn mới (header, kiểu, tương thích), độ tươi theo connector, alert | Có cho Ibis và nguồn 3 | Cho G1, G2, G7, G8 |

Nguồn 1 (OLTP, 13 bảng) và nguồn 3 (tham chiếu) đã đủ đường vào `core`, không nằm trong việc này, trừ phần mở rộng `connector_cost` (G4).

**Nguyên nhân gốc** của khoảng trống: lát S6 cố ý chỉ làm một connector, một loại sự kiện (spec `2026-11-13-recon-ibis-capture-design.md` §1, **[chốt]**) để lộ các quyết định chung trước khi nhân lên. Hợp đồng chung đã có sẵn chỗ để mở rộng: `core.settlement_line` theo `docs/03` §3.3, "bộ đọc Kestrel, Heron sau này chỉ thêm một model staging ra cùng cột" (spec S6 §5.1). Vì vậy việc này chủ yếu là **nhân lên theo hợp đồng có sẵn**, cộng 2 nguồn chưa từng có (G7, G8) và mở rộng khoá đối soát từ capture sang mọi loại sự kiện.

## 2. Ranh giới "tới trước data mart"

Trong phạm vi: simulator sinh đầu vào và đáp án; landing → `raw`; `raw` → `core` (chuẩn hoá, khử trùng, chọn bản hiện hành, ép kiểu, quy ước dấu); bảng `core` đủ khoá và cột để mart tính được mọi KPI `RECON-*`, `FEE-*`, `DISP-*` mà không đọc lại `raw`; đối soát mức dòng (`recon_*`) vì nó đã là lớp `core` theo `decisions/010` và là cách duy nhất kiểm độ đúng của nguồn 2 bằng đáp án (`AGENTS.md`: "độ đúng của đối soát và phí được kiểm bằng đáp án của simulator").

Ngoài phạm vi: model `marts.*`, KPI tổng hợp, dashboard, tỷ lệ kiểu VAMP, ngưỡng DISP-02, chi phí ước tính FEE-02.

## 3. Các câu hỏi thiết kế cần chốt

### Q1. Chia việc thành 2 spec thế nào

| Phương án | Cách chia | Ưu | Nhược |
|---|---|---|---|
| **P1. Giữ nguyên** | Không làm, chờ nhu cầu mart | Không tốn gì | Bài toán 2, 3, 4 không có đủ đầu vào; mart sau đó phải đợi |
| **P2. Theo họ nguồn** | **Spec A:** nguồn 2 đủ 3 connector × mọi loại sự kiện (G1–G6), `connector_cost` đủ, đối soát tổng quát hoá. **Spec B:** nguồn bổ sung fraud report và sao kê ngân hàng (G7, G8), đối soát batch ↔ sao kê (3 bên) ở mức dòng, hợp đồng và độ tươi chung (G9) | Mỗi spec đi trọn một đường dọc, kiểm được bằng đáp án riêng; B phụ thuộc A ở `batch_id` nhưng không đổi A | Spec A lớn (3 format × 6 loại sự kiện + đổi khoá đối soát) |
| **P3. Theo lớp** | **Spec A:** simulator + landing → `raw` cho cả 5 loại file. **Spec B:** `raw` → `core` + đối soát | Mỗi spec gọn về kỹ năng | Spec A không có kiểm chứng đầu-cuối; trái nguyên tắc lát mỏng dọc của `006`; lỗi hợp đồng chỉ lộ ở spec B |
| **P4. Theo chiều sự kiện** | **Spec A:** Kestrel + Heron chỉ capture (nhân bản lát Ibis). **Spec B:** mọi sự kiện sau capture cho 3 connector + fraud report + sao kê | A rủi ro thấp, lặp lại mẫu đã chạy | Đổi khoá đối soát dồn sang B; B quá lớn và trộn hai họ nguồn; A rồi phải sửa lại khi B đổi khoá |

**Khuyến nghị: P2.** Lý do: thay đổi rủi ro nhất là tổng quát khoá đối soát từ `(connector, connector_transaction_id)` sang `(connector, event_type, external_ref)`; nó phải làm cùng lúc với lần đầu có nhiều loại sự kiện, không làm hai lần. G7, G8 độc lập về format và đáp án, chỉ dựa vào `batch_id` mà spec A cung cấp.

### Q2. Bảng `raw` cho các format CSV mới

| Phương án | Cách hoạt động | Chi phí vận hành | Rủi ro dữ liệu | Độ phức tạp |
|---|---|---|---|---|
| **R1. Mỗi format một bảng, cùng hình dạng** `raw.<format>_line(file_hash, file_name, line_no, raw_line, field_count, fields array<varchar>, ingested_at)` (giữ mẫu `raw.ibis_stl_line`) | Parser Python kiểm toàn vẹn theo format rồi ghi | 4 bảng mới (`kestrel_sdr_line`, `heron_payout_line`, `fraud_report_line`, `bank_statement_line`) | Thấp; schema đổi của một nguồn không đụng nguồn khác | Thấp, lặp mẫu có sẵn |
| **R2. Một bảng chung** `raw.landing_line` có cột `format` | Như R1 nhưng gộp | 1 bảng | Header đổi của một nguồn lẫn vào bảng chung; khó đặt quyền và giữ dữ liệu theo nguồn | Thấp |
| **R3. Dùng tính năng sẵn có: Trino Hive connector đọc CSV trên bucket** (bảng ngoài) | Không có parser Python; dbt đọc thẳng | Thêm catalog Hive + metastore (Trino Hive connector cần metastore hoặc Glue) | File gửi lại, file cắt cụt, footer phải kiểm trong SQL; mất dấu "đã nhận gì" bất biến của `raw` (`009`) | Cao: thêm thành phần hạ tầng mới |
| **R4. Ép kiểu ngay trong parser** (raw có cột kiểu) | Parser trả cột đã ép | Như R1 | Dòng hỏng không còn nguyên văn ở `raw`, trái `009` | Trung bình |

**Khuyến nghị: R1.** `docs/decisions/009` định nghĩa `raw` là nguyên văn; mẫu `ibis_stl_line` đã chạy xanh A10; R3 thêm metastore là thành phần mới mà `006` chưa chọn.

### Q3. Mô hình sự kiện tiền nội bộ và khoá đối soát

| Phương án | Cách hoạt động | Rủi ro |
|---|---|---|
| **K1. Giữ nguyên** `recon_capture_event` khoá `(connector, connector_transaction_id)`, thêm `recon_refund_event`, `recon_chargeback_event` riêng, mỗi loại một bộ `recon_internal_*` | Không đổi bảng đang chạy | 3 bộ bảng, `recon_affected_keys` nhân 3; KPI-RECON-01 phải `UNION` ở mart |
| **K2. Một model `core.money_event`** khoá `(connector, event_type, event_ref)`; `event_ref` = `connector_capture_id` (capture nhiều lần) hoặc `connector_transaction_id` (capture), `connector_refund_id` (refund), `connector_transaction_id` của giao dịch gốc (chargeback, reversal, phí chargeback). `recon_internal` và `recon_file_line` đổi khoá theo đó; dựng lại bằng `--full-refresh` một lần, lịch sử cũ giữ nguyên với `subject_key` mới được ánh xạ | Một lần chuyển đổi bảng đang có dữ liệu: cần runbook và test chuyển đổi |
| **K3. Đối soát theo số tiền tổng theo batch** (không ghép từng dòng) | Đơn giản | Không đáp ứng `02` §6.1 và A10 mức dòng; loại |

**Khuyến nghị: K2.** `02` §6.1 định nghĩa khoá là `connector + mã tham chiếu + loại sự kiện`, đúng hình dạng K2. Khoá theo `event_type` cũng đúng với điều kiện tính lại theo khoá hiện có (spec S6 §5.5: trạng thái chỉ phụ thuộc dòng cùng `(connector, external_ref, event_type)`).

GIẢ ĐỊNH (cần kiểm ở spec): Kestrel ghi `Modification Reference` = `connector_refund_id` cho refund (`docs/03` §3.2); Heron và Ibis trỏ refund/chargeback về giao dịch gốc (`charge_id`, `paypal_reference_id`), nên khoá refund của Heron và Ibis phải là `(connector, 'refund', connector_transaction_id gốc)` cộng thứ tự refund khi một đơn có 2 refund một phần (`docs/05` §5). Đây là điểm dễ sai nhất.

### Q4. `settlement_line` dựng lại toàn bộ hay incremental

| Phương án | Ghi chú |
|---|---|
| **S1. Giữ `table` dựng lại mỗi run** | Ba connector cả năm khoảng 1 triệu dòng (`05` §16); spec S6 §8 đã ghi rủi ro này |
| **S2. Incremental `merge` theo `(file_name, line_no)`** với tập batch bị ảnh hưởng | Thêm một nguồn sai lệch im lặng; cần thêm vào `recon_verify_job` |
| **S3. Giữ S1, đặt ngưỡng đo** trong plan: nếu một run `recon_dbt` trên dữ liệu 12 tháng vượt ngưỡng (ví dụ 10 phút trên stack local `3g`) thì chuyển S2 trong một task riêng | |

**Khuyến nghị: S3.** Không thêm cơ chế khi chưa đo (`AGENTS.md` quy tắc 5).

### Q5. Đối soát sao kê ngân hàng (G8) có thuộc phạm vi

`docs/05` §7.4 ghi KPI của hai nguồn bổ sung "chưa có trong `02`, làm ở giai đoạn sau". Hai lựa chọn: (a) chỉ nạp tới `core.bank_statement_line`, `core.fraud_report` (chuẩn hoá, giải mã `batch_id` từ `description`); (b) thêm `core.recon_bank_batch` ghép batch ↔ khoản tiền về, đo bằng `bank_breaks`.

**Khuyến nghị: (b) ở mức ghép batch**, vì không có phép ghép thì không kiểm được độ đúng của bước giải mã `description` bị cắt và của "hai batch gộp một khoản"; KPI tổng hợp vẫn để mart.

## 4. Rủi ro chung đã biết

- S1, S3, S4, S6, S8 đang `UNVERIFIED` (`docs/STATUS.md`); S2 `BLOCKED`. Spec mới dựa trên S6 và S8; phải nêu rõ và yêu cầu chạy lại test tích hợp của S6 sau khi đổi khoá.
- Tài nguyên Trino local `mem_limit` 2–3g đã chạm giới hạn ở S6 (spec S6, Findings); ba connector nhân khối lượng lên khoảng 3 lần.
- Đáp án phải độc lập: file sinh từ sổ sự kiện của simulator (`05` §13.3), không đọc lại từ lake.

## 5. Lịch sử review chéo

### Vòng 1 (reviewer độc lập)

- Chọn Q2 = R1 kèm bảng điều phối parser theo thư mục; `raw.landing_file.connector` cho phép NULL với nguồn không phải connector; `recon_affected_keys` phải lấy khoá từ staging, không đọc vị trí cột raw của Ibis (`recon_affected_keys.sql:65`).
- Chọn Q3 = K2 sửa: `event_ref` là **mã phía connector của chính sự kiện** (`connector_refund_id`, `connector_dispute_id`, `connector_capture_id`), thêm `parent_ref = connector_transaction_id`. Bỏ ý "giao dịch gốc + thứ tự refund" vì thứ tự trượt khi có refund `failure`, file muộn, bản sửa.
- Q4 = S3 nhưng "batch hiện hành" phải định nghĩa lại theo format (Heron nhiều batch trong một file). Q5 = (b) sau khi giải mâu thuẫn Heron payout ↔ sao kê.
- Phát hiện: `settle` đọc OLTP (`settle/plan.py:17`), trái `05` §13.3; mã refund cùng kiểu cho 3 connector (`post_capture.py:136`); file Heron theo `03` không có mã refund/dispute; chưa có bộ sinh gian lận `05` §11.2; `recon_file_line` gắn `duplicate` theo rank nên ghép nhiều-một báo nhầm; join `connector_cost` cứng `region_type IS NULL`.
- **Đề xuất hướng mới P5 "khoá trước, format sau".**
- Khẳng định bị người điều phối bác: "`captures` không có `modified_at`" sai, `_emit` luôn gắn (`lifecycle.py:158`).

### Vòng 2 (reviewer độc lập, so P2/P4/P5)

- **Đề xuất P6** = P5 + bắt buộc chuyển `settle` sang sổ sự kiện tiền của engine trong Spec A, Task 0 chạy lại test S6 làm mốc, chốt hợp đồng `core.settlement_line` đủ cột 3 connector ngay trong A; Spec B = Kestrel, Heron, sao kê; fraud report sang Spec C.
- Chốt: Heron một `automatic_payout_id` mỗi ngày cho tài khoản PSP (khớp sao kê "một dòng = một batch"); Heron thêm `source_id`; `duplicate` = rank > 1 trên `(connector, event_type, event_ref)` sau khi chọn batch hiện hành.
- Rủi ro mới: sự kiện nội bộ phải lấy từ lịch sử CDC (lần đầu đạt trạng thái); capture nhiều lần làm ánh xạ `subject_key` mơ hồ; `05` thiếu luật phí và tỷ giá cho dòng refund/chargeback; đáp án cần `schema_version`; sự kiện nội bộ đến muộn phải kích hoạt tính lại; full-refresh chuyển đổi phải chia đoạn.

### Vòng 3 (trọng tài, so P2/P5/P6 dưới ràng buộc "đúng 2 spec, đưa hết đầu vào")

- P6 bỏ fraud report ra ngoài nên vi phạm ràng buộc. **Đề xuất P7** = P6 + bộ sinh "fraud ground truth tối thiểu" trong Spec A: tập gian lận F = đơn có dispute lý do `is_fraud` (`world/dispute_reasons.py`) ∪ tập "gian lận không dispute" chọn bằng stream RNG riêng; 70% đơn của F có report, 5–60 ngày sau capture, trước ngày mở dispute; đáp án `fraud_labels` gắn `fraud_kind = minimal`. Bộ sinh gian lận DS đầy đủ (`05` §11.2, D7, D8) để giai đoạn DS; khi đó chỉ thay cách chọn F, hợp đồng file giữ nguyên.
- Không đổi định dạng mã connector trong OLTP: `{txn}_r…`, `{txn}_c{n}`, `cdsp_…` đã duy nhất; đổi chỉ làm mất bằng chứng S1, S7.
- Sổ sự kiện tiền ghi qua `run_backfill(on_event=…)`, thấy mọi sự kiện kể cả khi resume (`engine.py:143-168`); thêm lệnh dựng lại sổ cho `.data` có sẵn bằng `_NoopSink` (`engine.py:109`).
- Chuyển khoá không ánh xạ `subject_key` cũ: chưa go-live, không có lịch sử thật; dựng lại theo chuỗi `as_of` tăng dần.

### Người điều phối kiểm thêm

- Khoảng trống cả ba vòng bỏ sót: lake **không có quốc gia phát hành thẻ**. Nó chỉ nằm trong `payment_attempt.payment_method_data` (JSONB, chứa cả `last4`, BIN, hạn thẻ), bị loại ở `column-policy.yaml:709`. Spec S8 đã hoãn việc này "tới spec Bài toán 3" (`2026-12-03-reference-data-source-3-design.md:139`). Không có nó thì phí kỳ vọng theo `region_type` của Kestrel/Heron và `merchant_pricing` không tính được, A10 báo nhầm lệch phí với thẻ quốc tế. `card_funding` thì đã có qua `payment_method_type` (`lifecycle.py:300`).

## 6. Quyết định cuối: P7

**Spec A** `2026-12-10-money-event-recon-ibis-fraud-design.md`: sổ sự kiện tiền làm nguồn đáp án; hợp đồng `core.settlement_line` v2 và `connector_cost` v2 đủ cho 3 connector; `core.money_event` từ lịch sử CDC; khoá đối soát `(connector, event_type, external_ref)`; Ibis đủ loại sự kiện (refund, chargeback, phí chargeback, hoàn chargeback, payout theo tiền tệ) và câu chuyện D3; fraud report tối thiểu đi trọn tới `core.fraud_report`; bảng điều phối landing. Quyết định mới: `011` (khoá đa sự kiện), `012` (sổ sự kiện tiền và fraud ground truth tối thiểu).

**Spec B** `2026-12-10-kestrel-heron-bank-statement-design.md`: thuộc tính thẻ không nhạy cảm vào lake (`region_type`); `connector_cost` Kestrel/Heron; file Kestrel (IC++, tỷ giá, ký quỹ, `fee_downgrade`, D4, cắt cụt, `_part`), file Heron (cut-off UTC, đơn vị lớn, `source_id`, một payout mỗi ngày), sao kê ngân hàng và `core.recon_bank_batch`; hợp đồng, độ tươi, alert cho mọi nguồn landing. Quyết định mới: `013` (Heron payout và `source_id`, payout và sao kê theo tiền tệ, luật phí/tỷ giá dòng refund, chargeback), `014` (thuộc tính thẻ vào lake).

Phụ thuộc: B dựa trên hợp đồng và khoá của A; A không phụ thuộc B. Ngoài phạm vi của cả hai: data mart, KPI, bộ sinh gian lận DS đầy đủ (§11.2, D7, D8, D2 đã có ở OLTP), D8.

## 7. Review sau khi viết spec và plan

| Tài liệu | Người review | Kết luận | Đã sửa |
|---|---|---|---|
| Spec A | plan-critic | REVISE | giá trị connector của tham chiếu; tiến hoá schema `raw` bằng `union_by_name`; lọc sandbox; luật phiên bản đầu dựa trên `capture_method` (bỏ `retracted`); phạm vi connector; cửa sổ e2e; khoá rng; quét `unknown_source` |
| Plan A | plan-critic | REVISE | gộp Task 8+9; `recon_run` `on_schema_change`; loại `tag:fraud` khỏi `lake_dbt`; compaction `core` cụ thể; quy tắc 7; 0 skipped và DSN; dùng `test_dbt_schedule.py` |
| Spec B | plan-critic | REVISE | điền ngược bằng incremental snapshot; thiết kế lại cổng privacy và build Java; converter xuất một giá trị vô hướng; `fee_currency`; đáp án theo thư mục connector; `recon_bank_batch` là bảng |
| Cả 4 | review chéo | REVISE (2 BLOCKER, 3 MAJOR) | dấu payout (`payout_amount = −gross_minor`); Heron không có dòng payout (`settlement_batch`, Σ net); một thứ tự làm tròn và vector dùng chung; bố cục đáp án chốt ở A; `expected_interchange_exact` cho `fee_downgrade`; B sở hữu độ tươi; compaction bảng `raw` landing; double charge; `dq_planted` ngoài phạm vi |
| Plan B (+ Spec B) | plan-critic | REVISE (1 BLOCKER, 5 MAJOR) | `reconcile.py` và canary hỏng khi include cột có converter; lệnh `gen-type-map.py` đầy đủ, `column_handling.yml` khai `toast`; kiểm tương thích bằng `test_registry_ddl.py`; cấu hình signal Kafka ở Task 3 và test incremental snapshot thật; dựng lại `money_event` sau khi thêm biểu phí; Dockerfile multi-stage, converter "incubating"; ca hai lần liền có tên theo quy tắc 7; điều kiện bắt đầu S6, S8 và biến môi trường của `test-stack.sh source` |

Phương án khác do plan-critic Plan B đưa ra (chưa chọn): tách Lát B thành B1 (converter, cổng privacy, snapshot) và B2 (file Kestrel/Heron, sao kê). Không chọn vì người dùng yêu cầu 2 spec. Thay vào đó, Task 0 của Plan B cho phép làm Task 6–15 khi phần CDC bị `BLOCKED` (`region_type` NULL khớp dòng wildcard). Đổi lại, độ đúng phí của thẻ quốc tế chưa được chứng minh cho tới khi Task 2–5 xong.
