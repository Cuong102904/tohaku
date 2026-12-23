# simulator — generator dữ liệu giả

Đóng vai **PSP và các acquirer** (hệ thống bên ngoài). Chỉ ghi vào Postgres OLTP và `.data/`. Luật sinh dữ liệu: `docs/05-fake-data-rules.md`. Thiết kế: `docs/superpowers/specs/2026-10-09-data-generator-design.md`.

## Setup (một lần)

```bash
simulator/scripts/fetch_hyperswitch_migrations.sh      # tải migration Hyperswitch v1 về .data/vendor
docker compose -f simulator/compose.yml up -d --wait oltp
docker compose -f simulator/compose.yml exec oltp bash /apply_migrations.sh oltp
docker compose -f simulator/compose.yml exec oltp bash /apply_migrations.sh oltp_test
docker compose -f simulator/compose.yml exec oltp bash /apply_migrations.sh sim_test
uv sync --project simulator
```

| Biến | Giá trị |
|---|---|
| `TOHAKU_OLTP_DSN` | `postgresql://tohaku:tohaku@localhost:55432/oltp` (dữ liệu thật của POC) |
| `TOHAKU_TEST_OLTP_DSN` | `postgresql://tohaku:tohaku@localhost:55432/sim_test` (chỉ dùng cho test; test xóa sạch DB này) |

`oltp_test` là nguồn của CDC lát 2 (`pipelines/ingestion/debezium/`). Sau khi đã tạo slot CDC thì **không** truncate `oltp_test` (kể cả `backfill --truncate`): Debezium bỏ qua TRUNCATE nên Kafka sẽ lệch với DB mà không báo. Muốn làm lại từ đầu thì dùng `tohaku-cdc reset`. Test của simulator chỉ dùng `sim_test`.

## Chạy

```bash
export TOHAKU_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/oltp
uv run --project simulator tohaku-sim backfill --from 2025-10-13 --to 2025-10-20   # thử 1 tuần
uv run --project simulator tohaku-sim check
uv run --project simulator tohaku-sim backfill --truncate                           # đủ 12 tháng, sinh lại từ đầu
```

- Với cửa sổ 1 tuần, kiểm tra `approve_rate` (±1 điểm) có thể FAIL do ngẫu nhiên ở một số seed vì mẫu nhỏ; dung sai này dành cho lần chạy 12 tháng.
- `backfill` từ chối chạy nếu OLTP đã có dữ liệu; thêm `--truncate` để sinh lại từ đầu. Cùng `--seed` và cùng cấu hình thì ra cùng dữ liệu.
- `--to` là ngày **sau** ngày cuối. Sự kiện rơi sau `--to` (ví dụ capture thủ công vài ngày sau) chưa được ghi; lần `--resume` sau sẽ ghi chúng.
- Mỗi giờ mô phỏng là một transaction: DB luôn chứa trọn các giờ, kể cả khi backfill bị ngắt giữa chừng.
- Đáp án ghi vào `.data/answers/`: `run_info.csv`, `expected_stats.json`, `bins.csv`, `demo_orders.csv` (đơn mẫu của từng nhánh vòng đời), `orders_index.csv.gz` (khóa để `trace` tính lại đơn), `run_identity.json` (seed, `config_hash`, `run_from` của lần chạy, dùng khi resume), `event_counts.csv` (số lệnh SQL theo `day,table,op`, ngày theo giờ VN). Nền tảng dữ liệu không bao giờ đọc thư mục này.
- `check` in bảng PASS/FAIL theo `docs/05` §15 (exit code 1 nếu có kiểm tra không đạt) và ghi `.data/answers/summary.md`: một trang tóm tắt dữ liệu có gì.
- `trace` kể lại một đơn kèm lý do từng quyết định, và so với DB nếu có `TOHAKU_OLTP_DSN`:

  ```bash
  uv run --project simulator tohaku-sim trace demo:zombie_auth
  uv run --project simulator tohaku-sim trace pay_XXXXXXXXXXXXXXXXXXXX
  ```

  Các nhánh: `success_no_3ds`, `success_3ds`, `auto_retry_rescued`, `manual_retry_rescued`, `declined_gave_up`, `three_ds_failed`, `three_ds_abandoned`, `manual_capture`, `voided`, `capture_failed`, `zombie_auth`, `hanging_resolved`, `hanging_forever`.

## Chạy tiếp (resume)

```bash
uv run --project simulator tohaku-sim backfill --from 2025-10-01 --to 2025-11-01     # đoạn đầu
uv run --project simulator tohaku-sim backfill --resume --to 2025-11-08              # ghi tiếp tới 2025-11-08
uv run --project simulator tohaku-sim count --from 2025-11-01 --to 2025-11-08        # số lệnh c/u theo bảng
```

- Điểm nối = đầu giờ ngay sau `max(modified_at)` của hai bảng. Vì mỗi giờ commit trọn, mọi giờ trước đó đã đủ; giờ không có event thì không cần ghi.
- Resume sinh lại từ `run_from` (cùng seed nên ra cùng event) nhưng chỉ ghi event từ điểm nối trở đi, nên kết quả bằng một lần chạy liền tới `--to`. Đáp án được ghi lại cho cả khoảng `run_from..--to`.
- Từ chối (exit 2) khi: DB rỗng; thiếu `run_identity.json`; seed, cấu hình hoặc `--from` khác lần chạy đầu; DB có dữ liệu trước `--from`. `--resume` và `--truncate` không dùng chung.
- Nếu DB đã có dữ liệu tới `--to` thì in `nothing to resume` và thoát 0.
- `count` in JSON `{"public.<bảng>": {"c": n, "u": n}}` cho các ngày `[--from, --to)`: số event CDC `c`/`u` kỳ vọng.

## Sổ sự kiện tiền (`answers/money_events/`)

`backfill` ghi thêm sổ sự kiện tiền, mỗi ngày VN một file `answers/money_events/<yyyy-mm-dd>.csv.gz` (gzip `mtime=0`, cùng seed ra cùng byte). Một dòng khi một thực thể **lần đầu** đạt trạng thái tiền (`decisions/012`, spec `2026-12-10-money-event-recon-ibis-fraud-design` §3.1):

| `event_type` | Khi nào | `external_ref` | `amount_minor` |
|---|---|---|---|
| `settled` | attempt lần đầu `charged` (không phải `manual_multiple`); hoặc `captures` lần đầu `charged` | `connector_transaction_id`; `connector_capture_id` | `+amount` |
| `refund` | refund lần đầu `success` | `connector_refund_id` | `−refund_amount` |
| `chargeback`, `chargeback_fee` | dispute lần đầu ở `dispute_stage = dispute` | `connector_dispute_id` | `−dispute_amount`; `0` |
| `chargeback_reversal` | dispute lần đầu `dispute_won` | `connector_dispute_id` | `+dispute_amount` |
| `dispute_opened` | dispute được tạo (không phải sự kiện tiền) | `connector_dispute_id` | `0` |

Attempt đi qua `merchant_connector_account` có `test_mode = true` không vào sổ. `parent_ref` là `connector_transaction_id` của attempt gốc. Sổ là **đáp án**: pipeline không đọc.

`.data` sinh trước khi có sổ, hoặc khi chỉ cần sổ mà không ghi lại OLTP:

```bash
uv run --project simulator tohaku-sim money-log --answers-dir .data/answers   # kiểm run_identity.json; không cần Postgres
```

Đo (2026-12-10, máy 4 vCPU): 30 ngày đầu cửa sổ, khoảng 81 nghìn dòng, 4,7 MB nén, 22 giây.

`answers/duplicate_charges.csv`: một dòng mỗi cặp double charge (`05` §4.7) mà engine tạo.

## Xuất settlement và bảng tham chiếu (`settle`)

Chạy sau `backfill` để sinh file settlement Ibis (`STL`) và ảnh chụp bảng tham chiếu vào thư mục landing:

```bash
uv run --project simulator tohaku-sim settle                                     # dùng $TOHAKU_OLTP_DSN, ghi vào .data/landing/
uv run --project simulator tohaku-sim settle --landing-dir .data/landing --truncate
```

- Tham số: `--landing-dir` (mặc định `.data/landing`), `--answers-dir` (mặc định `.data/answers`), `--seed` (mặc định `42`; dùng luồng RNG `Domain.SETTLE` tách riêng khỏi `backfill`), `--dsn` (mặc định `$TOHAKU_OLTP_DSN`), `--truncate`, `--all-deliveries` (giữ mọi lần giao ở `ibis/dNNNN_<kind>/STL-...` thay vì ghi đè file trùng tên, dùng cho test toàn tuyến để kiểm tra cả file cắt cụt, gửi lại và bản sửa).
- Nếu thư mục landing của connector đã có file mà không truyền `--truncate`, lệnh từ chối (exit `2`). Khi có `--truncate`, lệnh xóa `landing/<connector>/`, `answers/settle/<connector>/` (gồm `recon_breaks.csv`, `file_events.csv`, `settlement_expected.csv.gz`, `scenarios.csv`, `fee_expected.csv`, và `reserve_expected.csv` với Kestrel), `landing/bank_statement/` và `answers/settle/bank/`, giữ nguyên đáp án của `backfill`.

### Bộ mã sự kiện Ibis (`EVENT_CODES`, nhãn giả lập)

Theo `docs/03` §3.2 (`OQ-03-04`), danh sách T-code thật của PayPal chưa kiểm chứng nên Ibis dùng bộ mã tự đặt (nhãn **giả lập**):

| Sự kiện | Mã `transaction_event_code` | Chiều mặc định |
|---|---|---|
| `payment` | `I0001` | `CR` |
| `payout` | `I0400` | `DR` |

### Hợp đồng landing và đáp án của `settle`

| Đường dẫn | Nội dung |
|---|---|
| `landing/ibis/STL-<yyyymmdd>.<NN>.002.CSV` | File settlement Ibis theo ngày quyết toán (`NN` = `01`, `02`); ghi nguyên tử qua file `.tmp`, `mtime` = thời điểm giao UTC (`delivered_at`, mặc định 06:00 giờ VN ngày quyết toán; file trễ/sửa có `mtime` sau). Số tiền minor unit không dấu; phí làm tròn half-up theo `connector_cost`. |
| `landing/reference/connector_cost/connector_cost_<yyyymmdd>.csv` | Ảnh chụp đầy đủ các dòng SCD2 của Ibis (`connector, card_scheme, region_type, card_funding, expected_fee_pct, expected_fixed_fee_minor, currency, settlement_delay_days, effective_from, effective_to, data_origin`). |
| `landing/reference/business_calendar/business_calendar_<yyyymmdd>.csv` | Lịch ngày làm việc VN phủ `2025-10-01` → `2026-12-31` (`date, is_business_day, holiday_name, data_origin`). |
| `answers/settle/<connector>/recon_breaks.csv`, `file_events.csv`, `settlement_expected.csv.gz`, `scenarios.csv` | Đáp án đối soát và sự kiện file cho từng connector (`ibis`, `kestrel`, `heron`); nền tảng dữ liệu không đọc thư mục này. |
| `answers/settle/<connector>/fee_expected.csv` | Đáp án GMV, chi phí, doanh thu và biên lợi nhuận cho cả 3 connector (`ibis`, `kestrel`, `heron`) theo ngày VN × merchant × card network × currency (`date_vn`, `merchant_id`, `connector`, `card_network`, `currency`, `gmv_minor`, `expected_cost_minor`, `file_cost_minor`, `file_attempts`, `file_cost_currency`, `expected_revenue_minor`, `expected_margin_minor`), theo `docs/06`. Loại trừ merchant `is_test` (SCD2). `expected_cost_minor`, `expected_revenue_minor` và `expected_margin_minor` luôn tính theo tiền tệ giao dịch; `file_cost_minor` theo `file_cost_currency` (`VND` với Kestrel, còn lại theo tiền tệ giao dịch). |

### Vector làm tròn phí Kestrel (Lát A §5.2, Lát B §5.1)

Thứ tự: tổng, interchange, scheme mỗi thành phần tính chính xác ở tiền tệ giao dịch, nhân `Exchange Rate` của dòng (USD, tính từ cent), làm tròn half-up; `markup = tổng − interchange − scheme` (phí cố định và phần lẻ dồn vào đây). Test `test_kestrel_sdr.py` và macro dbt dùng cùng bảng.

| Dòng | Gross | `Exchange Rate` | Tổng | Interchange | Scheme | Markup |
|---|---|---|---|---|---|---|
| Visa credit, DOMESTIC, VND | 1.000.000 | không | 20.200 | 15.500 | 1.200 | 3.500 |
| như trên, `fee_downgrade` (interchange × 1,5) | 1.000.000 | không | 27.950 | 23.250 | 1.200 | 3.500 |
| Visa debit, DOMESTIC, VND | 33.333 | không | 1.090 | 450 | 40 | 600 |
| Visa credit, INTERNATIONAL, USD (`fx_fee_pct` 0,50 vào markup) | 10.000 cent | 25000,0000 | 85.500 VND | 38.750 | 24.250 | 22.500 |

### Hợp đồng file Kestrel (`landing/kestrel/`)

`settlement_detail_report_<YYYY-MM-DD>.csv` (ngày quyết toán; ngày chia phần thêm `_part<N>` trước `.csv`), CSV phẩy, header 29 cột của `docs/03` §3.2, không có dòng tổng. Số tiền là số nguyên minor unit; cột net luôn VND; `Creation Date` dạng `YYYY-MM-DDTHH:MM:SSZ` (UTC). Mỗi ngày quyết toán là một `Batch Number` (đếm tăng theo ngày có file, dùng chung cho các phần); `MerchantPayout` ở cuối phần cuối, `Gross Debit` = `Net Debit` = Σ net các dòng khác.

## Test

```bash
uv run --project simulator pytest simulator/tests -v
```

Test tích hợp tự bỏ qua nếu chưa đặt `TOHAKU_TEST_OLTP_DSN`.

## Kết quả đo (lát 1)

| Mục | Giá trị |
|---|---|
| Ngày đo | 2026-10-13 |
| Cửa sổ | 2025-10-01 → 2026-10-01, seed 42 |
| `payment_intent` | 1263878 |
| `payment_attempt` | 1363920 |
| Thời gian backfill | 25 phút 6 giây (1506 s trong lệnh; mục tiêu của `05` §13.2: dưới 2 giờ cho toàn bộ dữ liệu) |
| `tohaku-sim check` | tất cả PASS |
| Số đơn theo nhánh | xem bảng dưới |

Ghi chú: (1) số đơn (`payment_intent`, khoảng 1,26 triệu) cao hơn ước lượng của `05` §16 (khoảng 1,1 triệu) chừng 15% do các hệ số mùa vụ, ngày lương và tăng trưởng 1%/tháng. (2) Số attempt trên mỗi đơn đo được là 1,08 (1.363.920 / 1.263.878), thấp hơn ≈ 1,25 ở `05` §2; đó là hệ quả của các tỷ lệ ở §4.6 (≈ 85% được duyệt, 60% tự retry, 25% retry thủ công), nên tổng attempt chỉ gần ước lượng §16 vì số đơn cao hơn 15%. (3) Đơn zombie_auth đo được 5.243 trong 12 tháng, cao hơn ước lượng 3.500–4.000/năm ở §4.7. Ba điểm này ghi ở `05` §18, `OQ-05-07`.

Số đơn theo nhánh vòng đời (từ `.data/answers/summary.md`):

| nhánh | số đơn | tỷ trọng |
|---|---|---|
| success_no_3ds | 263024 | 0.2081 |
| success_3ds | 608389 | 0.4814 |
| auto_retry_rescued | 31906 | 0.0252 |
| manual_retry_rescued | 20064 | 0.0159 |
| declined_gave_up | 149062 | 0.1179 |
| three_ds_failed | 34935 | 0.0276 |
| three_ds_abandoned | 30580 | 0.0242 |
| manual_capture | 105334 | 0.0833 |
| voided | 10418 | 0.0082 |
| capture_failed | 2605 | 0.0021 |
| zombie_auth | 5243 | 0.0041 |
| hanging_resolved | 1628 | 0.0013 |
| hanging_forever | 690 | 0.0005 |
