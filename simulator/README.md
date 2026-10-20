# simulator — generator dữ liệu giả

Đóng vai **PSP và các acquirer** (hệ thống bên ngoài). Chỉ ghi vào Postgres OLTP và `.data/`. Luật sinh dữ liệu: `docs/05-fake-data-rules.md`. Thiết kế: `docs/superpowers/specs/2026-10-09-data-generator-design.md`.

## Setup (một lần)

```bash
simulator/scripts/fetch_hyperswitch_migrations.sh      # tải migration Hyperswitch v1 về .data/vendor
docker compose -f simulator/compose.yml up -d --wait oltp
docker compose -f simulator/compose.yml exec oltp bash /apply_migrations.sh oltp
docker compose -f simulator/compose.yml exec oltp bash /apply_migrations.sh oltp_test
uv sync --project simulator
```

| Biến | Giá trị |
|---|---|
| `TOHAKU_OLTP_DSN` | `postgresql://tohaku:tohaku@localhost:55432/oltp` (dữ liệu thật của POC) |
| `TOHAKU_TEST_OLTP_DSN` | `postgresql://tohaku:tohaku@localhost:55432/oltp_test` (chỉ dùng cho test; test xóa sạch DB này) |

## Chạy

```bash
export TOHAKU_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/oltp
uv run --project simulator tohaku-sim backfill --from 2025-10-13 --to 2025-10-20   # thử 1 tuần
uv run --project simulator tohaku-sim check
uv run --project simulator tohaku-sim backfill --truncate                           # đủ 12 tháng, sinh lại từ đầu
```

- Với cửa sổ 1 tuần, kiểm tra `approve_rate` (±1 điểm) có thể FAIL do ngẫu nhiên ở một số seed vì mẫu nhỏ; dung sai này dành cho lần chạy 12 tháng.
- `backfill` từ chối chạy nếu OLTP đã có dữ liệu; thêm `--truncate` để sinh lại từ đầu. Cùng `--seed` và cùng cấu hình thì ra cùng dữ liệu.
- `--to` là ngày **sau** ngày cuối. Sự kiện rơi sau `--to` (ví dụ capture thủ công vài ngày sau) không được ghi.
- Đáp án ghi vào `.data/answers/`: `run_info.csv`, `expected_stats.json`, `bins.csv`, `demo_orders.csv` (đơn mẫu của từng nhánh vòng đời), `orders_index.csv.gz` (khóa để `trace` tính lại đơn). Nền tảng dữ liệu không bao giờ đọc thư mục này.
- `check` in bảng PASS/FAIL theo `docs/05` §15 (exit code 1 nếu có kiểm tra không đạt) và ghi `.data/answers/summary.md`: một trang tóm tắt dữ liệu có gì.
- `trace` kể lại một đơn kèm lý do từng quyết định, và so với DB nếu có `TOHAKU_OLTP_DSN`:

  ```bash
  uv run --project simulator tohaku-sim trace demo:zombie_auth
  uv run --project simulator tohaku-sim trace pay_XXXXXXXXXXXXXXXXXXXX
  ```

  Các nhánh: `success_no_3ds`, `success_3ds`, `auto_retry_rescued`, `manual_retry_rescued`, `declined_gave_up`, `three_ds_failed`, `three_ds_abandoned`, `manual_capture`, `voided`, `capture_failed`, `zombie_auth`, `hanging_resolved`, `hanging_forever`.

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
