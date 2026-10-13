# simulator — generator dữ liệu giả

Đóng vai **PSP và các acquirer** (hệ thống bên ngoài). Chỉ ghi vào Postgres OLTP và `.data/`. Luật sinh dữ liệu: `docs/05-fake-data-rules.md`. Thiết kế: `docs/superpowers/specs/2026-10-09-data-generator-design.md`.

## Setup (một lần)

```bash
simulator/scripts/fetch_hyperswitch_migrations.sh      # tải migration Hyperswitch v1 về .data/vendor
docker compose up -d --wait oltp
docker compose exec oltp bash /apply_migrations.sh oltp
docker compose exec oltp bash /apply_migrations.sh oltp_test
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
