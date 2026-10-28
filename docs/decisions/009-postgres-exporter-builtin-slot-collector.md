# 009 — Dùng collector `replication_slot` có sẵn của postgres_exporter

- **Trạng thái:** Đã duyệt ngày 2026-10-28. Spec §9 và plan Task 7, 8, §4 đã được sửa theo quyết định này.
- **Ngày:** 2026-10-28
- **Thay thế một phần:** `008`, đoạn nói `metrics.py` sinh cấu hình giám sát (`render_pg_queries`, lệnh `render-monitoring`, file `postgres-queries.yml`). Các phần khác của `008` giữ nguyên.

## Bối cảnh

Spec §9 cũ yêu cầu hiển thị "WAL retained từ restart_lsn" và cảnh báo khi WAL giữ trên 70% ngân sách slot. Plan cũ thực hiện bằng một query SQL tùy chỉnh đưa vào `postgres_exporter` qua `--extend.query-path`, và dùng code Python sinh file query theo tên slot (mỗi môi trường và mỗi lần test có slot riêng).

Kiểm tra bản đã ghim (`postgres_exporter` v0.17.1) cho thấy:

- README ghi `extend.query-path` là deprecated, thay bằng collector có sẵn.
- Collector `replication_slot` bật mặc định, xuất theo từng slot (nhãn `slot_name`): `slot_current_wal_lsn`, `slot_confirmed_flush_lsn` (chỉ khi slot active), `slot_is_active`, và từ PostgreSQL 13 thêm `safe_wal_size_bytes` và `wal_status`.
- Collector không có `restart_lsn`.

## Quyết định (đề xuất)

1. Dùng collector có sẵn; bỏ query tùy chỉnh, `render_pg_queries`, lệnh `render-monitoring` và file `postgres-queries.yml`.
2. Tên slot không còn nằm trong query. Alert rule lọc theo regex nhãn `slot_name`.
3. Đổi cách đo rủi ro WAL: thay "WAL retained trên 70% ngân sách" bằng "`safe_wal_size_bytes` dưới 30% ngân sách" (300 MiB với ngân sách 1 GiB ban đầu), cộng `wal_status="lost"` báo ngay.
4. Slot biến mất không còn sample, nên dùng `absent(...)`.

## Đánh đổi

| Được | Mất |
|---|---|
| Bỏ một hàm Python, một lệnh CLI, một file cấu hình và test của chúng | Không còn "WAL retained" theo `restart_lsn` đúng như spec cũ |
| Đi theo hướng upstream, không dùng tính năng deprecated | Không còn metric ngân sách `max_slot_wal_keep_size`; ngưỡng phải ghi cứng theo ngân sách đã chọn |
| Một cấu hình dùng được cho mọi môi trường | `confirmed_flush_lsn` chỉ có khi slot active; slot inactive phải bắt bằng `slot_is_active` |

## Chưa kiểm chứng

- Metric thực tế trên PostgreSQL 17.11 của nguồn: cần xác nhận `/metrics` có đủ các metric trên với đúng nhãn.
- Ngữ nghĩa `safe_wal_size`: theo hiểu biết của người soạn (từ tài liệu PostgreSQL, chưa đối chiếu lại trong phiên này) giá trị này không có khi `max_slot_wal_keep_size=-1` và là số byte còn ghi được trước khi slot bị mất. Cần xác nhận khi triển khai Task 7.
- Ngưỡng 30% (300 MiB) suy ra từ ngưỡng 70% cũ và ngân sách 1 GiB; chỉnh lại sau benchmark.

## Nguồn

- [postgres_exporter v0.17.1 README](https://github.com/prometheus-community/postgres_exporter/blob/v0.17.1/README.md)
- [collector/pg_replication_slot.go v0.17.1](https://github.com/prometheus-community/postgres_exporter/blob/v0.17.1/collector/pg_replication_slot.go)
- [008 — CLI tooling](008-cdc-tooling-custom-cli.md)
