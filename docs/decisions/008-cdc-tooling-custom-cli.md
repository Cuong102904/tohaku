# 008 — Tooling quản lý CDC bằng CLI Python tự viết

- **Trạng thái:** Ghi nhận cách làm hiện tại trong plan lát 2; chưa triển khai. Đây là lựa chọn tạm, dự kiến xem lại (xem "Khi nào xem lại").
- **Ngày:** 2026-10-28
- **Liên quan:** `007` (bố cục repo), spec `2026-10-19-cdc-slice-2-design.md`, plan `2026-10-20-cdc-slice-2.md`

## Bối cảnh

Debezium chỉ đọc WAL và đẩy event vào Kafka. Các việc quanh nó (chuẩn bị PostgreSQL, sinh danh sách cột, đăng ký connector, biết khi nào đã bắt kịp) Debezium không tự làm. Làm bằng tay dễ sai theo cách không lộ ngay, ví dụ gõ nhầm tên slot khiến connector mất vị trí đọc còn slot cũ giữ WAL làm đầy đĩa nguồn.

## Cách làm hiện tại

Một CLI Python `tohaku-cdc` tại `pipelines/ingestion/debezium/`, chạy trong container `cdc-tools`. Các lệnh: `check-config`, `preflight`, `bootstrap`, `register`, `status`, `wait-ready`, `metrics`, `benchmark`. CLI không nằm trên đường đi của dữ liệu.

CLI kiểm tra cấu trúc và trạng thái quanh dữ liệu (cột, kiểu, quyền, WAL, vị trí đọc), **không kiểm tra giá trị dữ liệu**. Lớp chất lượng giá trị dữ liệu chưa tồn tại ở lát 2 và thuộc các lát sau.

Giá trị chính là các chốt an toàn:

- Từ chối đổi định danh connector (name, database, slot, publication, topic prefix) qua thao tác update thường.
- Bootstrap chạy lại an toàn, không xóa hay tạo lại slot.
- `column.include.list` sinh từ `column-policy.yaml` đã review; báo `SCHEMA_DRIFT` khi nguồn có cột mới.
- `wait-ready` so LSN đã xác nhận với LSN hiện tại của nguồn, không dựa vào trạng thái `RUNNING`.
- Mọi chốt trên có unit test.

Phần quản lý version cấu hình do Git đảm nhiệm (JSON connector, manifest cột); CLI chỉ áp dụng cấu hình đó.

Package còn chứa `metrics.py` (Task 7). Nó là một exporter nhỏ đọc Connect REST cho Prometheus, dùng chung logic đọc trạng thái với lệnh `status`. Nó cũng sinh một phần cấu hình giám sát (`render_pg_queries`, lệnh `render-monitoring`: query cho `postgres_exporter`). Prometheus và Grafana là service riêng, cấu hình ở `infra/monitoring/`. Plan chưa nói rõ file `postgres-queries.yml` do tay viết hay do lệnh sinh ra, và chưa nói service `connect-status-exporter` dùng image nào; cần chốt khi triển khai Task 7.

## Đánh đổi

| Được | Mất |
|---|---|
| Chốt an toàn kiểm thử được bằng unit test | Phần code Python nhiều nhất của lát 2 (các task 1, 3, 4, 5, 6, 9 dựa vào nó; task 2, 8 chủ yếu là hạ tầng) |
| Một giao diện thống nhất cho bootstrap, đăng ký, trạng thái | Phải tự bảo trì, không có cộng đồng dùng chung |
| Không phụ thuộc Kubernetes | Không phải cách phổ biến nhất trong ngành |
| Tooling và exporter trạng thái dùng chung một logic | Gắn vào Python/uv, thêm một lockfile |

## Các lựa chọn đã cân nhắc

| Lựa chọn | Đánh giá |
|---|---|
| Vài script shell + SQL + `curl` | Ít code nhất, đủ cho demo; khó test, dễ lệch giữa môi trường |
| JSON connector trong Git, áp bằng CI hoặc Terraform | Gần thông lệ hơn; cần thêm hạ tầng CI/IaC chưa có |
| Kubernetes operator (ví dụ Strimzi) | Chuẩn khi chạy trên Kubernetes; hiện chưa có Kubernetes (`007`) |
| CLI Python tự viết | Chọn tạm: kiểm thử được, chạy được trên Compose |

## Khi nào xem lại

- Khi chuyển lên Kubernetes: cân nhắc operator thay cho phần đăng ký và trạng thái.
- Khi có CI/CD cho hạ tầng: cân nhắc chuyển phần áp cấu hình sang đó.
- Nếu package phình to: ý kiến của người soạn (chưa kiểm chứng, không phải nội dung plan) là `benchmark` khác bản chất với phần điều khiển nên là ứng viên tách trước; `metrics` có lý do ở lại vì dùng chung logic với `status`.
- Nếu chi phí bảo trì CLI vượt lợi ích. Phương án thu gọn đã nghĩ tới: chỉ giữ SQL bootstrap, JSON trong Git và một script chặn đổi định danh; bỏ benchmark và metrics exporter.

## Hệ quả

- Khi sửa cách quản lý, đăng ký hoặc vận hành CDC, đọc file này trước và đối chiếu các chốt an toàn ở trên: đổi cách làm không được làm mất chốt nào mà chưa có thay thế.
- Nếu đổi hướng, viết file quyết định mới, ghi rõ nó thay file này; không sửa nội dung file này.
