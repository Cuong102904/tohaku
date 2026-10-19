# 007 — Bố cục repo và môi trường Python độc lập

- **Trạng thái:** Đã chốt trong trao đổi thiết kế ngày 2026-10-19
- **Ngày:** 2026-10-19
- **Thay thế một phần:** tên `platform/` trong `006` và spec generator `2026-10-09-data-generator-design.md`. Các quyết định nghiệp vụ và công nghệ khác giữ nguyên.

## Bối cảnh

Lát 2 bổ sung CDC và monitoring. Cần phân biệt logic dữ liệu với cấu hình vận hành dịch vụ, đồng thời giữ đường mở rộng từ Docker Compose sang Kubernetes. Hiện chưa triển khai Kubernetes.

## Quyết định

1. Giữ một repo `tohaku`. `simulator/` đóng vai hệ thống nguồn; `pipelines/` chứa logic nạp, biến đổi, điều phối dữ liệu; `infra/` chứa cấu hình vận hành và triển khai.
2. Trong `pipelines/`, nhóm theo chức năng, rồi theo công nghệ khi cần. CDC nằm ở `pipelines/ingestion/debezium/`. Các module Iceberg sink, file ingestion, dbt và Dagster chỉ được tạo khi triển khai đến lát tương ứng.
3. Trong `infra/services/`, nhóm theo dịch vụ: PostgreSQL, Kafka, Kafka Connect. Monitoring nằm ở `infra/monitoring/`. `docker-compose.yml` ở gốc là deployment local theo `006`.
4. Khi có Kubernetes, thêm cấu hình triển khai theo môi trường trong `infra/deploy/`. Không tạo manifest, Helm chart, Argo CD application hoặc thư mục trống trước khi cần.
5. Connector template, publication SQL và chính sách capture thuộc module CDC. Worker Kafka Connect, JVM, plugin và exporter thuộc hạ tầng. Deployment cung cấp endpoint, secret reference và tài nguyên; không sao chép logic connector theo từng môi trường.
6. Mỗi đơn vị Python chạy độc lập có `pyproject.toml`, `uv.lock`, `.python-version` và môi trường `.venv/` riêng. Commit lockfile; bỏ qua môi trường và cache. Không tạo uv workspace hoặc Python project ở gốc repo hay gốc `pipelines/` trong đợt này.
7. Module CDC có Python project cho tooling và test; Debezium vẫn chạy trong Kafka Connect. Không tạo Python package ứng dụng nếu tooling chưa cần package đó.
8. Unit test và integration test nằm trong `tests/` của module. Test toàn tuyến nhiều module sẽ có project riêng ở `tests/e2e/` khi cần. Fixture CDC thao tác qua SQL/API/Kafka, không import simulator hoặc đọc đáp án simulator.
9. README gốc mô tả sơ đồ, trạng thái thực tế và đường đọc. README từng module mô tả mục đích, dependency, đầu vào/đầu ra, cách chạy và kiểm tra. Một cấu hình có một nơi quản lý chính.

## Các lựa chọn đã cân nhắc

| Lựa chọn | Đánh giá |
|---|---|
| Mọi thứ chia theo công nghệ tại gốc | Dễ tìm công cụ nhưng dễ trộn deployment, runtime và logic dữ liệu |
| Tất cả logic và hạ tầng trong `platform/cdc/` | Dễ bắt đầu nhưng làm runtime dùng chung có vẻ chỉ thuộc CDC |
| Tách `pipelines/` và `infra/`, Python project theo đơn vị chạy độc lập | Chọn: ranh giới rõ và có thể triển khai từng phần |
| Một uv workspace toàn repo | Chưa chọn: chia sẻ lockfile tạo ràng buộc dependency giữa simulator và nền tảng |

## Hệ quả

- Có nhiều lockfile khi số module Python tăng; đổi lại mỗi runtime có tập dependency riêng.
- Khi thực hiện plan simulator cũ, hiểu `platform/` là `pipelines/` theo quyết định này; không tạo cả hai cây thư mục.
- Tách folder không tự tăng throughput. Scale runtime, partition và nguồn dữ liệu được đánh giá trong spec từng lát.
- Chưa cần tách repo hạ tầng; chỉ cân nhắc khi có nhu cầu ownership, phân quyền hoặc phát hành độc lập.

## Nguồn

- [006 — Kiến trúc lakehouse](006-tech-stack-lakehouse.md)
- [uv projects](https://docs.astral.sh/uv/guides/projects/)
- [uv workspaces](https://docs.astral.sh/uv/concepts/projects/workspaces/)
