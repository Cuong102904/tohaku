# 010 — Trạng thái connector/task lấy từ JMX của Connect

- **Trạng thái:** Đã duyệt hướng ngày 2026-10-28. Có điều kiện kiểm chứng khi triển khai Task 7 (xem "Chưa kiểm chứng").
- **Ngày:** 2026-10-28
- **Thay thế một phần:** `008`, phần nói package có `metrics.py`, lệnh `metrics` và exporter đọc Connect REST. Các phần khác của `008` và `009` giữ nguyên.

## Bối cảnh

Spec §9 và plan cũ có một exporter Python tự viết (`metrics.py`, lệnh `tohaku-cdc metrics`, service `connect-status-exporter`) gọi Connect REST rồi xuất trạng thái connector/task cho Prometheus. Cùng nguyên tắc với `009` (dùng cái có sẵn thay vì tự viết), kiểm tra cho thấy Kafka Connect tự xuất trạng thái qua JMX, và JMX exporter đã chạy trong worker từ Task 2.

Theo tài liệu Kafka:

- `kafka.connect:type=connector-metrics,connector="{connector}"`, thuộc tính `status`: `unassigned`, `running`, `paused`, `stopped`, `failed`, `restarting`.
- `kafka.connect:type=connector-task-metrics,connector="{connector}",task="{task}"`, thuộc tính `status`: cùng tập giá trị, trừ `stopped`.

## Quyết định

1. Bỏ `metrics.py`, `test_metrics.py`, `StatusSettings`, hàm `serve_status` và `render_status_metrics`, lệnh `metrics`, service `connect-status-exporter` và thư viện `prometheus-client`.
2. Thêm rule vào `infra/services/kafka-connect/jmx.yml` để JMX exporter xuất `tohaku_connect_connector_status{connector,status}` và `tohaku_connect_task_status{connector,task,status}`: giá trị cố định 1, chuỗi trạng thái nằm trong label.
3. Giữ `ConnectClient` và Connect REST cho lệnh `status` và `wait-ready`; chỉ phần giám sát chuyển sang JMX.
4. Cảnh báo: `CdcTaskFailed` dựa trên `status="failed"`; `CdcStatusUnavailable` dựa trên `absent(...)` của series trạng thái; worker chết thì `up=0` (`CdcTargetDown`).

## Đánh đổi

| Được | Mất |
|---|---|
| Bỏ một module Python, một lệnh CLI, một service, một dependency và test của chúng | Trạng thái giám sát không còn độc lập với JVM của worker: worker chết thì chỉ biết qua `up=0` |
| Giải quyết luôn việc `metrics.py` chứa hai việc khác loại (xem `009`) | Dựa vào một rule JMX cho thuộc tính kiểu chuỗi, cách làm ít phổ biến hơn exporter có sẵn |
| Một nguồn scrape cho cả Debezium, JVM và trạng thái | Nhãn trạng thái chữ thường (`running`), khác chữ hoa của REST (`RUNNING`) |

## Chưa kiểm chứng

- Cú pháp rule để JMX exporter 1.4.0 xuất thuộc tính chuỗi `status` thành label trên Kafka 4.1.1. Các bài tham khảo (Logz.io, Robust Perception) mô tả hướng này nhưng không phải tài liệu chính thức của đúng phiên bản; trang cấu hình của JMX exporter 1.4.0 tôi định đọc trả về 404 trong phiên này.
- Kafka JIRA KAFKA-10132 ghi nhận `status` được khai báo kiểu số trong metadata JMX dù giá trị là chuỗi; cần xem exporter có đọc được không.
- Nếu rule không xuất được đúng dạng khi chạy thử Task 7 Step 2, dừng và quay lại thảo luận. Không tự khôi phục exporter REST.

## Nguồn

- [Kafka monitoring: Connect metrics](https://kafka.apache.org/41/operations/monitoring/)
- [Logz.io, rule JMX cho connector task status](https://docs.logz.io/shipping/prometheus-sources/kafka-telegraf.html)
- [Robust Perception, đổi trạng thái chuỗi thành số](https://robustperception.io/converting-string-states-to-booleans-with-the-jmx-exporter)
- [KAFKA-10132](https://issues.apache.org/jira/browse/KAFKA-10132)
- [009 — collector slot có sẵn](009-postgres-exporter-builtin-slot-collector.md)
