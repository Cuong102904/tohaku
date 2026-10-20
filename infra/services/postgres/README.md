# Yêu cầu nguồn PostgreSQL CDC

Nguồn do bên bàn giao quản lý; thư mục này không triển khai DB, schema nghiệp vụ hay generator.
Áp `cdc-requirements.conf` bên nguồn, giữ giá trị lớn hơn nếu đã có; thay đổi cần restart do bên nguồn thực hiện.
PostgreSQL phải đúng 17.11, UTF8, primary, cho phép pgoutput; xác nhận ít nhất 4 GiB đĩa trống.
Giới hạn WAL ban đầu 1 GiB; điều chỉnh theo WAL rate × outage window sau benchmark, có headroom.

Cấp credential admin riêng cho `preflight --phase prepare` và `bootstrap`. Prepare dùng admin trước khi runtime role tồn tại; không yêu cầu publication, slot, heartbeat, grants hay replica identity do bootstrap tạo.
Bootstrap chỉ chạy sau khi hai bảng và PK đúng manifest đã được bàn giao. SQL được thực thi bằng psycopg với identifier an toàn; không chạy ALTER SYSTEM, restart hay tạo DB.
Runtime role riêng cần LOGIN REPLICATION NOSUPERUSER, CONNECT, USAGE, SELECT hai bảng, SELECT/INSERT/UPDATE heartbeat. Role có sẵn giữ password; nếu thuộc tính sai thì sửa có phối hợp bên nguồn.
`preflight --phase ready` dùng credential runtime. Bootstrap chạy lại giữ publication/slot/password; từ chối publication khác danh sách hoặc active slot không xác minh được qua Connect REST.
Slot tạo sau commit DDL; lỗi giữa hai pha có thể chạy lại. Chạy sát thời điểm đăng ký connector để tránh giữ WAL vô ích.

Nguồn test phải do Task 5 bàn giao, DB `_test`, namespace riêng. Chưa bàn giao thì nghiệm thu nguồn là BLOCKED; không dùng DB demo/container của workflow khác.

## Role monitor cho profile monitoring

Bên nguồn cấp role riêng `tohaku_cdc_monitor` (tên đổi được qua `TOHAKU_MONITOR_USER`):
`LOGIN NOSUPERUSER NOREPLICATION`, `GRANT CONNECT ON DATABASE <db>` và `GRANT pg_monitor`.
Không cấp REPLICATION, superuser hay SELECT bảng nghiệp vụ. Password để trong file riêng
(`TOHAKU_MONITOR_PASSWORD_FILE`), khác file của runtime role. postgres_exporter chỉ chạy
query slot cố định trong `infra/monitoring/prometheus/postgres-queries.yml` cùng collector
mặc định (có `pg_stat_database_numbackends`), không đọc bảng ứng dụng hay query text.
