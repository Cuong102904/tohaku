# PostgreSQL nguồn: yêu cầu cho CDC

Thư mục này **không dựng PostgreSQL**. Database nguồn do bên nguồn quản lý. File này nói nguồn cần có gì
để Debezium đọc được, và `tohaku-cdc bootstrap` sẽ tạo thêm gì.

## Bên nguồn cần cấu hình (cần restart)

Xem `cdc-requirements.conf`. Tóm tắt: PostgreSQL 17.11, `wal_level=logical`, `max_replication_slots>=4`
(còn ít nhất một chỗ trống), `max_wal_senders>=4`, `max_slot_wal_keep_size` hữu hạn (ban đầu `1GB`; nguồn còn
ít nhất 4 GiB đĩa), và `output_plugin_libraries` vẫn có `pgoutput`.

`max_slot_wal_keep_size` là giới hạn bảo vệ đĩa nguồn: nếu connector ngừng lâu hơn mức WAL cho phép, slot mất
WAL và không đọc tiếp được. Chọn lại giá trị sau khi đo tốc độ sinh WAL.

## Kết nối

User CDC phải được `pg_hba.conf` cho phép vào đúng database từ network của Connect và `cdc-tools`. Debezium
mở kết nối logical replication nhưng kết nối đó **có nêu tên database**, nên dòng `pg_hba` khớp theo tên
database như kết nối thường; không cần dòng `replication` riêng (từ khóa `replication` chỉ áp cho physical
replication, theo tài liệu PostgreSQL 17).

## Credential

- **Admin** (cấp ngoài Git): chỉ dùng cho `bootstrap`. Cần tạo được role, schema, publication, đặt
  `REPLICA IDENTITY` (chủ bảng hoặc superuser) và tạo logical slot (`REPLICATION` hoặc superuser).
- **User CDC** (bootstrap tạo): `LOGIN REPLICATION NOSUPERUSER`, chỉ `SELECT` hai bảng nghiệp vụ và
  `SELECT/INSERT/UPDATE` trên `cdc.heartbeat`.
- Mật khẩu user CDC được gửi sang nguồn dưới dạng SCRAM verifier, không phải mật khẩu thô, nên log câu lệnh
  của nguồn không lộ mật khẩu. Bootstrap không đổi mật khẩu của role đã có.

## Login giám sát (chỉ khi bật profile `monitoring`)

`postgres_exporter` đọc slot bằng một login chỉ đọc do **bên nguồn cấp** (bootstrap không tạo): `LOGIN`, `CONNECT`
vào database và `GRANT pg_monitor`. Không cấp `REPLICATION` hay superuser. Tên và mật khẩu để trong
`.secrets/monitor-user` và `.secrets/monitor-password` (ngoài Git). Exporter dùng collector `replication_slot` có sẵn,
không có query tùy chỉnh (decision 009).

## Thứ tự chạy

```bash
tohaku-cdc preflight --phase prepare   # chỉ đọc; chưa cần publication/slot
tohaku-cdc bootstrap                   # chạy lại được; không DROP, không đổi slot đang dùng
tohaku-cdc preflight --phase ready     # dùng chính login của connector
```

`bootstrap` tạo, chỉ khi còn thiếu: role CDC, quyền, schema `cdc` và bảng `cdc.heartbeat`, publication
`tohaku_payments_pub` (đúng 3 bảng), `REPLICA IDENTITY FULL` cho hai bảng nghiệp vụ và slot
`tohaku_payments_cdc` (plugin `pgoutput`). Publication có sẵn mà khác danh sách thì bị từ chối, không ghi đè.
Slot đang có consumer mà không xác minh được là connector của ta thì cũng bị từ chối.

## Đã kiểm chứng tới đâu

Đã chạy `preflight` và `bootstrap` trên một PostgreSQL 17.11 tạm (hai bảng tạo từ chính manifest cột, không
phải schema Hyperswitch) để bắt lỗi SQL; đó **không phải** nghiệm thu. Chưa chạy trên nguồn bàn giao.
