# CDC PostgreSQL → Kafka

Module Python độc lập; chạy bằng `uv run --project pipelines/ingestion/debezium tohaku-cdc`.
Nguồn phải được bàn giao và `bootstrap` / `preflight --phase ready` thành công trước `register`.
Các lệnh: `check-config`, `preflight --phase prepare|ready`, `bootstrap`, `render`,
`register`, `status`, `wait-ready --timeout 300`.

`render` chỉ đọc endpoint và manifest, không mở file password; JSON chứa reference
`${file:/run/secrets/cdc.properties:password}`. `register` kiểm tra identity bất biến,
preflight ready, validate REST rồi mới upsert. Không reset slot hay offset.

`status` chỉ đọc. `wait-ready` chốt target WAL LSN lúc bắt đầu, yêu cầu mọi task
RUNNING, snapshot không chạy, streaming Connected và slot confirmed_flush_lsn đạt target.
Thiếu metrics/LSN là unknown hoặc lỗi, không READY. Đọc JMX trực tiếp từ core
`http://connect:9404/metrics`, không cần profile monitoring. Chạy tooling trên cùng
network với Connect và external network nguồn; REST publish trên host không làm
JMX tự reachable từ host. Không coi REST 200 là bằng chứng bắt kịp.

## File secret ngoài Git

Operator tạo hai file riêng trong `.secrets/` (gitignored), không đặt password vào
`.env` và không đưa config GET có password đã resolve vào log/report:

- `TOHAKU_SOURCE_PASSWORD_FILE`: UTF-8 một dòng cho psycopg; newline cuối được bỏ,
  giữ nguyên khoảng trắng, `#`, `:`, `=`, backslash và Unicode. Password không chứa
  newline thật; không thêm dấu nháy bao quanh giá trị.
- `TOHAKU_CONNECT_SECRET_FILE`: Java properties với key `password`, mount read-only
  thành `/run/secrets/cdc.properties` bằng source network overlay.

Trong giá trị Java properties, escape backslash thành `\\`, `=` thành `\=`,
`:` thành `\:`, `#` thành `\#`, khoảng trắng đầu thành `\ `; newline thành
`\n` (nhưng hợp đồng password một dòng ở trên không cho newline thật).
Unicode nên ghi bằng `\uXXXX`; ký tự ngoài BMP dùng hai UTF-16 surrogate escapes.
Ví dụ password giả lập `#:=\é` có dòng properties
`password=\#\:\=\\\u00e9`.
Hai file phải giải mã ra cùng password. Đặt owner/group và mode cho đúng UID runtime:
Connect dùng `appuser` UID/GID `1000:1000` (đã kiểm runtime core); kiểm lại khi đổi image bằng `docker compose run --rm --no-deps
--entrypoint id connect`; tooling phải đọc được file plaintext. Dùng mode tối thiểu
`0400` hoặc `0440` theo ownership đã cấp, không làm file world-readable. Mount là
`:ro`; source overlay không mount plaintext password vào Connect.

Integration với password có `#:=\` và Unicode cần nguồn `_test` được bàn giao;
không dùng DB demo hay container nguồn tự đoán. Kết quả skip/BLOCKED không phải
bằng chứng Java properties/UID đã chạy thành công.
