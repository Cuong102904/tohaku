# CDC Debezium (PostgreSQL → Kafka)

Tooling `tohaku-cdc` và test cho lát CDC. Debezium chạy trong Kafka Connect; package này chỉ chuẩn bị nguồn,
đăng ký connector và đọc trạng thái. Xem `docs/decisions/008`, `009`, `010`. README này sẽ được mở rộng ở Task 9.

## Thứ tự chạy

```bash
tohaku-cdc preflight --phase prepare   # chỉ đọc
tohaku-cdc bootstrap                   # tạo role, publication, heartbeat, slot (chạy lại được)
tohaku-cdc preflight --phase ready
tohaku-cdc register                    # created | updated | unchanged
tohaku-cdc wait-ready --timeout 300    # chờ snapshot xong và bắt kịp nguồn
tohaku-cdc status                      # chỉ đọc; không đánh giá "bắt kịp" (dùng wait-ready)
```

Mã thoát: `0` thành công, `2` sai cấu hình/schema/quyền sở hữu, `3` không với tới dịch vụ, `4` quá hạn hoặc FAILED.

## Secret: một mật khẩu, hai định dạng

Mật khẩu của user CDC nằm ngoài Git, trong `.secrets/` (đã gitignore), và cần **hai file**:

| File | Ai đọc | Định dạng |
|---|---|---|
| `.secrets/source-password` | tooling (psycopg) | một dòng, chỉ bỏ một newline cuối, giữ nguyên mọi ký tự |
| `.secrets/cdc.properties` | Kafka Connect (`FileConfigProvider`) | Java properties: `password=<đã escape>` |

Trong Java properties phải escape `\` thành `\\`, `:` thành `\:` và `=` thành `\=` (và newline, ký tự không phải
ASCII theo `\uXXXX`). Ví dụ đã chạy thật: mật khẩu `cdc-s3cret#:=\x` được ghi là

```text
password=cdc-s3cret#\:\=\\x
```

`#` chỉ là chú thích khi đứng đầu dòng nên không cần escape. Cấu hình connector chỉ chứa tham chiếu
`${file:/run/secrets/cdc.properties:password}`; `tohaku-cdc render` không bao giờ đọc hay in mật khẩu.

## Lưu ý vận hành

- `register` không bao giờ xóa hay tạo lại connector. Đổi tên connector, database, slot, publication hay topic prefix
  bị từ chối (`IDENTITY_CHANGED`).
- Không xóa rồi tạo lại **cùng một tên connector** liên tiếp. Với exactly-once, Kafka Connect có thể để hỏng trạng
  thái fencing của tên đó (task `FAILED`: "Failed to perform zombie fencing"); đã tái hiện trên Connect 4.1.1.
- Chạy với nguồn thật cần network của nguồn: xem `infra/services/kafka-connect/source-network.compose.yml`.
