# Lát 2 CDC: phát hiện khi triển khai, quyết định tạm và việc còn mở

- **Ngày:** 2026-10-28
- **Phạm vi:** những gì xuất hiện khi chạy thật Kafka Connect 4.1.1 + Debezium 3.3.2.Final + PostgreSQL 17.11 mà spec và
  plan chưa lường trước. Đọc cùng `docs/decisions/008`, `009`, `010` và plan `2026-10-20-cdc-slice-2.md`.
- **Giới hạn của bằng chứng:** toàn bộ lần chạy là trên một PostgreSQL 17.11 **tạm** (bảng dựng từ manifest cột và docs/04),
  không phải nguồn do bên nguồn bàn giao. Xem "Chưa nghiệm thu" bên dưới.

## 1. Cần người quyết định

> **Đã quyết ngày 2026-10-29:** bỏ exactly-once (#1), chấp nhận slot mất WAL không watchdog (#2), ghi nhận #3 và #4 làm ràng buộc cho Bronze. Xem `docs/decisions/011-drop-exactly-once-accept-lost-slot-no-watchdog.md`. Bảng dưới giữ nguyên làm bằng chứng.

| # | Phát hiện | Bằng chứng | Gợi ý |
|---|---|---|---|
| 1 | **Exactly-once có chế độ lỗi:** xóa rồi tạo lại *cùng tên* connector ngay (đang rebalance) làm tên đó hỏng vĩnh viễn: task `FAILED`, "Failed to perform zombie fencing" (`IllegalStateException`, `NullPointerException connProps is null`). Tên mới, hoặc xóa rồi chờ 8 giây mới tạo lại, đều chạy được. | Tái hiện trên Connect 4.1.1 (Task 4) | `register` không bao giờ xóa nên luồng thường không dính. Spec §6.3 nói tính đúng đắn không phụ thuộc EOS, nên cân nhắc bỏ `exactly.once.*` bằng một decision mới. |
| 2 | **Slot mất WAL không làm connector dừng.** Debezium log "Cannot obtain valid replication slot … attempt N out of 900" mỗi 2 giây (hằng số cứng, khoảng 30 phút), task vẫn `RUNNING`. `slot.max.retries` và `slot.retry.delay.ms` **không** đổi vòng này (đã thử). Nó không tạo lại slot và không chạy snapshot (đã kiểm), đó là phần an toàn. | CDC-14 trên instance tạm | Spec §8 nói "dừng và báo". Hiện chỉ phát hiện được qua `wal_status="lost"` (cảnh báo `CdcSlotWalLost`) và `wait-ready` quá hạn. Cần quyết: chấp nhận, hoặc thêm watchdog dừng connector khi slot `lost`. |
| 3 | **`transaction.id` không phải định danh giao dịch:** dạng `<txid>:<lsn>`, phần LSN khác nhau giữa các event của *cùng một* giao dịch. Định danh ổn định là `source.txId`; thứ tự trong giao dịch có `total_order`. | CDC-04: LSN 27141192 và 27141544, id `804:27141192` và `804:27141544`, `total_order` 1 và 2 | Decision `006` (Bronze, khử trùng) **không** được dựa vào `transaction.id`. |
| 4 | **Snapshot bị ngắt chạy lại từ đầu:** restart Connect giữa snapshot 100.000 dòng cho 50.641 event READ trên 50.001 dòng (640 trùng). | Task 6 `snapshot_restart` | Lát Bronze phải chịu được READ trùng. |

## 2. Cấu hình đã đổi so với plan vì chạy thật cho thấy cần

- `scheduled.rebalance.max.delay.ms=10000` trong `worker.properties`. Mặc định 300000 làm connector `UNASSIGNED` đúng 5 phút sau
  mỗi lần Kafka tắt (một worker thì chờ vô nghĩa). Với cấu hình mới: Kafka tắt 60 giây, 100 thay đổi đều đến, 0 trùng, dồn 8,7 giây.
- Health check của broker chạy `env -u KAFKA_OPTS …`: JVM của lệnh kiểm tra thừa kế JMX agent và đòi cổng 9404 lần hai.
- `jmx_prometheus_javaagent:1.4.0` **không có trên Maven Central** (tối đa 1.0.1); dùng bản GitHub release cùng phiên bản,
  kiểm SHA-256.
- Mật khẩu role CDC gửi sang nguồn dưới dạng **SCRAM verifier** (libpq `encrypt_password`), không phải mật khẩu thô. Đã kiểm
  với `log_statement=all`: mật khẩu thô xuất hiện 0 lần trong log của PostgreSQL.
- `wait-ready` coi 404 của Connect ngay sau khi tạo connector là trạng thái tạm.
- Số hàng quét của snapshot xuất dưới tên mặc định của exporter `debezium_postgres_connector_metrics_RowsScanned{key}`,
  không phải `tohaku_cdc_snapshot_rows_scanned{table}` như plan §4.
- Rule JMX trạng thái connector/task (decision 010) hoạt động đúng; chuỗi `status` thành nhãn, giá trị cố định 1.

## 3. Đã kiểm chứng ở đâu

| Việc | Cách | Kết quả |
|---|---|---|
| Unit test (khoảng 245) | máy dev | pass |
| Chạy thật trên PostgreSQL tạm + Connect/Debezium thật | `test-stack.sh source`, `recovery`, `wal-loss`, `monitoring`, `benchmark.sh` | pass (CDC-01…14, trừ các case dưới) |
| Luật cảnh báo | `promtool test rules` (9 case) và dừng worker thật | pass; `CdcTargetDown`, `CdcStatusUnavailable` bắn và tự hết |

**Chưa nghiệm thu (BLOCKED, không tính là đạt):** mọi test cần nguồn bàn giao: schema Hyperswitch thật, instance `_test` thật,
credential admin/monitor, instance riêng cho CDC-14 (cần `TOHAKU_ALLOW_WAL_FAULT=1` và `TOHAKU_WAL_FAULT_INSTANCE`), và benchmark
trên nguồn thật. Wrapper thoát mã 3 và ghi `BLOCKED` khi thiếu bàn giao.

**Chưa thử trực tiếp (chỉ có test trên luật):** cảnh báo `CdcTaskFailed`, `CdcSlotWalLost`, `CdcSlotSafeWalLow`, `CdcQueueHigh`,
`CdcSourceLagHigh`, `CdcSlotMissing` chưa được bắn trên dữ liệu sống. Không ép được một task `FAILED` có tính xác định.

## 4. Khoảng trống còn lại

- Benchmark chưa có pha "Connect ngắt 10 giây rồi dồn" theo từng mức tải (plan Task 9 Step 3) và chưa tìm điểm nghẽn.
- Role `tohaku_<mã>` do các test tạo không bị xóa khi dọn (chỉ slot, publication, connector, topic, hàng dữ liệu), nên tích tụ
  trên instance test.
- Role `monitor` cho `postgres_exporter` do bên nguồn cấp, bootstrap không tạo.
- Luật `CdcStatusUnavailable` và `CdcSlotMissing` ghi cứng tên connector/slot demo; mỗi môi trường khác phải sửa giá trị.
- `status` không đánh giá "đã bắt kịp" (hiện `n/a`); chỉ `wait-ready` đánh giá, so với vị trí WAL lúc bắt đầu chờ.
- Chưa có Iceberg sink, RustFS, Lakekeeper, dbt, Dagster, nạp CSV, simulator, Kubernetes (đúng phạm vi lát 2).
