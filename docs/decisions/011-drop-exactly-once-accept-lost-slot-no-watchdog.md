# 011 — Bỏ exactly-once, chấp nhận slot mất WAL không có watchdog, chốt ràng buộc cho Bronze

- **Trạng thái:** Đã duyệt ngày 2026-10-29.
- **Ngày:** 2026-10-29
- **Thay thế một phần:** `006` §3 mục 2, dòng "Bật exactly-once ở Kafka Connect nếu phiên bản hỗ trợ"; spec lát 2 §6.3 và §8; plan lát 2 (cấu hình worker/connector). Các phần khác giữ nguyên.
- **Nguồn:** `docs/research/2026-10-28-cdc-slice-2-findings.md` mục 1.

## Bối cảnh

Chạy thật Kafka Connect 4.1.1 + Debezium 3.3.2 cho thấy bốn điều cần chốt.

## Quyết định

1. **Bỏ exactly-once.** Xóa `exactly.once.source.support` khỏi worker, `exactly.once.support` và `transaction.boundary` khỏi connector. Giao nhận là at-least-once.
   - Lý do: xóa rồi tạo lại cùng tên connector ngay thì tên đó hỏng vĩnh viễn ("Failed to perform zombie fencing"). Spec §6.3 và `006` đã nói tính đúng không phụ thuộc exactly-once, và Bronze vẫn phải khử trùng vì có READ trùng (mục 4), nên EOS không bỏ được việc nào của Bronze.
   - Hệ quả: sau sự cố (sập worker, Kafka tắt) topic có thể chứa event trùng. Bản ghi vẫn không mất.
2. **Slot mất WAL: chấp nhận hành vi hiện tại, không làm watchdog ở lát này.** Debezium thử lại 900 lần x 2 s (hằng số cứng), task vẫn `RUNNING`, không tạo lại slot, không snapshot. Phát hiện bằng cảnh báo `CdcSlotWalLost` (`wal_status="lost"`) và `wait-ready` quá hạn. Spec §8 sửa từ "dừng và báo" thành "không tự phục hồi và báo bằng cảnh báo"; người vận hành dừng connector và lập kế hoạch tái tạo baseline.
   - Xem lại khi có tiến trình chạy lâu (sink, Dagster) có thể gắn watchdog, hoặc khi cần dừng tự động.
3. **`transaction.id` không dùng để nhận diện giao dịch.** Dạng `<txid>:<lsn>`, đuôi LSN khác nhau giữa các event cùng giao dịch. Bronze (`006`) dùng `source.txId` để nhóm và `total_order` để sắp thứ tự, không dùng `transaction.id`.
4. **Bronze phải chịu được event trùng, kể cả READ trùng của snapshot.** Snapshot bị ngắt chạy lại từ đầu (đo được 640 READ trùng trên 100.000 dòng). Nạp lại cùng event không được làm sai kết quả.

## Đánh đổi

| Được | Mất |
|---|---|
| Hết lỗi fencing khi xóa rồi tạo lại cùng tên; bớt một cơ chế vận hành | Topic có thể chứa trùng sau sự cố; Bronze gánh toàn bộ việc khử trùng |
| Không thêm tiến trình chạy lâu ở lát 2 | Slot mất WAL không tự dừng connector; phát hiện chậm tới khoảng 30 phút nếu không có cảnh báo |

## Chưa kiểm chứng

- Các kịch bản recovery (`worker_restart`, `broker_outage`) từng đo 0 trùng khi bật EOS. Chưa chạy lại với EOS tắt trên stack thật; kỳ vọng có thể xuất hiện trùng và các test kiểm "mọi thay đổi đều đến" vẫn đúng, nhưng cần chạy lại để xác nhận.
