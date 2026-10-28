# Benchmark CDC: snapshot và streaming (môi trường tạm)

- **Ngày chạy:** 2026-10-28
- **Nguồn gốc số liệu:** máy dev, **không phải nguồn do bên nguồn bàn giao**. PostgreSQL 17.11 chạy trong một container
  dùng một lần trên cùng máy; hai bảng dựng từ manifest cột và nhãn enum/default của docs/04, không phải schema
  Hyperswitch thật. Vì vậy đây là số đo của *công cụ và đường ống*, chưa phải số liệu để cam kết với khách.
- **Phần cứng và topology:** một máy 6 CPU, 16 GiB RAM, Docker. PostgreSQL, 1 broker Kafka (heap 512 MiB),
  1 worker Connect (heap 1 GiB, cấu hình Debezium mặc định của plan) và bộ sinh tải dùng chung máy, qua bridge Docker.
- **Image:** Kafka và Connect `apache/kafka:4.1.1`, Debezium `3.3.2.Final`; digest ở `infra/services/versions.lock.json`.
- **Bằng chứng thô:** `.data/cdc/benchmarks/b1s/` (snapshot) và `.data/cdc/benchmarks/b1t/` (streaming), mỗi nơi có
  `result.json`, `report.md` và log. Thư mục `.data/` không nằm trong Git; tái lập bằng `scripts/benchmark.sh` (xem README module).

## Cách đo

- **Độ trễ** = từ lúc commit trả về cho bộ sinh tải đến lúc consumer thấy event, bằng đồng hồ thực của lần chạy
  (cùng một máy nên không lệch đồng hồ; không có độ trễ âm). Mỗi thay đổi có `amount` duy nhất để ghép đúng event với đúng
  thay đổi. Không dùng `created_at` giả lập. Cột `source_to_consumer_*` dùng thêm mốc commit phía PostgreSQL (`source.ts_ms`).
- **Streaming:** 1.000 cặp intent/attempt có sẵn, mỗi lần chạy cập nhật `payment_attempt.amount`, **10 thay đổi mỗi
  transaction**, ba mức 10/100/500 thay đổi/giây, 30 giây khởi động (không tính) rồi 120 giây đo.
- **Snapshot:** 10.000 cặp (20.000 dòng) đã commit trước khi đăng ký connector; đo từ lúc đăng ký đến khi consumer đọc đủ.
- Cấu hình connector là mặc định của plan: `max.batch.size=2048`, `max.queue.size=8192`, `poll.interval.ms=500`,
  `snapshot.fetch.size=10240`, một task. Không chỉnh gì trong lúc đo.

## Kết quả

### Snapshot

| Dòng | Thời gian | Tốc độ | Dung lượng event | Byte/dòng | WAL sinh ra |
|---|---|---|---|---|---|
| 20.000 | 9,9 s | **2.020 dòng/s** | 297,6 MB | 14.882 | 13,6 KB |

### Streaming

| Tốc độ đặt | Đạt được | Thay đổi đo | Thiếu / lặp | Độ trễ p50 | Độ trễ p95 | Max | Dồn sau khi dừng tải | Byte/event | WAL sinh ra |
|---|---|---|---|---|---|---|---|---|---|
| 10/s | 10,1/s | 1.200 | 0 / 0 | 535 ms | 898 ms | 1.336 ms | 0,6 s | 17.934 | 1,1 MB |
| 100/s | 100,1/s | 12.000 | 0 / 0 | 578 ms | 918 ms | 1.085 ms | 0,6 s | 17.937 | 5,8 MB |
| 500/s | 500,0/s | 60.000 | 0 / 0 | 709 ms | 1.087 ms | 1.390 ms | 0,5 s | 17.939 | 28,4 MB |

Mọi mức đạt đúng tốc độ đặt, đủ event, không thiếu và không lặp. Heap của Connect cuối mỗi mức khoảng 290-460 MiB; hàng
đợi Debezium luôn gần như trống (còn 8.192/8.192).

## Nhận xét và giới hạn

1. **Không tìm thấy điểm nghẽn.** Ở 500 thay đổi/giây hệ thống vẫn dư sức (hàng đợi trống, dồn dưới 1 giây). Bài đo chỉ
   cho biết "đạt được ít nhất 500/giây trên máy này", không cho biết giới hạn trên.
2. **Độ trễ có sàn khoảng nửa giây.** Giả thuyết (chưa kiểm chứng): do `poll.interval.ms=500` cộng với việc exactly-once
   chốt một transaction Kafka cho mỗi lần poll. Muốn trả lời cần đo lại với từng thông số thay đổi riêng, mỗi lần một yếu tố.
3. **Event rất lớn: khoảng 15-18 KB mỗi event.** Nguyên nhân dễ thấy là `value.converter.schemas.enable=true`: mỗi
   message mang cả schema JSON của 57 hoặc 69 cột. Đây là cái giá đã chọn để người mới đọc được (spec §6.1); cần cân nhắc
   lại nếu chi phí lưu trữ hoặc băng thông thành vấn đề.
4. **Snapshot gián đoạn chạy lại từ đầu** (xem `docs/research/2026-10-28-cdc-slice-2-findings.md`): một lần restart giữa snapshot
   100.000 dòng cho 640 event READ lặp.
5. **Chưa đo:** (a) pha "Connect ngắt 10 giây rồi dồn" riêng cho từng mức tải mà plan Task 9 mô tả (bài recovery ở Task 6
   đã đo một lần ngắt Kafka 60 giây: dồn 100 thay đổi trong 8,7 giây, nhưng không theo từng mức tải); (b) tải thật từ bộ sinh
   dữ liệu của bên nguồn; (c) nguồn và CDC trên hai máy (RTT, đồng hồ); (d) heap/queue ở mức tải bão hòa.
6. Không dùng các số này làm cam kết thông lượng production từ vài chục nghìn dòng của một lần chạy POC.

## Tái lập

```bash
export TOHAKU_COMPOSE_PROJECT=tohaku-cdc-test-<tên> TOHAKU_SOURCE_NETWORK=... TOHAKU_SOURCE_HOST=... \
       TOHAKU_SOURCE_DATABASE=<tên>_test TOHAKU_ADMIN_USER=... \
       TOHAKU_BENCH_PROVENANCE="..." TOHAKU_BENCH_TOPOLOGY="..."
TOHAKU_TEST_RUN_ID=b1s bash pipelines/ingestion/debezium/scripts/benchmark.sh snapshot
TOHAKU_TEST_RUN_ID=b1t bash pipelines/ingestion/debezium/scripts/benchmark.sh stream
```

Dùng mã chạy khác nhau cho hai lệnh (không tạo lại cùng một tên connector ngay sau khi xóa).
