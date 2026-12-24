---
name: benchmark-checklist
description: Vet any performance, load, memory, or latency measurement (simulator throughput, Trino query, Iceberg compaction, test_*_load.py) against 7 strict checks before reporting or acting on the number.
disable-model-invocation: true
---

# benchmark-checklist

Dùng trước khi báo cáo hoặc ra quyết định từ bất kỳ con số benchmark / load test nào (`test_fee_load.py`, `test_perf_load.py`, `test_landing_kestrel.py`, Trino query, Iceberg compaction).

## 7 câu hỏi khóa cứng

1. **Limiter là gì?** Nếu tăng gấp đôi tốc độ/tải thì thứ gì chạm trần trước (CPU, RAM/RSS, disk I/O, Trino memory, Postgres WAL)? Không nêu được limiter → `INCONCLUSIVE`.
2. **Đã tune công bằng chưa?** Cả baseline và bản mới có chạy cùng cấu hình (workers, batch size, cache warm/cold) không?
3. **Có phá giới hạn tài nguyên không?** Kiểm tra peak RSS (`VmHWM` trên Linux, không tin mù `ru_maxrss` sau `fork`), disk, và container OOM.
4. **Có nuốt lỗi ngầm không?** Đếm số error/retry/dropped rows trong quá trình chạy; tốc độ tăng do bỏ qua dữ liệu là vô nghĩa.
5. **Có lặp lại ổn định không?** Chạy xen kẽ A/B tối thiểu 5 lượt (hoặc ghi rõ là *1-run ballpark*, không kết luận % chính xác).
6. **Có ý nghĩa end-to-end không?** Tối ưu 1 hàm chiếm 2% tổng thời gian pipeline không đáng đổi lấy độ phức tạp.
7. **Công việc có thật sự chạy không?** Xác nhận không bị lazy generator, cache hit giả, hoặc query plan cắt nhánh rỗng bằng cách kiểm tra row count / checksum đầu ra.

Nếu thiếu câu #1, #4 hoặc #7: bắt buộc kết luận **`INCONCLUSIVE`**, không báo cáo số speedup.
