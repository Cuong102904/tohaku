---
name: blast-radius
description: Assess downstream impact of a schema, contract, dbt, or simulator change and prove safety with runnable evidence (level >= 4) instead of grep-only assertions.
disable-model-invocation: true
---

# blast-radius

Dùng khi sửa một thay đổi tưởng nhỏ nhưng chạm vào **hợp đồng dữ liệu** (Debezium CDC, `column-policy.yaml`, schema bảng dbt `raw`/`events`/`core`/`marts`, output simulator, Iceberg partition, múi giờ VN vs UTC, hoặc đơn vị tiền minor unit).

## Quy trình

1. **Không chỉ liệt kê caller bằng grep.** Tập trung vào chỗ grep không thấy:
   - Schema/column contract giữa Postgres OLTP → Debezium Avro → Iceberg → dbt → Dagster.
   - Đáp án đối soát/phí/hiệu suất của `simulator/` so với SQL trong `pipelines/transform/dbt/`.
   - Ngữ nghĩa ngầm: múi giờ (`Asia/Ho_Chi_Minh` vs UTC), dấu số tiền (sign), minor unit, idempotency khi chạy lại.
2. **Xác định "1 sự thật khiến thay đổi này an toàn"** (*The one fact it's safe because of*).
3. **Chứng minh theo thang đo 5 bậc:**
   - Bậc 1: Khẳng định bằng lời (vô giá trị).
   - Bậc 2: Trỏ `file:line`.
   - Bậc 3: Đọc mắt & phân tích luồng logic.
   - Bậc 4: Chạy lệnh/test/query thật (`pytest`, `dbt parse`, Trino query, contract test) gọi trực tiếp code/model bị ảnh hưởng.
   - Bậc 5: Repro end-to-end trên stack đang chạy (`lake-integration`).
4. **Luật đầu ra:** Mọi kết luận "an toàn" phải đạt **bậc ≥ 4** kèm lệnh và output thật. Nếu không chạy được ở local (ví dụ thiếu stack `lake`), bắt buộc ghi rõ **`UNPROVEN (cần lake-integration)`** — tuyệt đối không ghi "an toàn".
