# Trạng thái các lát cắt

Đây là bảng trạng thái duy nhất mà agent và người đọc đầu tiên mỗi session. Mọi thay đổi trạng thái của một lát phải cập nhật file này trong cùng PR với thay đổi code.

**Cập nhật lần cuối:** 2026-12-03, trên `customer/main` tại `a9f5971`. Cột Bằng chứng chỉ ghi những gì đã chạy thật vào ngày đó; phần còn lại ghi rõ là chưa kiểm.

## Cách dùng trong một session

1. Đọc `AGENTS.md`, rồi file này.
2. Chạy `scripts/init.sh`. Nếu kết quả RED thì sửa trước khi làm việc mới.
3. Chọn **một** lát đang `IN PROGRESS` hoặc `NOT STARTED`. Không mở lát thứ hai khi lát đầu chưa có bằng chứng xong.
4. Làm theo spec và plan của lát đó trong `docs/superpowers/`.
5. Chạy lệnh verify của lát; ghi kết quả thật vào cột Bằng chứng.
6. Cập nhật file này, ghi phần còn BLOCKED, rồi bàn giao theo mục "Phối hợp nhiều agent" của `AGENTS.md`.

## Quy ước trạng thái

| Trạng thái | Nghĩa |
|---|---|
| `DONE` | Mọi tiêu chí xong đều có bằng chứng chạy thật, ghi ngày và lệnh |
| `IN PROGRESS` | Đang làm, chưa đủ bằng chứng |
| `BLOCKED` | Phần còn lại cần thứ bên ngoài repo (ghi rõ thứ gì) |
| `NOT STARTED` | Chưa có code |
| `UNVERIFIED` | Có code, test hoặc tài liệu nói là xong, nhưng chưa ai chạy lại để có bằng chứng. Không được hiểu là xong |

Một lát chỉ được `DONE` khi cột Bằng chứng có output của lệnh verify. "Đã viết code" hay "đã viết test" không đủ. Test chạy bằng fixture không thay được nghiệm thu trên nguồn thật khi tiêu chí xong yêu cầu nguồn thật.

## Tiêu chí xong chung

Áp dụng cho mọi lát. Spec của từng lát có thể đặt thêm tiêu chí riêng; khi đó lát chỉ `DONE` khi đạt cả hai.

1. Lệnh verify của lát đã chạy và PASS; output hoặc con số thật được ghi vào cột Bằng chứng, kèm ngày chạy.
2. `scripts/init.sh` xanh trên đúng commit đó.
3. Mọi đường lỗi và tính chất bắt buộc trong `AGENTS.md` ("Chuẩn production": idempotent, hợp đồng dữ liệu, test tự động) có test, không chỉ đường thuận.
4. Phần chưa kiểm được ghi rõ là BLOCKED hoặc "chưa kiểm", không được để trống.
5. Nghiệm thu bằng fixture không thay cho nghiệm thu trên nguồn thật khi tiêu chí lát yêu cầu nguồn thật.

## Lát cắt

Spec nằm ở `docs/superpowers/specs/`, plan ở `docs/superpowers/plans/`.

| Lát | Spec, plan | Trạng thái | Lệnh verify | Bằng chứng và phần còn thiếu |
|---|---|---|---|---|
| **S1. Simulator** (dữ liệu giả OLTP, đáp án cài sẵn; có thêm `settle` cho file landing) | `2026-10-09-data-generator-design`, plan `2026-10-09-simulator-slice-1` | `DONE` (phạm vi lát 1: `payment_intent`, `payment_attempt`, 12 tháng) | `scripts/init.sh` (unit); `TOHAKU_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/oltp uv run --project simulator tohaku-sim check` | 2026-12-03: unit 165 passed; `tohaku-sim check` 16/16 PASS trên DB `oltp` (1.263.878 đơn, 2025-10-01 đến 2026-10-01). Lưu ý nguồn gốc: thư mục đáp án (`seed 42`, `config_hash 4fa5e806…`) sinh ngày 2026-10-20 và dùng lại, không sinh lại lần này; số đơn trong đáp án khớp đúng số `payment_intent` trong DB. Chưa kiểm `settle` |
| **S2. CDC PostgreSQL → Kafka** (Debezium) | `2026-10-19-cdc-slice-2-design`, plans `2026-10-20-cdc-slice-2` và `2026-10-20-cdc-real-source` | `BLOCKED` | `pipelines/ingestion/debezium/scripts/test-stack.sh unit\|source\|recovery\|wal-loss\|benchmark` | Unit: 256 passed (2026-12-02). CDC-01..14 và benchmark cần nguồn OLTP thật, chưa được bàn giao. Bảng chi tiết: `pipelines/ingestion/debezium/README.md#trạng-thái-nghiệm-thu` |
| **S2b. Avro và Schema Registry cho CDC** | `2026-10-21-cdc-avro-registry-design`, plan cùng tên, `decisions/008` | `BLOCKED` | `test-stack.sh registry` | Code và unit test có. Test tích hợp trên nguồn thật BLOCKED cùng S2 |
| **S3. Ingest Kafka → Iceberg** (Lakekeeper, RustFS, Trino, profile `lake`) | `2026-11-06-bronze-iceberg-ingest-design`, plan cùng tên; thiết kế lại ở `2026-11-07-bronze-raw-redesign-design` | `UNVERIFIED` | `.github/workflows/lake-integration.yml` (chạy stack Docker, nightly trên CI) | README nói code và test xanh trên stack local bằng fixture Avro. Chưa có lần chạy tích hợp nào được kiểm lại trong lần cập nhật này. Nghiệm thu với nguồn thật BLOCKED cùng S2 |
| **S4. Ba lớp `raw` → `events` → `core`** (dbt, Dagster lên lịch và bảo trì) | `2026-11-07-bronze-raw-redesign-design`, plan `2026-11-07-raw-events-core`, `decisions/009` | `UNVERIFIED` | `scripts/init.sh` (unit Dagster); `lake.yml` (dbt parse); `lake-integration.yml` | Unit Dagster: 318 passed (2026-12-02). dbt build và tích hợp chưa chạy lại. Ảnh chụp giao diện ở `docs/superpowers/evidence/2026-11-08-raw-events-core/` là bằng chứng cũ, không thay cho lần chạy mới |
| **S5. Củng cố lake cho production** | `2026-11-12-lake-production-hardening-design`, plan cùng tên | `UNVERIFIED` | như S4 | Chưa đọc spec để đối chiếu từng hạng mục với code; cần làm trước khi đổi trạng thái |
| **S6. Đối soát giao dịch capture** (Ibis, landing ingest, dbt recon) | `2026-11-13-recon-ibis-capture-design`, plan cùng tên, `decisions/010` | `UNVERIFIED` | như S4, thêm `tohaku-sim settle` | README nói đủ generator, nạp file landing, đối soát incremental và verify full-refresh; test toàn tuyến A10 chạy bằng fixture Avro. Chưa chạy lại. Ảnh chụp ở `docs/superpowers/evidence/2026-12-01-recon-ibis/` là bằng chứng cũ |

## Chưa bắt đầu

Theo `docs/02`: phí và biên lợi nhuận, refund và dispute/chargeback, sức khỏe connector realtime, gian lận (DS). Chưa có spec.

## Việc để đưa các lát `UNVERIFIED` về `DONE`

1. Chạy `lake-integration` một lần đầy đủ, local hoặc xem lần chạy gần nhất trên CI, rồi ghi ngày và kết quả vào S3, S4, S6.
2. Đọc spec S5 và đối chiếu từng hạng mục với code.
3. Viết tiêu chí xong riêng cho S3 đến S6 (hiện chỉ có tiêu chí chung ở trên).
