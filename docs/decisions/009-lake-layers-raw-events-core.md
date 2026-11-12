# 009 — Tầng lake raw/events/core, khử trùng ở core, dữ liệu nhạy cảm theo từng loại cột

- **Trạng thái:** Đã chấp nhận và đã cài đặt (branch `refactor/raw-events-core`)
- **Ngày:** 2026-11-07 và 2026-11-08 (đặt lại tên các tầng); tách thành file riêng ngày 2026-11-13
- **Thay thế một phần:** `006` mục 2 (các tầng dữ liệu), mục 3.2 (khử trùng ở bronze), mục 3.3 (chọn phiên bản ở silver), mục 3.7 (dữ liệu nhạy cảm) và bước 4 trong danh sách lát cắt của mục 4. Các mục khác của `006` giữ nguyên.

Nội dung này lúc đầu được sửa thẳng vào `006` (commit `cc331fb`). Theo quy ước của repo (không sửa nội dung quyết định cũ), `006` được trả về bản gốc và các thay đổi nằm ở file này.

## Bối cảnh

`006` đặt ba tầng `bronze`, `silver`, `gold`. CDC đi qua `bronze.cdc_<bảng>_raw` (có thể trùng, giữ ngắn hạn) rồi `MERGE` chỉ-insert sang `bronze.cdc_<bảng>`. `006` cũng yêu cầu loại toàn bộ cột bí mật và PII ngay tại Debezium.

Khi làm lát sink và dbt, có ba điểm phải đổi:

- Khách xác nhận (2026-11-07) envelope Debezium nguyên bản phải **giữ vĩnh viễn**, để dựng lại được khi logic flatten sai. Bảng "raw" không còn là staging ngắn hạn.
- Flatten trong sink (`DebeziumTransform`) làm mất `before` và `source.lsn`, nên flatten phải làm bằng dbt sau sink.
- Phát hiện gian lận và đối soát cần một số định danh. Xoá hết PII thì các bài toán này không làm được.

Tên `bronze/silver/gold` không nói lên chức năng của từng bảng, nên các tầng được đặt lại tên theo chức năng (chốt 2026-11-08).

## Quyết định

### 1. Các tầng dữ liệu (thay `006` mục 2)

Các tầng là namespace trong catalog, đặt tên theo chức năng: `raw`, `events`, `core`, `marts`, `dq`, và về sau là `ml`. Khi giải thích với khách: raw + events ≈ bronze, core ≈ silver, marts ≈ gold. Semantic layer, nếu có, đứng trên `marts` và không phải một schema bảng.

- **raw** và **events**: dữ liệu "đã nhận gì", chưa có logic nghiệp vụ.
  - CDC đi qua hai bảng:
    - `raw.<bảng>`: envelope Debezium nguyên bản do sink ghi, bất biến, **giữ vĩnh viễn** để chạy lại khi logic flatten sai. Hệ quả: định danh cá nhân không được lọt vào đây ở dạng rõ (mục 4).
    - `events.<bảng>`: bảng dbt đã flatten và ép kiểu, append-only, mỗi dòng là một thay đổi, kèm `op`, `lsn`, thời điểm nguồn và vị trí Kafka, partition theo thời điểm nguồn. **Vẫn giữ các dòng trùng kỹ thuật.**
  - File nạp nguyên văn, kèm tên file, `file_hash` và số dòng.
- **core**: "trạng thái đúng là gì". Gồm trạng thái hiện tại, lịch sử trạng thái, settlement theo format chung (`03` §3.3) và bảng tham chiếu SCD2.
- **marts**: phục vụ dashboard, đối soát, DS. **Thiết kế để tài liệu sau.**

### 2. Khử trùng kỹ thuật ở bước đầu của core (thay `006` mục 3.2)

- Bản trùng do at-least-once (Debezium restart, retry của sink, replay) bị loại ở `core.stg_<bảng>` theo khóa `(bảng, khóa chính, lsn)`. Bước này có tính xác định và tách khỏi việc chọn phiên bản (mục 3). `events` giữ nguyên bản trùng để đo được tỷ lệ trùng.
- Flatten (gỡ `before`/`after` theo `op`, ép kiểu) làm một lần ở bước `raw` → `events` bằng dbt, không làm ở sink (`DebeziumTransform` làm mất `before` và `source.lsn`) và không làm ở core.
- Bật exactly-once ở Kafka Connect nếu phiên bản hỗ trợ, nhưng tính đúng không phụ thuộc vào nó.
- File trùng `file_hash` thì bị bỏ qua ngay khi nạp.

### 3. Chọn phiên bản ở core (thay `006` mục 3.3)

Giữ nguyên quy tắc của `006` mục 3.3, chỉ đổi tầng từ silver sang core:

- Lấy bản có `lsn` lớn nhất trong tập "dòng mới + dòng hiện có của cùng khóa", để event cũ đến muộn không ghi đè bản mới.
- Không dùng kiểu "giá trị không null mới hơn thì ghi đè", vì với CDC, null là giá trị thật.
- Đặt `REPLICA IDENTITY FULL` để Postgres luôn gửi đủ dòng.

### 4. Dữ liệu nhạy cảm vào lake theo từng loại cột, không loại hết (thay `006` mục 3.7)

- Cột bí mật (khóa, mật khẩu, dữ liệu thẻ đầy đủ) bị loại ngay tại Debezium.
- Định danh cần cho phát hiện gian lận và đối soát được **tokenization** xác định (keyed HMAC, khóa nằm ngoài lake) thay vì xóa. Dữ liệu đã tokenization vẫn là dữ liệu cá nhân, cần pháp chế xác nhận.
- Cột đã mã hóa ở tầng ứng dụng (BYTEA) thì không tokenization lại.
- Phân loại chi tiết từng cột và cách quản lý khóa chốt trong spec.

### 5. Thứ tự lát cắt (thay bước 4 trong `006` mục 4)

Bước 4 đổi từ "Trino + dbt (bronze khử trùng, một bảng silver)" thành "Trino + dbt (`events` flatten, một bảng `core`)". Các bước khác giữ nguyên.

## Hệ quả

- Spec `docs/superpowers/specs/2026-11-07-bronze-raw-redesign-design.md` là spec của lát làm theo quyết định này.
- `raw` không bao giờ bị `DELETE`, nên phần lưu trữ tăng theo thời gian. Compaction và hạn giữ snapshot do job `maintenance` của Dagster đảm nhiệm.
- Tokenization chưa được cài đặt: spec trên đòi một tài liệu kiểm kê cột riêng trước khi làm. Cho tới lúc đó, chỉ dữ liệu giả lập được vào lake.
