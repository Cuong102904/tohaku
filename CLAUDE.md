# CLAUDE.md

## Dự án

Dự án thật: nền tảng dữ liệu cho một PSP / payment orchestrator. POC chỉ là một giai đoạn trong lộ trình, dùng để demo và làm đề xuất cho khách hàng. Trọng tâm là **OLAP**: OLTP chỉ là nguồn đầu vào. Xem `README.md` để biết lộ trình, phạm vi và trạng thái.

## Giai đoạn hiện tại

Giai đoạn 1 (POC). Tài liệu nghiệp vụ `docs/01`–`05` đã xong. Lát 2 (CDC PostgreSQL → Kafka) đã có code ở `pipelines/` và
`infra/`; nguồn dữ liệu (PostgreSQL, schema, bộ sinh dữ liệu) do bên khác làm và chưa nằm trong repo. Bằng chứng chạy hiện
có là trên PostgreSQL tạm, chưa nghiệm thu trên nguồn bàn giao: xem `pipelines/ingestion/debezium/README.md`.

## Quy ước tài liệu

- Tên file viết bằng tiếng Anh, có số thứ tự đọc (`01-…`, `02-…`). Nội dung viết bằng tiếng Việt.
- Thuật ngữ nghiệp vụ giữ nguyên tiếng Anh (authorize, capture, chargeback…). Lần đầu xuất hiện thì giải thích. Dùng đúng từ trong `docs/01-payment-basics.md` phần "Từ điển".
- KPI có ID dạng `KPI-<NHÓM>-NN` (ví dụ `KPI-PERF-01`). Các tài liệu khác tham chiếu KPI bằng ID này.
- Quyết định mới thì thêm file `docs/decisions/NNN-ten-ngan.md` theo mẫu của các file đã có. Không sửa nội dung quyết định cũ; nếu đổi quyết định thì viết file mới và ghi file nào thay thế file nào.
- Spec kỹ thuật lưu ở `docs/superpowers/specs/`.
- Trước khi sửa cách quản lý, đăng ký hoặc vận hành CDC (tooling `tohaku-cdc`, bootstrap, connector), đọc `docs/decisions/008-cdc-tooling-custom-cli.md` để biết đánh đổi hiện tại và các chốt an toàn không được làm mất; `009` và `010` sửa đổi một phần phần giám sát của `008`; `011` bỏ exactly-once và chốt cách xử lý slot mất WAL.

## Quy ước code & git

- Comment trong code, docstring, tên biến/hàm viết bằng **tiếng Anh**. Tài liệu trong `docs/` vẫn viết tiếng Việt.
- Commit message **không** thêm dòng `Co-Authored-By` (hay bất kỳ dòng attribution nào cho AI). PR description cũng không thêm dòng "Generated with …".
- Remote `origin` (`git@github.com:theinfitech/tohaku.git`) là repo của khách. **Không bao giờ** fetch, pull, push hay làm bất kỳ thao tác nào với `origin`. Remote làm việc là `customer`; luôn ghi rõ tên remote (`git push -u customer <nhánh>`), không dùng `git fetch --all` hay `git remote update`.

## Quy ước dữ liệu

- **Không bao giờ dùng dữ liệu thẻ hay dữ liệu cá nhân thật.** Mọi dữ liệu đều là giả lập.
- Mỗi bộ dữ liệu phải ghi rõ nguồn gốc: *thật*, *theo mẫu tham khảo* hay *giả lập*. Không trộn ngữ nghĩa giữa các bộ dữ liệu (ví dụ PaySim là nguồn riêng, xem `docs/decisions/004`).
- Connector và acquirer giả lập dùng **tên hư cấu**, không dùng tên thương hiệu thật.
- Số tiền trong OLTP lưu ở đơn vị nhỏ nhất của tiền tệ (minor unit), theo cách Hyperswitch làm.

## Tham khảo Hyperswitch

- Repo: https://github.com/juspay/hyperswitch (Apache 2.0). Commit đã khảo sát: `1592793` (2026-10-08).
- Chỉ dùng **schema v1** (`migrations/`, `crates/diesel_models/src/schema.rs`). Bỏ qua `v2_migrations/`.
- Không copy code Hyperswitch vào repo này. Chỉ ghi đường dẫn file và commit khi trích dẫn.
- Enum trạng thái: `crates/common_enums/src/enums.rs`. Metric analytics của chính Hyperswitch: `crates/analytics/docs/clickhouse/scripts/`.
