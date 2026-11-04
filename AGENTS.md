# CLAUDE.md

## Dự án

Dự án thật: nền tảng dữ liệu cho một PSP / payment orchestrator. POC chỉ là một giai đoạn trong lộ trình, dùng để demo và làm đề xuất cho khách hàng. Trọng tâm là **OLAP**: OLTP chỉ là nguồn đầu vào. Xem `README.md` để biết lộ trình, phạm vi và trạng thái.

## Giai đoạn hiện tại

Giai đoạn 1: POC, xây từng lát cắt theo `docs/decisions/006`. `docs/05-fake-data-rules.md` đã duyệt. Generator dữ liệu giả nằm ở `simulator/` (đóng vai PSP và acquirer, chỉ ghi vào Postgres OLTP và `.data/`); nền tảng dữ liệu sẽ nằm ở `platform/`. Hai bên không import lẫn nhau.

## Quy ước tài liệu

- Tên file viết bằng tiếng Anh, có số thứ tự đọc (`01-…`, `02-…`). Nội dung viết bằng tiếng Việt.
- Thuật ngữ nghiệp vụ giữ nguyên tiếng Anh (authorize, capture, chargeback…). Lần đầu xuất hiện thì giải thích. Dùng đúng từ trong `docs/01-payment-basics.md` phần "Từ điển".
- KPI có ID dạng `KPI-<NHÓM>-NN` (ví dụ `KPI-PERF-01`). Các tài liệu khác tham chiếu KPI bằng ID này.
- Quyết định mới thì thêm file `docs/decisions/NNN-ten-ngan.md` theo mẫu của các file đã có. Không sửa nội dung quyết định cũ; nếu đổi quyết định thì viết file mới và ghi file nào thay thế file nào.
- Spec kỹ thuật lưu ở `docs/superpowers/specs/`.

## Quy ước code & git

- Comment trong code, docstring, tên biến/hàm viết bằng **tiếng Anh**. Tài liệu trong `docs/` vẫn viết tiếng Việt.
- Commit message **không** thêm dòng `Co-Authored-By` (hay bất kỳ dòng attribution nào cho AI). PR description cũng không thêm dòng "Generated with …".

## Phối hợp nhiều agent

- Remote: **không đụng `origin`** (repo của khách, push đã bị khoá). Chỉ push lên `customer`.
- Không commit hay push khi chưa được yêu cầu.
- Mỗi tác vụ có thay đổi code dùng branch/worktree riêng. Trước khi sửa, xem `git status`; không ghi đè thay đổi có sẵn.
- Không reset, clean, stash, `push --force` hay xoá worktree/branch khi chưa được yêu cầu.
- Khi bàn giao, ghi rõ file đã đổi, test đã chạy và phần còn blocked (trong PR hoặc plan ở `docs/superpowers/plans/`). Không giả định agent khác đọc được lịch sử hội thoại.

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
