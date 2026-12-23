# AGENTS.md

## Dự án

Dự án thật: nền tảng dữ liệu cho một PSP / payment orchestrator, xây để chạy production. Không còn là POC: code, test và thiết kế phải theo chuẩn production và tính tới scale ngay từ đầu, không làm đơn giản với lý do "chỉ là demo". Trọng tâm là **OLAP**: OLTP chỉ là nguồn đầu vào. Xem `README.md` để biết lộ trình, phạm vi và trạng thái.

## Giai đoạn hiện tại

Giai đoạn đầu của dự án thật: hoàn thiện nghiệp vụ và logic code, test toàn tuyến ở local, rồi mới triển khai production (hạ tầng và vận hành quyết định sau). Phạm vi là cả 4 bài toán: hiệu suất thanh toán, đối soát, phí và biên lợi nhuận, refund và dispute/chargeback (`docs/02`). Xây từng lát cắt theo `docs/decisions/006`, mỗi lát có spec và plan riêng.

- Dữ liệu là giả lập cho tới khi go-live. Nó chỉ là test fixture, không phải mục tiêu của dự án.
- `simulator/` đóng vai hệ thống bên ngoài (PSP và acquirer): chỉ ghi vào Postgres OLTP, thư mục landing và `.data/`, kèm đáp án cài sẵn để kiểm tra độ đúng của pipeline. Luật sinh dữ liệu ở `docs/05-fake-data-rules.md`.
- Nền tảng dữ liệu nằm ở `pipelines/` (cấu hình vận hành ở `infra/`, xem `docs/decisions/007`). Nền tảng đọc nguồn qua hợp đồng dữ liệu thật (CDC, file landing, bảng tham chiếu); khi go-live chỉ đổi nguồn bằng cấu hình, không viết lại code. Simulator và nền tảng không import lẫn nhau.

## Chuẩn production

- Không có lựa chọn "chỉ dành cho POC". Nếu một thiết lập tạm thời buộc phải dùng ở local, ghi rõ nó là gì, vì sao, và môi trường thật phải làm gì; không để nó trở thành mặc định.
- Mọi bước pipeline idempotent, chịu được dữ liệu trùng, đến muộn và file gửi lại (`docs/decisions/006` mục 3). Xử lý cả đường lỗi, không chỉ đường thuận.
- Trước khi báo xong, chạy `scripts/check-gates.sh` (agent nào cũng chạy được; Claude Code tự chạy qua Stop hook; git `pre-commit` hook trong `.githooks/` tự chạy sau khi cài bằng `scripts/setup-hooks.sh` hoặc `scripts/init.sh --install-hooks`). Lỗi in ra đã nêu cách sửa. Quy tắc nào phải nhắc lần thứ hai thì biến thành kiểm tra tự động (lint, test, CI) qua skill `no-prose` (`.agents/skills/no-prose/SKILL.md`), không thêm văn bản ở đây. Ranh giới import simulator và nền tảng nằm ở `banned-api` trong `pyproject.toml` từng project; CI (`security.yml`, `lake.yml`, `simulator.yml`) là lớp chặn cuối, độc lập với agent.
- Có hợp đồng dữ liệu (schema, kiểm tra toàn vẹn, kiểm tra tương thích khi nguồn đổi) cho mỗi nguồn đầu vào.
- Có test tự động cho từng lát và test toàn tuyến; độ đúng của đối soát và phí được kiểm bằng đáp án của simulator.
- Secret không nằm trong repo; không để dữ liệu nhạy cảm vào lake.
- Thiết kế partition, compaction và giới hạn tài nguyên có chủ đích theo quy mô cần chịu tải, ghi trong spec của lát tương ứng.

## Quy tắc khi thiết kế (spec và plan)

1. Đọc code liên quan và tài liệu chính thức của công cụ (dbt-trino, Trino, Iceberg, Dagster, Debezium) trước khi đề xuất. Mỗi khẳng định kỹ thuật kèm link hoặc đường dẫn file; không có nguồn thì ghi "GIẢ ĐỊNH:" và đưa vào danh sách cần xác minh.
2. Nêu nguyên nhân gốc trước giải pháp. Giải pháp chỉ xử lý triệu chứng (DISTINCT, retry, try/except, hard-code) thì ghi rõ là "vá tạm" và vì sao chưa sửa gốc.
3. Đưa 2–4 phương án, trong đó có "dùng tính năng sẵn có của công cụ" và "giữ nguyên". Mỗi phương án nêu cách hoạt động, chi phí vận hành, rủi ro dữ liệu, độ phức tạp; kết thúc bằng khuyến nghị.
4. Mỗi thiết kế dữ liệu trả lời: idempotent không, chạy lại và backfill thế nào, dữ liệu đến muộn và schema đổi ra sao, múi giờ (ngày VN so với UTC), kiểm chứng bằng phép kiểm tra nào, đáp án kiểm chứng có độc lập với code được kiểm không.
5. Không thêm abstraction, config hay tầng mới khi chưa có yêu cầu cụ thể cần nó.
6. Sau khi ghi spec hoặc plan vào `docs/superpowers/`, cho subagent `plan-critic` (`docs/agents/plan-critic.md`, symlink tại `.claude/agents/plan-critic.md`) review rồi sửa mọi BLOCKER và MAJOR trước khi trình bày. Claude Code tự nhắc việc này qua hook `.claude/hooks/review-plan.sh`; agent khác đọc file prompt đó và làm tay.

7. Mỗi model dbt mới hoặc đổi logic phải có test tích hợp trong `pipelines/orchestration/dagster/tests/integration/test_dbt_*.py` chạy model hai lần liền và khẳng định lần hai không đổi kết quả (mẫu: `test_second_run_without_new_input_merges_zero_rows`). Cổng `scripts/check-gates.sh` chỉ chạy `dbt parse` offline; test tích hợp cần stack `lake` nên chạy ở CI `lake-integration` hoặc tay.

## Quy ước tài liệu

- Tên file viết bằng tiếng Anh, có số thứ tự đọc (`01-…`, `02-…`). Nội dung viết bằng tiếng Việt.
- Thuật ngữ nghiệp vụ giữ nguyên tiếng Anh (authorize, capture, chargeback…). Lần đầu xuất hiện thì giải thích. Dùng đúng từ trong `docs/01-payment-basics.md` phần "Từ điển".
- KPI có ID dạng `KPI-<NHÓM>-NN` (ví dụ `KPI-PERF-01`). Các tài liệu khác tham chiếu KPI bằng ID này.
- Quyết định mới thì thêm file `docs/decisions/NNN-ten-ngan.md` theo mẫu của các file đã có. Không sửa nội dung quyết định cũ; nếu đổi quyết định thì viết file mới và ghi file nào thay thế file nào.
- Spec kỹ thuật lưu ở `docs/superpowers/specs/`.
- Bản xem HTML của spec/plan (để review, không commit): `python3 scripts/superpowers-html.py [--open FILE.md]`. Claude Code tự sinh lại sau mỗi lần `Write`/`Edit` qua hook; agent khác chạy tay sau khi ghi spec hoặc plan.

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
