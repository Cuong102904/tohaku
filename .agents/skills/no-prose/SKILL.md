---
name: no-prose
description: Audit agent-facing markdown (AGENTS.md, skills, rules), replace mechanically enforceable rules with executable checks (check-gates.sh, pyproject.toml, .githooks, tests), verify each check fails on a real violation, then delete the replaced prose.
disable-model-invocation: true
---

# no-prose

Mục tiêu: biến các quy tắc lặp lại trong file hướng dẫn agent thành kiểm tra cơ học, rồi xóa đoạn văn xuôi trùng lặp để giữ context gọn. Chỉ chạy khi người dùng chủ động gọi (cuối một lát cắt hoặc khi một lỗi phải nhắc lần thứ 2).

## Quy trình 4 bước

### 1. Inventory & Phân loại
- Đọc phạm vi được chỉ định (mặc định: `AGENTS.md` và `docs/agents/**`). Ghi lại kích thước (số dòng, số byte) trước khi sửa.
- Phân loại từng quy tắc thành 3 nhóm:
  1. **Trùng lặp với code/config/check đã có** (đã được `pyproject.toml`, `scripts/check-gates.sh`, `.githooks/`, CI thực thi) -> đánh dấu **Xóa**.
  2. **Kiểm tra cơ học được** -> đánh dấu **Chuyển thành check**.
  3. **Phán đoán nghiệp vụ / guardrail rủi ro cao chưa code hóa được** -> đánh dấu **Giữ** (nếu chỉ dùng cho một loại task, cân nhắc tách sang on-demand skill).

### 2. Enforce First (Đặt check đúng tầng của `tohaku`)
- Import boundary / style / API cấm dùng trong Python -> `pyproject.toml` (`ruff` / `banned-api`) + `scripts/check-gates.sh`.
- Policy dữ liệu nhạy cảm -> `pipelines/ingestion/debezium/tests/unit/test_policy.py`.
- Quy ước git (commit message, chặn push `origin`) -> `.githooks/` (`commit-msg`, `pre-commit`, `pre-push`).
- Quy ước dbt / cấu trúc model-test -> `scripts/check-gates.sh` hoặc CI `.github/workflows/lake.yml`.
- **Bắt buộc:** Thông báo lỗi của check mới phải nêu rõ *vì sao sai* và *cách sửa* (đóng vai trò hướng dẫn đúng lúc thay cho đoạn prose sắp xóa).

### 3. Verify Fail (Red -> Green)
- Với mỗi check mới, cố tình tạo một vi phạm giả (hoặc unit test) và chạy check để **chứng minh check thực sự fail** với thông báo rõ ràng.
- Hoàn tác vi phạm giả, chạy `scripts/check-gates.sh` để xác nhận xanh.

### 4. Delete Dead Prose & Báo cáo
- Chỉ sau khi Bước 3 đã chứng minh check bắt lỗi thành công mới xóa đoạn văn xuôi tương ứng trong `AGENTS.md` (không giữ song song cả prose lẫn check).
- **Guardrail an toàn:** Tuyệt đối không xóa quy tắc bảo mật, dữ liệu thẻ/PII, hay vận hành dựa trên giả định — chỉ xóa khi check thực tế đã verify fail.
- Trả về bảng tổng kết: kích thước file trước/sau, các check đã thêm (kèm kết quả verify fail), và các quy tắc giữ lại.
