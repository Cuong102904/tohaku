## Thay đổi gì và vì sao

<!-- 2–5 dòng. Liên kết spec/plan/decision liên quan (docs/superpowers/specs/…, docs/decisions/NNN-…). -->

## Bằng chứng kiểm thử

<!-- Dán lệnh đã chạy và dòng kết quả cuối. Case cần nguồn mà chưa chạy được thì ghi BLOCKED, không ghi PASS. -->

- [ ] `uv run ruff check . && uv run ruff format --check .`
- [ ] `scripts/test-stack.sh unit`
- [ ] Integration (`scripts/test-stack.sh source|recovery|registry|wal-loss`): đã chạy / BLOCKED / không liên quan

## Checklist

- [ ] Không có dữ liệu thẻ, dữ liệu cá nhân thật, password hay secret đã resolve (kể cả trong log, evidence, fixture)
- [ ] Connector/acquirer giả lập dùng tên hư cấu
- [ ] Code, comment, tên biến bằng tiếng Anh; tài liệu trong `docs/` và README bằng tiếng Việt
- [ ] Đổi hành vi, lệnh hoặc cấu hình thì đã cập nhật README của module
- [ ] Quyết định mới có file `docs/decisions/NNN-…`; không sửa nội dung quyết định cũ
- [ ] Không reset slot/offset để "sửa" lỗi; không thêm bước chạm vào DB nguồn ngoài namespace `_test`

## Rủi ro và việc còn lại

<!-- Điều reviewer cần soi kỹ, giới hạn đã biết, việc để PR sau. -->
