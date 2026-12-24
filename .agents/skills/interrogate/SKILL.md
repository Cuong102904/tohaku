---
name: interrogate
description: Adversarial code review for a PR or diff where every finding must be proven by a runnable command and observed output; unproven or style-only findings are dropped.
disable-model-invocation: true
---

# interrogate

Dùng để review phản biện một PR hoặc diff code trên `tohaku` theo luật duy nhất: **"Không có output chạy thật = không tính"**.

## Quy tắc sắt

1. **Phạm vi tìm lỗi:** Chỉ tìm lỗi ảnh hưởng tính đúng đắn, an toàn dữ liệu, idempotency, đối soát/phí/dispute, bảo mật, hoặc hiệu năng/tài nguyên thực tế.
2. **Bỏ qua hoàn toàn:**
   - Góp ý style, đặt tên, format, comment (đã có `scripts/check-gates.sh` và `ruff`).
   - "Rủi ro giả định" chỉ xảy ra nếu tương lai ai đó sửa code khác.
3. **Bằng chứng bắt buộc cho mỗi finding:**
   - File & dòng bị lỗi.
   - **Exact command** tái lập lỗi (`pytest`, `python3 -c ...`, `dbt parse`, `bash ...`).
   - **Observed output** (thực tế chạy ra) vs **Expected output** (nghiệp vụ yêu cầu).
4. **Tái kiểm chứng & Drop:**
   - Mọi finding không tự chạy lại được lệnh repro thì **bỏ (drop)**.
   - Cuối báo cáo luôn ghi rõ: `Kept: N | Dropped (unreproducible): M` kèm lý do ngắn cho từng mục bị drop.
