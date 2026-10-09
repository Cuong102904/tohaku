# Thiết kế tài liệu tham chiếu schema OLTP

## Mục tiêu

Tạo một tài liệu giúp người đọc hiểu OLTP của POC dựa trên schema Hyperswitch: hệ thống có những bảng lõi nào, mỗi bảng lưu loại thông tin gì, và các cột của chúng có ý nghĩa ra sao. Tài liệu hướng đến người mới tìm hiểu nghiệp vụ thanh toán và cần lần theo nguồn dữ liệu của các KPI.

Đây là tài liệu tham chiếu cho schema đã chọn dùng, không phải đề xuất sửa hoặc tự thiết kế lại schema Hyperswitch.

## Phạm vi và nguồn chuẩn

- Dùng phiên bản Hyperswitch v1 đã chốt trong `docs/decisions/001-use-hyperswitch-schema.md`, tại commit `1592793`.
- Chỉ mô tả các bảng lõi POC dự kiến dùng, không liệt kê toàn bộ schema Hyperswitch.
- Với mỗi bảng được đưa vào phạm vi, ghi đầy đủ các cột của bảng đó; không chỉ ghi các cột được dùng trực tiếp cho KPI.
- Dùng migrations tại commit đã chốt để xác minh kiểu dữ liệu và thuộc tính PostgreSQL. Dùng `crates/diesel_models/src/schema.rs` để đối chiếu định nghĩa bảng của Hyperswitch.
- Không tự suy diễn rằng ID có quan hệ khóa ngoại nếu schema không khai báo quan hệ đó. Quan hệ logic phải được đánh dấu rõ.
- Settlement và biểu phí là nguồn ngoài OLTP, không đưa chúng thành bảng Hyperswitch.

## Độc giả và cách dùng

Độc giả có thể chưa quen thuật ngữ database hoặc thanh toán. Tài liệu cần bắt đầu từ mục đích bảng và luồng dữ liệu, sau đó mới đi vào danh sách cột. Có thể dùng tài liệu để trả lời:

1. Một giao dịch và các lần thử thanh toán được lưu ở đâu?
2. Dữ liệu capture, refund, dispute và cấu hình connector nằm ở bảng nào?
3. Cột nào là nguồn trực tiếp cho KPI, cột nào cần biến đổi, và dữ liệu nào phải lấy từ nguồn khác?

## Cấu trúc tài liệu dự kiến

1. **Mục đích và phiên bản nguồn** — nêu rõ đây là schema Hyperswitch v1 ở commit đã chốt, dựng trên PostgreSQL.
2. **Sơ đồ quan hệ logic** — minh họa các bảng trong phạm vi cùng các liên kết qua ID; ghi chú rằng schema có thể không khai báo foreign key.
3. **Danh mục bảng** — tên bảng, vai trò nghiệp vụ, và nhóm KPI/luồng mà bảng hỗ trợ.
4. **Từ điển dữ liệu từng bảng** — với mỗi cột: tên chính xác, kiểu PostgreSQL, nullable/default nếu có, diễn giải dễ hiểu, và cách POC dự kiến dùng.
5. **Liên hệ với KPI và nguồn khác** — phân biệt dữ liệu đọc trực tiếp, dữ liệu cần suy ra/tính toán, và dữ liệu không có trong OLTP.
6. **Lưu ý về dữ liệu** — JSONB, BYTEA/mã hóa, tiền theo minor unit, timestamp/timezone, enum/status và giới hạn lịch sử trạng thái.
7. **Nguồn tham khảo** — liên kết tới commit Hyperswitch và các migration liên quan.

## Nguyên tắc ghi từ điển dữ liệu

- Giữ nguyên tên bảng và cột như schema nguồn; giải thích bằng tiếng Việt, có thể kèm tên khái niệm tiếng Anh.
- Ghi kiểu PostgreSQL cụ thể theo migration (ví dụ `TEXT`, `UUID`, `JSONB`, `BYTEA`, `TIMESTAMP WITH TIME ZONE`) thay vì chỉ ghi kiểu Rust/Diesel.
- Phân biệt kiểu dữ liệu với ý nghĩa nghiệp vụ. Ví dụ, một cột số nguyên lưu số tiền theo minor unit cần được giải thích riêng.
- Đánh dấu rõ đâu là thông tin xác minh trực tiếp từ schema/migration, đâu là diễn giải nghiệp vụ từ tên cột và cách Hyperswitch sử dụng.
- Không tự gán nghĩa cho giá trị enum chưa xác minh; dẫn nguồn enum hoặc nêu giới hạn nếu chưa đủ căn cứ.
- Với JSONB, mô tả cấu trúc/thuộc tính chỉ khi xác minh được từ model hoặc code; không giả định mọi record có cùng shape.
- Field nhạy cảm hoặc mã hóa phải được cảnh báo để người đọc không dùng trực tiếp trong dữ liệu analytics hay ví dụ công khai.

## Ngoài phạm vi

- Tự tạo hoặc chỉnh sửa schema OLTP.
- Liệt kê mọi bảng của Hyperswitch.
- Định nghĩa lại công thức KPI (thuộc `docs/02-business-problems.md`).
- Định nghĩa format settlement/fee hoặc luật sinh dữ liệu giả (thuộc các tài liệu nguồn dữ liệu và fake-data rules).
- Triển khai pipeline, CDC hoặc code sinh dữ liệu.

## Tiêu chí hoàn thành tài liệu

- Danh sách bảng khớp với phạm vi POC đã chọn và thống nhất với quyết định 001.
- Mỗi bảng trong phạm vi có đủ cột theo schema nguồn tại commit đã chốt.
- Tên, kiểu PostgreSQL và nullability/default được kiểm tra từ migration/schema nguồn, không dựa riêng vào suy đoán.
- Các liên kết không khai báo bằng foreign key được thể hiện là quan hệ logic.
- Mỗi giải thích cột phân biệt rõ ý nghĩa, vai trò nguồn dữ liệu và cách POC dự kiến dùng.
- Tài liệu nói rõ OLTP không chứa settlement và biểu phí.
- `README.md` liên kết tới tài liệu mới đúng thứ tự trong lộ trình đọc.

## Câu hỏi cần xác minh khi soạn tài liệu

- Danh sách cụ thể các bảng lõi POC cần được xác nhận từ phạm vi KPI/nguồn hiện tại; quyết định 001 mới nêu khoảng 12 bảng và trỏ tới tài liệu này để liệt kê.
- Một số nội dung, như hình dạng thực tế của JSONB, cần đối chiếu với model/code tại đúng commit trước khi mô tả.
- Nếu thiếu căn cứ về nghĩa nghiệp vụ của một field, ghi rõ chưa xác minh thay vì tự suy đoán.
