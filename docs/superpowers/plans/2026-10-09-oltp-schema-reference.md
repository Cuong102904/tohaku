# OLTP Schema Reference Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Tạo tài liệu tiếng Việt mô tả các bảng OLTP lõi POC lấy từ Hyperswitch v1 và giải thích các cột của chúng.

**Architecture:** Giữ nguyên schema Hyperswitch tại commit `1592793`; tài liệu chỉ là lớp giải thích, không tạo schema mới. Dùng migrations để xác minh kiểu PostgreSQL và thuộc tính cột, `schema.rs` để đối chiếu bảng, rồi nối bảng/cột với các KPI hiện tại.

**Tech Stack:** Markdown, Mermaid ER diagram; Hyperswitch v1/PostgreSQL làm nguồn tham chiếu.

**Spec:** `docs/superpowers/specs/2026-10-09-oltp-schema-reference-design.md`

## Global Constraints

- Chỉ mô tả các bảng lõi POC, không liệt kê toàn bộ schema Hyperswitch.
- Với mỗi bảng trong phạm vi, ghi đầy đủ cột ở commit `1592793`.
- Dùng migrations để xác minh kiểu PostgreSQL, nullability và default; không dựa riêng vào kiểu Rust/Diesel.
- Đánh dấu quan hệ logic riêng, không biến chúng thành tuyên bố về foreign key nếu schema không khai báo.
- Không đưa settlement hoặc biểu phí vào OLTP; chúng là nguồn ngoài.
- Không tự suy diễn ý nghĩa enum, JSONB hoặc field nhạy cảm khi chưa có bằng chứng từ source.
- Không thay đổi schema hoặc sửa công thức KPI trong tài liệu này.

## Review Focus

- Thiếu bảng cần cho KPI/luồng POC — đối chiếu từng nhóm KPI trong `docs/02-business-problems.md` với danh mục bảng.
- Sai kiểu dữ liệu, nullable hoặc default — đối chiếu từng cột với migration tại commit đã ghim.
- Diễn giải nghiệp vụ bị đoán từ tên cột — gắn nhãn/chú thích các diễn giải chưa được xác minh bằng model hoặc code.
- Quan hệ ID bị mô tả nhầm thành foreign key — rà ERD và ghi rõ quan hệ logic.
- JSONB, dữ liệu mã hóa, tiền và timestamp bị giải thích thiếu ngữ cảnh — rà các lưu ý dữ liệu so với source và quyết định hiện có.

---

### Task 1: Chốt danh mục bảng lõi và luồng quan hệ

**Files:**
- Create: `docs/04-oltp-schema-reference.md`
- Reference: `docs/02-business-problems.md`
- Reference: `docs/decisions/001-use-hyperswitch-schema.md`
- Reference: Hyperswitch commit `1592793`, migrations và `crates/diesel_models/src/schema.rs`

**Interfaces:**
- Consumes: KPI, giả định ngày quy về, chiều phân tích, và phạm vi nguồn đã chốt.
- Produces: Phần mở đầu, phiên bản nguồn, danh mục bảng, lý do chọn bảng, và Mermaid ERD thể hiện các quan hệ logic.

- [ ] **Step 1: Đối chiếu từng nhóm KPI với bảng nguồn tại Hyperswitch commit `1592793`**

Ghi các candidate table cho hiệu suất, đối soát, phí, refund/dispute và chiều phân tích. Phân biệt bảng OLTP với settlement/fee source ngoài. Chỉ đưa bảng vào phạm vi khi có cột/quan hệ phục vụ một luồng hoặc chiều POC đã nêu trong docs/02.

- [ ] **Step 2: Xác minh tên bảng và quan hệ từ source**

Đối chiếu tên bảng/cột ID từ `schema.rs` và migrations. Trong ERD, biểu diễn các liên kết theo ID như quan hệ logic; chú thích nơi không có foreign key.

- [ ] **Step 3: Viết phần mục đích, phiên bản và danh mục bảng vào `docs/04-oltp-schema-reference.md`**

Nêu rõ đây là tài liệu tham chiếu schema Hyperswitch v1 tại commit `1592793`, không phải schema do dự án tự thiết kế. Mỗi bảng có tên nguyên gốc, mục đích ngắn gọn, và luồng/KPI dùng nó.

- [ ] **Step 4: Thêm Mermaid ERD cho đúng danh mục đã xác minh**

Chỉ đưa bảng nằm trong phạm vi; nối theo ID hiện hữu và thêm chú thích quan hệ logic/thiếu FK nếu cần.

### Task 2: Viết data dictionary đầy đủ cho từng bảng

**Files:**
- Modify: `docs/04-oltp-schema-reference.md`
- Reference: Hyperswitch migrations và `crates/diesel_models/src/schema.rs` tại commit `1592793`
- Reference: model/code của các field cần giải nghĩa nghiệp vụ

**Interfaces:**
- Consumes: Danh mục bảng đã xác minh trong Task 1.
- Produces: Một mục riêng cho mỗi bảng, chứa toàn bộ cột tại source commit và bảng từ điển dữ liệu.

- [ ] **Step 1: Trích danh sách cột và thuộc tính vật lý cho từng bảng**

Với mỗi cột, ghi tên chính xác, kiểu PostgreSQL, nullable và default theo migration. Kiểm tra số lượng/tên cột khớp định nghĩa bảng trong `schema.rs`.

- [ ] **Step 2: Viết ý nghĩa và cách dùng cho từng cột**

Thêm mô tả tiếng Việt dễ hiểu, vai trò dữ liệu, KPI/luồng liên quan và nhãn nguồn ý nghĩa: xác minh từ code/schema hoặc diễn giải cần thận trọng. Không bỏ qua cột chỉ vì nó không trực tiếp vào KPI.

- [ ] **Step 3: Ghi chú các nhóm cột cần ngữ cảnh đặc biệt**

Giải thích JSONB chỉ theo cấu trúc xác minh được; cảnh báo field nhạy cảm/mã hóa; mô tả tiền theo minor unit và lưu ý timezone/timestamp theo source. Không tự gán meaning cho enum chưa kiểm chứng.

- [ ] **Step 4: Thêm bảng ánh xạ từ KPI/luồng đến nguồn dữ liệu**

Với KPI/luồng trong scope hiện tại, nêu bảng/cột đọc trực tiếp, phần cần biến đổi/suy ra, và dữ liệu còn thiếu phải lấy từ settlement hoặc biểu phí bên ngoài.

### Task 3: Rà soát nguồn và nối tài liệu vào lộ trình đọc

**Files:**
- Modify: `docs/04-oltp-schema-reference.md`
- Modify: `README.md`

**Interfaces:**
- Consumes: Nội dung và bảng ánh xạ từ Task 1–2.
- Produces: Tài liệu có nguồn tham khảo và README liên kết đúng tên/vị trí.

- [ ] **Step 1: Thêm nguồn tham khảo chính xác**

Liên kết tới Hyperswitch commit cố định, `schema.rs` và migration liên quan; chỉ rõ phần nào được xác minh từ source.

- [ ] **Step 2: Rà từng bảng/cột với source commit**

Kiểm tra đủ bảng và đủ cột; tên, type, nullability, default khớp migrations/schema. Rà riêng năm điểm trong Review Focus và sửa mọi sai lệch.

- [ ] **Step 3: Cập nhật mục tài liệu số 04 trong `README.md`**

Trỏ tới `docs/04-oltp-schema-reference.md`, mô tả đây là tài liệu bảng/field OLTP Hyperswitch, và giữ đúng thứ tự đọc giai đoạn 0.

- [ ] **Step 4: Kiểm tra định dạng tài liệu**

Chạy `rtk git diff --check`; rà các liên kết tương đối và Mermaid fence thủ công. Không chạy test phần mềm vì thay đổi chỉ gồm tài liệu.
