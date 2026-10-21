# Thiết kế: chạy CDC lát 2 trên nguồn simulator và kiểm chứng đúng/crash

- Ngày: 2026-10-20
- Branch: `feat/cdc-slice-2-implementation` (đã rebase lên `feat/simulator-slice-1`)
- Dựa trên: `2026-10-19-cdc-slice-2-design.md` (CDC lát 2), `2026-10-09-data-generator-design.md` (simulator lát 1)

## 1. Ý định

CDC lát 2 đã có code, unit test và kiểm tra runtime/monitoring, nhưng **chưa từng chạy với PostgreSQL nguồn**: mọi nghiệm thu cần nguồn đang `BLOCKED` vì thiếu bàn giao. Simulator lát 1 chính là bên nguồn của dự án: dữ liệu nó sinh ra là dữ liệu của dự án (giả lập theo `docs/05`, nhưng được đối xử như dữ liệu thật). Không có "luồng thật" và "luồng giả" tách nhau.

Mục tiêu của đợt này: trả lời bằng bằng chứng hai câu hỏi.

1. **CDC có đúng không?** Mọi thay đổi trên `payment_intent`/`payment_attempt` đều tới Kafka, không mất, không lệch, đúng thứ tự theo khóa, cả khi dữ liệu đến bằng snapshot lẫn bằng stream.
2. **CDC chịu crash thế nào?** Khi Kafka, Connect hoặc Postgres sập giữa chừng, hệ thống tự hồi phục hay cần người, có mất/lặp dữ liệu không, và monitoring/alert có báo đúng không.

Kết quả là một báo cáo nghiệm thu, đủ để người dùng quyết định chuyển CDC sang DB chính `oltp`.

## 2. Mục tiêu, không làm, phản mục tiêu

**Mục tiêu**

- Nguồn `oltp_test` (container `tohaku-psp-oltp-1`) sẵn sàng cho CDC theo `infra/services/postgres/README.md`.
- Gỡ `BLOCKED`: có handoff thật, chạy được toàn bộ bộ test nguồn đã viết (CDC-01..14) và benchmark.
- Đổ dữ liệu simulator vào nguồn theo hai pha (snapshot rồi stream) và đối soát Kafka ↔ Postgres từng dòng.
- Thêm các kịch bản crash còn thiếu (mục 7.2), mỗi kịch bản kết thúc bằng đối soát.
- Prometheus/Grafana chạy suốt quá trình; ghi lại alert nào bật, lúc nào.

**Không làm**

- Không chuyển sang `oltp` trong đợt này. Việc chuyển là quyết định sau của người dùng; thiết kế phải làm cho việc chuyển chỉ là đổi tên DB trong env và handoff.
- Không làm chế độ `live` (sinh đơn theo đồng hồ thật) cho simulator.
- Không làm Bronze/Iceberg hay bất kỳ consumer nào ngoài công cụ đối soát.
- Không đổi column policy (179 cột đã duyệt), connector config hay ngưỡng alert, trừ khi kết quả đo chứng minh cần; khi đó ghi thành phát hiện và đề xuất, không tự sửa im lặng.

**Phản mục tiêu** (xảy ra thì coi là thất bại dù "chạy được")

- Kafka lệch với Postgres mà không có gì báo (đối soát không bắt được, hoặc alert im lặng).
- Báo "PASS" dựa trên đếm số lượng mà không so nội dung.
- Dữ liệu của nguồn bị TRUNCATE hoặc ghi đè ngoài ý muốn sau khi CDC đã gắn vào.
- Dùng DB khác ngoài `oltp_test` làm nguồn CDC (ví dụ `tohaku-db-1` của dự án khác).

## 3. Ràng buộc

- Theo `CLAUDE.md`: comment/code tiếng Anh, tài liệu tiếng Việt; commit không thêm dòng attribution AI; không dữ liệu thẻ/cá nhân thật.
- Ràng buộc của CDC lát 2 vẫn giữ: secrets nằm trong `.secrets/` ngoài Git; không push khi chưa được yêu cầu; project Compose của stack test là `tohaku-cdc-test-*`; không truncate/drop DB; chỉ dọn tài nguyên mình sở hữu.
- **Sau khi slot CDC đầu tiên được tạo trên `oltp_test`, không được TRUNCATE `oltp_test`** (Debezium mặc định bỏ qua TRUNCATE nên Kafka lệch im lặng). `backfill --truncate` trên DB này bị cấm từ thời điểm đó. Ngoại lệ duy nhất là đường reset ở mục 4: nó xóa slot trước rồi mới truncate.
- Test tích hợp của simulator xóa sạch DB mà chúng trỏ tới, nên từ nay chạy với `TOHAKU_TEST_OLTP_DSN=…/sim_test`. `simulator/README.md` cập nhật theo.
- Đổi `oltp_test` → `oltp` về sau chỉ được đòi hỏi: đổi `TOHAKU_SOURCE_DATABASE`, file handoff và tên tài nguyên CDC. Không được có giá trị `oltp_test` viết cứng trong code.

## 4. Chuẩn bị nguồn

Thứ tự này là bắt buộc. Mỗi bước kiểm được và chạy lại được.

1. **Cấu hình Postgres cho logical replication.** Thêm vào `simulator/compose.yml` các tham số khởi động theo `infra/services/postgres/cdc-requirements.conf`: `wal_level=logical`, `max_replication_slots`, `max_wal_senders`, `max_slot_wal_keep_size`. Áp bằng cách tạo lại container; volume `oltp-data` giữ nguyên. Giá trị `max_replication_slots`/`max_wal_senders` phải đủ cho slot chính cộng các slot tạm của test (tối thiểu 4 như file requirements; builder tăng nếu thấy cần, nêu lý do). `max_slot_wal_keep_size` khởi đầu `1GB` theo file requirements; chỉnh sau pha A (mục 5).
2. **DB `sim_test`** cho test simulator: `apply_migrations.sh sim_test`.
3. **Role monitor** `tohaku_cdc_monitor`: `LOGIN NOSUPERUSER NOREPLICATION`, `CONNECT` trên `oltp_test`, `pg_monitor`. Lệnh SQL được ghi trong runbook, không tự động hóa trong code CDC (bên nguồn làm).
4. **Secrets** trong `.secrets/`: password admin (dùng user `tohaku` của container), password role runtime, file Java properties cho Connect, password monitor, password Grafana. Mỗi file riêng, quyền `600`.
5. **File handoff** (ngoài Git, trong `.secrets/` hoặc `.data/`): `host=oltp`, `port=5432`, `database=oltp_test`, `system_identifier` đọc từ `pg_control_system()`, network nguồn `tohaku-psp_default`. Không đặt `wal_fault: true` ở đây (xem mục 7.3).
6. **`.env`** điền theo `.env.example` cho nguồn này.
7. `tohaku-cdc preflight --phase prepare` → `bootstrap` → `preflight --phase ready`. Bootstrap tạo role runtime, schema `cdc` + `cdc.heartbeat`, `REPLICA IDENTITY FULL` trên hai bảng, publication, slot. Đây là toàn bộ thay đổi schema trên nguồn; schema Hyperswitch không đổi.

Bước 1–6 gom thành một script hoặc runbook chạy lại được (lựa chọn của builder). Script không được tạo/xóa dữ liệu nghiệp vụ.

**Đường reset** (người dùng đã duyệt; chỉ cho `oltp_test` trong giai đoạn test). Khi một lần chạy hỏng và phải sinh lại dữ liệu, đây là cách duy nhất được phép:

1. Xóa connector chính.
2. Xóa slot, publication và các topic chính do CDC tạo, xác định theo tên trong `.env`.
3. Kiểm không còn slot nào trên `oltp_test`.
4. TRUNCATE hai bảng của `oltp_test`.
5. Chạy lại từ bước 7, rồi tới pha A.

Reset là một lệnh/script riêng: in ra những gì sẽ xóa, đòi xác nhận rõ ràng, chỉ chạy trên DB tên `oltp_test` (từ chối `oltp`), và ghi vào timeline. Không được gọi nó từ test hay từ chế độ resume.

## 5. Đổ dữ liệu theo hai pha

Quyết định của mình (người dùng chưa chọn): thử cả hai cách CDC nhận dữ liệu, vì việc chuyển dữ liệu cũ sang thực tế có thể rơi vào cả hai.

- **Pha A: snapshot.** Trên `oltp_test` trống: `backfill` 1 tháng đầu của cửa sổ cấu hình (2025-10-01 → 2025-11-01), sau đó mới `register` connector. CDC nhận phần này bằng initial snapshot (`op=r`). Trong pha A đo WAL sinh ra trên mỗi ngày dữ liệu (bytes/ngày, với `REPLICA IDENTITY FULL`), rồi ước lượng WAL của pha B. Nếu ước lượng cho thấy slot có thể vượt `max_slot_wal_keep_size` khi connector chậm hơn backfill, nâng giới hạn có headroom và ghi lý do. Ổ đĩa phải còn đủ chỗ.
- **Pha B: stream.** Connector đang chạy, `backfill` 11 tháng còn lại (2025-11-01 → 2026-10-01) ở tốc độ tối đa. CDC nhận từng INSERT/UPDATE (`op=c/u`). Đây là phép thử tải nặng nhất: khoảng 1,2 triệu đơn trong vài chục phút.

**Thay đổi simulator cần cho pha B: chế độ ghi nối tiếp (resume).** Hiện `backfill` từ chối DB đã có dữ liệu, và các event rơi sau `--to` (capture thủ công vài ngày sau, retry, đơn treo…) bị bỏ (`engine.py`: "slice 2 adds resume"). Yêu cầu:

- Một tùy chọn (tên do builder chọn) cho phép backfill vào DB đã có dữ liệu **chỉ khi** dữ liệu hiện có đúng là kết quả của một lần chạy trước cùng seed và cùng cấu hình, kết thúc ở đúng mốc bắt đầu của lần này. Kiểm bằng `run_info.csv` của thư mục answers. Sai thì từ chối.
- **Tính chất bắt buộc:** pha A rồi pha B cho ra DB giống hệt một lần backfill liền 12 tháng cùng seed. Event của đơn tạo ở pha A nhưng đến hạn ở pha B phải được ghi trong pha B. Cách hiện thực gợi ý (không bắt buộc): mô phỏng lại từ đầu cửa sổ và chỉ ghi event có thời điểm ≥ mốc nối, vì engine tái lập được theo seed.
- File answers (`orders_index`, `expected_stats`, `run_info`, `summary`) phản ánh toàn bộ dữ liệu sau pha B, để `tohaku-sim check` và `trace` vẫn đúng.
- **Chạy tiếp sau crash (quyết định của mình).** Hiện sink commit mỗi 5000 lệnh, nên lần chạy bị ngắt dừng ở một điểm bất kỳ, và `run_info.csv` chỉ được ghi ở cuối. Đổi như sau: sink commit **đúng ở ranh giới mỗi giờ mô phỏng**. Khi đó DB luôn chứa đúng "mọi event có thời điểm < một giờ T". Điểm nối T suy ra từ chính DB: giờ kế tiếp sau `max(modified_at)` của hai bảng, vì mọi event đều đặt `modified_at`. Không cần file checkpoint, không thêm bảng vào nguồn. Resume sau crash và resume giữa các pha dùng chung cơ chế này. Answers của lần chạy dở được ghi lại khi lần chạy tiếp hoàn tất.
- Sink đếm số câu lệnh INSERT/UPDATE đã commit vào mỗi bảng theo từng đoạn chạy, ghi vào answers. Con số này là "sự thật" để đối soát số event (mục 6).
- Test: unit test cho tính chất "A+B = liền", chạy trên `sim_test`.

Thư mục answers cho nguồn này tách khỏi `.data/answers` mặc định (dùng `--answers-dir`), để lần chạy thử trên `oltp` không trộn vào.

## 6. Đối soát: định nghĩa "đúng"

Một công cụ mới trong `tohaku_cdc` (ví dụ lệnh `tohaku-cdc reconcile`) chạy được sau mỗi pha và mỗi kịch bản crash:

1. **Nội dung:** đọc topic `payment_intent`/`payment_attempt` từ đầu (`read_committed`), dựng trạng thái cuối theo khóa (tombstone/`op=d` thì xóa). Đọc Postgres các cột được phép trong column policy. So từng khóa: thiếu ở Kafka, thừa ở Kafka, khác giá trị (so bằng hash của các cột đã chuẩn hóa kiểu: timestamp, decimal, JSON theo cách connector xuất). Kết quả `PASS` chỉ khi cả ba danh sách đều rỗng.
2. **Số lượng:** số event `op=r` của pha A bằng số dòng lúc snapshot. Số event `c`+`u` của pha B bằng số câu lệnh simulator ghi trong pha B (mục 5). Lệch thì báo kèm chiều lệch: thiếu là mất dữ liệu; thừa là lặp, phải ghi rõ có phải lặp do at-least-once sau crash không.
3. **Thứ tự:** với mỗi khóa, chuỗi LSN của event tăng dần (không đảo).
4. **Lặp:** đếm event trùng `(khóa, LSN)`. Báo con số, không tự loại bỏ.

Dòng do test CDC chèn (merchant theo namespace `run_xxx`) được đối soát như mọi dòng khác; không lọc bỏ. Tuy vậy, báo cáo tách riêng số dòng thuộc namespace test và số dòng của simulator.

Topic chính giữ dữ liệu 7 ngày (`retention.ms=604800000`, hợp đồng của lát 2). Quyết định của mình: không đổi hợp đồng này. Từ lúc đăng ký connector ở pha A đến lần đối soát cuối phải xong trong 7 ngày. Quá hạn thì event snapshot đã bị xóa, nên kết quả đối soát không còn giá trị và phải làm lại từ đầu theo đường reset (mục 4).

Đối soát phải chạy được trên khối lượng của pha B (khoảng 2,6 triệu dòng) trên máy local trong thời gian hợp lý. Builder chọn cách lưu trạng thái trung gian; không yêu cầu giữ toàn bộ event trong RAM nếu không vừa.

## 7. Kịch bản crash

### 7.1 Bộ test đã viết sẵn (chạy lần đầu với nguồn thật)

Chạy qua `test-stack.sh source|recovery` và `benchmark.sh` với handoff ở mục 4, đúng như README module: snapshot (CDC-01..), streaming, privacy, Kafka sập (CDC-07), Connect restart (CDC-06), snapshot bị ngắt, chạy lại bootstrap/register (CDC-11), benchmark smoke và benchmark đủ. Các test này dùng stack Kafka/Connect riêng (`tohaku-cdc-test-*`) và slot/publication/topic riêng theo `run_id`. Chúng chèn và tự dọn dòng của chúng trong `oltp_test`.

- Bất kỳ test nào fail lần đầu với nguồn thật đều là **phát hiện**: sửa code (TDD) nếu là lỗi code; sửa test nếu test sai so với spec CDC lát 2. Mỗi trường hợp ghi lại.
- Slot của test phải được dọn sau test. Trước pha B kiểm không còn slot thừa giữ WAL.
- Thứ tự gợi ý: chạy 7.1 trước pha A, để lỗi tích hợp lộ ra trên khối lượng nhỏ.

### 7.2 Kịch bản mới, chạy trên luồng chính trong pha B

Pha B chia thành **nhiều đoạn resume** (quyết định của mình): mỗi kịch bản chiếm một đoạn, gây lỗi trong lúc đoạn đó đang ghi. Đoạn chạy hết (hoặc được chạy tiếp bằng resume nếu backfill chết), hệ thống tự hồi phục, chờ `wait-ready`, rồi mới chạy đối soát (mục 6), vì đối soát chỉ có nghĩa khi nguồn đứng yên. Đoạn cuối không có lỗi. Tính chất "các đoạn nối lại = chạy liền" phải đúng với N đoạn.

Mỗi kịch bản ghi lại kết quả. Kỳ vọng mặc định: **tự hồi phục, không mất, đối soát nội dung PASS**. Về lặp (quyết định của mình): connector chạy `exactly.once.support=required` và đối soát đọc `read_committed`, nên kỳ vọng là 0 cặp `(khóa, LSN)` lặp. Nếu N > 0 mà nội dung vẫn PASS, kịch bản ghi là **PASS kèm phát hiện "EOS không giữ"**: spec lát 2 không cho tính đúng phụ thuộc vào EOS, nên tầng sau vẫn phải khử lặp. Nội dung FAIL thì kịch bản FAIL.

| ID | Kịch bản | Kỳ vọng thêm |
|---|---|---|
| CR-01 | Postgres nguồn restart (dừng ~60 s) trong lúc backfill | Backfill tự dừng/lỗi là bình thường; người vận hành chạy tiếp bằng resume. Connector tự kết nối lại, không cần tạo slot mới. `CdcSourceUnreachable` bật khi dừng > 60 s. |
| CR-02 | `kill -9` Connect giữa lúc simulator đang ghi (transaction của một giờ mô phỏng) | Không mất. Số event lặp đúng ngữ nghĩa EOS. |
| CR-03 | Kafka sập trong pha B (khác CDC-07 ở khối lượng thật) | Slot giữ WAL trong lúc sập; panel retained WAL tăng; `CdcWalBudgetHigh` bật nếu vượt ngưỡng. Hồi phục đủ. |
| CR-04 | Connector bị pause/xóa rồi đăng ký lại giữa pha B | Tiếp tục từ offset, không snapshot lại. |

Kịch bản dừng backfill giữa chừng (CR-01) cũng là phép thử của chế độ resume: dữ liệu sau khi chạy tiếp vẫn phải bằng một lần chạy liền.

Gây lỗi bằng `docker` trên đúng container/project, ghi thời điểm vào timeline như `test-stack.sh` đang làm. Không chạy lệnh nào trên dữ liệu nghiệp vụ của nguồn.

### 7.3 Kịch bản phá hủy: chạy cuối cùng

- **CR-05: slot vượt hạn mức WAL.** Dùng CDC-14 (`test_wal_loss.py`) đã có. Kỳ vọng: `CdcSlotWalLost` bật, connector không tự snapshot lại, runbook đúng. Kịch bản này làm hỏng slot, nên chỉ chạy **sau** khi đã có kết quả đối soát cuối của mục 7.2, trên slot riêng của test (không phải slot chính). Handoff cho riêng lần chạy này đánh dấu `wal_fault: true`. Nếu không làm được mà không ảnh hưởng slot chính, ghi là BLOCKED kèm lý do.
- **TRUNCATE:** không chạy trên luồng chính. Chỉ ghi vào báo cáo dưới dạng rủi ro đã biết, kèm khuyến nghị (cấm TRUNCATE trên nguồn đã gắn CDC, hoặc bật xử lý TRUNCATE ở lát sau).

## 8. Monitoring

- Main stack (`tohaku-cdc`) chạy với overlay nguồn và profile `monitoring` trong suốt pha A, pha B và mục 7.2.
- Với mỗi kịch bản, ghi: alert nào bật, sau bao lâu, có tắt sau hồi phục không. Alert lẽ ra phải bật mà im lặng là **phát hiện**; alert bật sai cũng vậy.
- Chụp hoặc xuất số liệu chính từ dashboard `tohaku-cdc`: event rate, source lag, retained WAL, queue. Không cần ảnh đẹp; cần đủ để người đọc thấy hành vi.
- Stack test (`tohaku-cdc-test-*`) và main stack không được tranh cổng host. Builder chọn cách tách cổng.

## 9. Sản phẩm bàn giao

1. Commit cấu hình nguồn (`simulator/compose.yml`), cập nhật README simulator (`sim_test`, resume), script/runbook chuẩn bị nguồn.
2. Chế độ resume của simulator kèm test.
3. Lệnh đối soát kèm test.
4. Test/script cho CR-01..04.
5. Báo cáo nghiệm thu tiếng Việt: bảng trạng thái từng case (CDC-01..14, CR-01..05, benchmark) với PASS / FAIL / BLOCKED kèm lý do; kết quả đối soát từng pha; số liệu WAL/ngày và giới hạn WAL đề xuất; danh sách phát hiện và cách đã xử lý; rủi ro còn lại; checklist chuyển sang `oltp`. Đặt trong module README (mục trạng thái nghiệm thu) hoặc một file riêng được README trỏ tới. Bằng chứng thô (timeline, kết quả đối soát) nằm trong `.data/cdc/`, ngoài Git.

## 10. Để builder quyết định

- Tên lệnh/tùy chọn mới, cấu trúc module của lệnh đối soát và cách lưu trạng thái trung gian.
- Script hay runbook cho mục 4; cách tách cổng host giữa main stack và stack test.
- Thời lượng chính xác của mỗi lần gây lỗi (bám theo giá trị mặc định `TOHAKU_FAULT_SECONDS=60` nếu không có lý do khác).
- Giá trị `max_slot_wal_keep_size` sau khi đo pha A (phải ghi lý do).
