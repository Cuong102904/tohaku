# CDC Debezium (PostgreSQL → Kafka)

Tooling `tohaku-cdc` và test cho lát CDC. Debezium chạy trong Kafka Connect; package này chỉ chuẩn bị nguồn,
đăng ký connector và đọc trạng thái. Xem `docs/decisions/008`, `009`, `010`. README này sẽ được mở rộng ở Task 9.

## Thứ tự chạy

```bash
tohaku-cdc preflight --phase prepare   # chỉ đọc
tohaku-cdc bootstrap                   # tạo role, publication, heartbeat, slot (chạy lại được)
tohaku-cdc preflight --phase ready
tohaku-cdc register                    # created | updated | unchanged
tohaku-cdc wait-ready --timeout 300    # chờ snapshot xong và bắt kịp nguồn
tohaku-cdc status                      # chỉ đọc; không đánh giá "bắt kịp" (dùng wait-ready)
```

Mã thoát: `0` thành công, `2` sai cấu hình/schema/quyền sở hữu, `3` không với tới dịch vụ, `4` quá hạn hoặc FAILED.

## Secret: một mật khẩu, hai định dạng

Mật khẩu của user CDC nằm ngoài Git, trong `.secrets/` (đã gitignore), và cần **hai file**:

| File | Ai đọc | Định dạng |
|---|---|---|
| `.secrets/source-password` | tooling (psycopg) | một dòng, chỉ bỏ một newline cuối, giữ nguyên mọi ký tự |
| `.secrets/cdc.properties` | Kafka Connect (`FileConfigProvider`) | Java properties: `password=<đã escape>` |

Trong Java properties phải escape `\` thành `\\`, `:` thành `\:` và `=` thành `\=` (và newline, ký tự không phải
ASCII theo `\uXXXX`). Ví dụ đã chạy thật: mật khẩu `cdc-s3cret#:=\x` được ghi là

```text
password=cdc-s3cret#\:\=\\x
```

`#` chỉ là chú thích khi đứng đầu dòng nên không cần escape. Cấu hình connector chỉ chứa tham chiếu
`${file:/run/secrets/cdc.properties:password}`; `tohaku-cdc render` không bao giờ đọc hay in mật khẩu.

## Lưu ý vận hành

- `register` không bao giờ xóa hay tạo lại connector. Đổi tên connector, database, slot, publication hay topic prefix
  bị từ chối (`IDENTITY_CHANGED`).
- Delivery là at-least-once (exactly-once đã tắt, decision `011`): sau sự cố topic có thể chứa event trùng; Bronze phải
  khử trùng. Lỗi "Failed to perform zombie fencing" khi xóa rồi tạo lại cùng tên connector là của exactly-once và không
  còn áp dụng.
- Chạy với nguồn thật cần network của nguồn: xem `infra/services/kafka-connect/source-network.compose.yml`.

## Kiểm thử phục hồi (Task 6)

Lỗi (dừng Connect hoặc Kafka) chỉ host gây được, nên `scripts/test-stack.sh` điều phối theo pha. Mỗi kịch bản
chạy `prepare` → wrapper gây lỗi → `during` → wrapper khôi phục → `assert`, rồi dọn đúng thứ nó tạo.

```bash
# Dùng một TOHAKU_TEST_RUN_ID mới cho mỗi lần chạy (tên connector cũ không nên tạo lại ngay).
TOHAKU_COMPOSE_PROJECT=tohaku-cdc-test-<tên> TOHAKU_TEST_RUN_ID=<mã> TOHAKU_SOURCE_NETWORK=... \
TOHAKU_SOURCE_HOST=... TOHAKU_SOURCE_DATABASE=<tên>_test TOHAKU_ADMIN_USER=... \
bash pipelines/ingestion/debezium/scripts/test-stack.sh recovery
```

| Kịch bản | Lỗi gây ra | Điều phải đúng sau khi phục hồi |
|---|---|---|
| `worker_restart` (CDC-06) | dừng Connect, ghi thay đổi, bật lại | đủ mọi transition đã commit, đúng thứ tự từng key, không snapshot lại |
| `broker_outage` (CDC-07) | dừng Kafka 60 giây trong lúc nguồn đổi 100 lần | đủ 100 thay đổi, không bỏ sót; ghi WAL giữ lại trước/sau |
| `snapshot_restart` | dừng Connect giữa initial snapshot (100.000 dòng) | snapshot chạy lại đủ mọi dòng; ghi số event lặp |
| `rerun_tooling` (CDC-11) | không (chạy lại bootstrap và register) | slot và offset giữ nguyên, không có READ mới |
| `restart_after_snapshot` | dừng/bật Connect sau snapshot xong | không có READ mới, streaming vẫn bắt được thay đổi mới |

Wrapper chỉ gây lỗi trên `kafka` và `connect` của project `tohaku-cdc-test-*`, không bao giờ đụng PostgreSQL nguồn.
Dịch vụ bị dừng luôn được bật lại khi thoát. Bằng chứng nằm ở `.data/cdc/tests/<mã>/` (`faults.log` có timestamp,
`<kịch bản>.json` có số liệu như số event lặp và WAL giữ lại).

### CDC-14: slot mất WAL

`test-stack.sh wal-loss` chỉ chạy khi bên nguồn bàn giao một instance **riêng** có `max_slot_wal_keep_size` nhỏ, và
bạn đặt `TOHAKU_ALLOW_WAL_FAULT=1` cùng `TOHAKU_WAL_FAULT_INSTANCE=<định danh bên nguồn xác nhận>`. Thiếu một trong hai
thì wrapper thoát mã 3 và ghi `BLOCKED` vào `STATUS`; case này khi đó **chưa được nghiệm thu**, không tính là đạt.
Test sinh WAL tổng hợp có giới hạn (không đụng bảng nào), rồi xác nhận: connector **không bao giờ READY**, slot vẫn là
slot cũ ở trạng thái `lost` (không bị thay), và không có snapshot nào chạy để "cứu" khoảng trống.

Hành vi thật của Debezium 3.3.2: nó **không tự dừng** khi slot mất WAL. Nó log "Cannot obtain valid replication slot
... attempt N out of 900" và thử lại mỗi 2 giây (hằng số cứng, khoảng 30 phút) trong khi task vẫn `RUNNING`. Vì vậy
phát hiện dựa vào `wal_status="lost"` (cảnh báo `CdcSlotWalLost`) và `wait-ready` quá hạn, không dựa vào `FAILED`.

Một snapshot chạy lại **không** phục hồi lịch sử đã mất.

### Sau khi Kafka tắt

Kafka Connect mặc định chờ `scheduled.rebalance.max.delay.ms=300000` (5 phút) trước khi giao lại connector cho
worker vừa mất kết nối. Với một worker duy nhất việc chờ đó vô nghĩa (connector nằm `UNASSIGNED` 5 phút sau mỗi
lần Kafka tắt), nên `worker.properties` đặt `10000`. Nếu sau này thêm worker thì nâng giá trị này lên lại.

## Benchmark (Task 9)

```bash
# Cùng điều kiện như test-stack.sh; mã chạy khác nhau cho hai lệnh.
TOHAKU_BENCH_PROVENANCE="nguồn số liệu" TOHAKU_BENCH_TOPOLOGY="phần cứng và topology" \
TOHAKU_TEST_RUN_ID=b1s bash pipelines/ingestion/debezium/scripts/benchmark.sh snapshot
TOHAKU_TEST_RUN_ID=b1t bash pipelines/ingestion/debezium/scripts/benchmark.sh stream
# Tùy chọn: TOHAKU_BENCH_ARGS="--rates 10 --warmup 2 --duration 10"
```

Chỉ ghi vào các dòng của chính lần chạy (merchant `m_bench`, tiền tố theo mã chạy) và dọn lại khi xong. Kết quả thô
nằm ở `.data/cdc/benchmarks/<mã>/<chế độ>/` (`result.json`, `report.md`). Số liệu đã đo và giới hạn của chúng:
`docs/research/2026-10-20-cdc-benchmark.md`. Chưa có số đo trên nguồn do bên nguồn bàn giao.

## Những điều cần nhớ khi vận hành

- Snapshot chạy lại **không** phục hồi lịch sử đã mất (trạng thái bị ghi đè trước lúc bật capture không dựng lại được).
- Tắt/bật dịch vụ không xóa volume; không bao giờ chạy `down -v` tự động.
- Cột JSON/JSONB/BYTEA và các cột text tự do bị loại khỏi Kafka (`connectors/column-policy.yaml`), nên chưa có BIN/issuer
  hay thông báo lỗi; các KPI cần chúng chưa được nghiệm thu ở lát này.
- Một task streaming duy nhất cho mỗi connector PostgreSQL: tăng `tasks.max` không giúp.
- `LSN` không dùng để khử trùng. `transaction.id` có phần đuôi là LSN thay đổi theo từng event, nên định danh giao dịch ổn
  định là `source.txId` (xem `docs/research/2026-10-28-cdc-slice-2-findings.md`).
- Khi có code nguồn, chỉ ghép vào deployment của nó qua overlay nối mạng; không tạo service hay volume PostgreSQL thứ hai.

Phát hiện khi chạy thật, quyết định tạm và việc còn mở: `docs/research/2026-10-28-cdc-slice-2-findings.md`.
