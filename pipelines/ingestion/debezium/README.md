# CDC PostgreSQL → Kafka

Module Python độc lập; chạy bằng `uv run --project pipelines/ingestion/debezium tohaku-cdc`.
Nguồn phải được bàn giao và `bootstrap` / `preflight --phase ready` thành công trước `register`.
Các lệnh: `check-config`, `preflight --phase prepare|ready`, `bootstrap`, `render`,
`register`, `status`, `wait-ready --timeout 300`.

`render` chỉ đọc endpoint và manifest, không mở file password; JSON chứa reference
`${file:/run/secrets/cdc.properties:password}`. `register` kiểm tra identity bất biến,
preflight ready, validate REST rồi mới upsert. Không reset slot hay offset.

`status` chỉ đọc. `wait-ready` chốt target WAL LSN lúc bắt đầu, yêu cầu mọi task
RUNNING, snapshot không chạy, streaming Connected và slot confirmed_flush_lsn đạt target.
Thiếu metrics/LSN là unknown hoặc lỗi, không READY. Đọc JMX trực tiếp từ core
`http://connect:9404/metrics`, không cần profile monitoring. Chạy tooling trên cùng
network với Connect và external network nguồn; REST publish trên host không làm
JMX tự reachable từ host. Không coi REST 200 là bằng chứng bắt kịp.

## File secret ngoài Git

Operator tạo hai file riêng trong `.secrets/` (gitignored), không đặt password vào
`.env` và không đưa config GET có password đã resolve vào log/report:

- `TOHAKU_SOURCE_PASSWORD_FILE`: UTF-8 một dòng cho psycopg; newline cuối được bỏ,
  giữ nguyên khoảng trắng, `#`, `:`, `=`, backslash và Unicode. Password không chứa
  newline thật; không thêm dấu nháy bao quanh giá trị.
- `TOHAKU_CONNECT_SECRET_FILE`: Java properties với key `password`, mount read-only
  thành `/run/secrets/cdc.properties` bằng source network overlay.

Trong giá trị Java properties, escape backslash thành `\\`, `=` thành `\=`,
`:` thành `\:`, `#` thành `\#`, khoảng trắng đầu thành `\ `; newline thành
`\n` (nhưng hợp đồng password một dòng ở trên không cho newline thật).
Unicode nên ghi bằng `\uXXXX`; ký tự ngoài BMP dùng hai UTF-16 surrogate escapes.
Ví dụ password giả lập `#:=\é` có dòng properties
`password=\#\:\=\\\u00e9`.
Hai file phải giải mã ra cùng password. Đặt owner/group và mode cho đúng UID runtime:
Connect dùng `appuser` UID/GID `1000:1000` (đã kiểm runtime core); kiểm lại khi đổi image bằng `docker compose run --rm --no-deps
--entrypoint id connect`; tooling phải đọc được file plaintext. Dùng mode tối thiểu
`0400` hoặc `0440` theo ownership đã cấp, không làm file world-readable. Mount là
`:ro`; source overlay không mount plaintext password vào Connect.

Integration với password có `#:=\` và Unicode cần nguồn `_test` được bàn giao;
không dùng DB demo hay container nguồn tự đoán. Kết quả skip/BLOCKED không phải
bằng chứng Java properties/UID đã chạy thành công.

## Kiểm thử recovery và mất WAL

`scripts/test-stack.sh` có các mode `unit`, `source`, `recovery`, `wal-loss`. Ba mode sau
cần handoff nguồn `_test`, Compose project `tohaku-cdc-test-*` và các secret file; thiếu
handoff thì exit 3 kèm `BLOCKED`, không dùng DB thay thế.

`recovery` chạy từng kịch bản qua các phase `prepare` → (dừng service) `write` →
(khởi động lại) `assert-recovered`; mỗi kịch bản có namespace run riêng:

- CDC-07: dừng `kafka` 60 giây (`TOHAKU_FAULT_SECONDS`) trong lúc nguồn commit 100 update.
- CDC-06: dừng `connect` sau khi offset nguồn đã flush, ghi 100 update rồi khởi động lại.
- Restart snapshot: dừng `connect` khi `SnapshotRunning=1` trên fixture 50.000 cặp; snapshot
  chạy lại phải hội tụ đủ mọi key, và phải có READ lặp để chứng minh đã ngắt giữa chừng.
- CDC-11 (mode `source`): chạy lại bootstrap/register không tạo READ mới, không đổi slot/offset.

Wrapper chỉ `stop`/`start` service `kafka`, `connect` của project test đã xác minh, không
đụng PostgreSQL nguồn. Evidence (timeline, checkpoint offset, key/amount giả, report
thiếu/lặp/thứ tự) ghi vào `.data/cdc/tests/<run_id>/` và được giữ lại khi test fail
hoặc timeout. Record lặp được đếm và báo cáo, không bị loại để test pass.

`wal-loss` (CDC-14) chỉ chạy khi `TOHAKU_ALLOW_WAL_FAULT=1` và handoff có
`"wal_fault": true` cho instance nguồn riêng mà bên nguồn đã đặt WAL budget nhỏ. Test
dừng `connect`, ghi WAL tổng hợp (`pg_logical_emit_message`, tối đa 120 giây / 256 MiB)
tới khi slot `wal_status=lost`, khởi động lại và yêu cầu task báo FAILED, slot/prefix/
snapshot mode không đổi, không có snapshot tự cứu. Không có instance riêng thì CDC-14 là
BLOCKED và không tính vào PASS.

Phạm vi bằng chứng: các test chứng minh không mất thay đổi đã commit khi slot còn giữ
WAL. Khi WAL đã mất, snapshot lại chỉ dựng trạng thái hiện tại; đó **không** phải hồi
phục lịch sử thay đổi cũ và cần operator quyết định (slot/prefix mới).

## Monitoring (profile tùy chọn)

`docker compose --profile monitoring up -d` bật Prometheus (`127.0.0.1:19090`, retention 7 ngày,
scrape/evaluation 15 giây), Grafana (`127.0.0.1:13000`, password admin đọc từ
`TOHAKU_GRAFANA_PASSWORD_FILE`) và `connect-status-exporter`. Khi ghép nguồn, thêm
`-f infra/services/kafka-connect/source-network.compose.yml` để có `postgres-exporter` dùng
role monitor (xem `infra/services/postgres/README.md`). Tắt profile không ảnh hưởng core:
JMX `:9404` của Kafka/Connect và lệnh `status` / `wait-ready` vẫn chạy.

- `connect-status-exporter` (`tohaku-cdc metrics`) chỉ gọi Connect REST, không có credential
  nguồn. Mỗi scrape đọc lại REST; lỗi/timeout/404/response hỏng xuất
  `tohaku_connect_status_scrape_success 0` và bỏ hẳn `tohaku_connect_state`, không giữ trạng
  thái xanh cũ. Exporter này không kết luận "đã bắt kịp"; READY vẫn là `wait-ready`.
- Query slot sinh bằng `tohaku-cdc render-monitoring --output infra/monitoring/prometheus/postgres-queries.yml`
  (đọc `TOHAKU_SLOT_NAME`, chỉ nhận `[a-z0-9_]+`). Luôn trả một dòng; slot chưa có thì
  `tohaku_pg_slot_present=0`. Metric byte chỉ có nghĩa khi `tohaku_pg_slot_lsn_available=1`.
- Dashboard `tohaku-cdc` provision read-only, datasource UID `tohaku-prometheus`. Event rate
  gồm cả heartbeat; panel snapshot không suy ra % hoàn thành.

Đã kiểm trên stack cô lập (chưa có nguồn): target `connect`, `kafka`, `connect-status` UP;
sample thật cho JVM heap/GC, Kafka bytes/messages in, partition size và
`scrape_success=0` khi connector chưa tồn tại; Grafana health OK, dashboard provision đủ
panel. Metric Debezium (`tohaku_cdc_*`), mapping `RowsScanned` và `tohaku_pg_slot_*` cần
connector chạy trên nguồn đã bàn giao, hiện **BLOCKED**.

### Alert rules

`infra/monitoring/prometheus/alerts.yml` (group `tohaku-cdc`), chỉ hiển thị trong
Prometheus/Grafana, chưa route email/chat: `CdcTargetDown` và `CdcStatusUnavailable` (60 giây),
`CdcTaskFailed` (60 giây), `CdcSlotMissing` (chỉ khi Connect đã có connector), `CdcSlotWalLost`
(ngay lập tức), `CdcWalBudgetHigh` (>70% trong 60 giây, cần `lsn_available=1` và budget > 0),
`CdcQueueHigh` (>80% trong 60 giây), `CdcSourceLagHigh` (>30 giây trong 120 giây, chỉ khi
streaming connected, không snapshot và có event). Kiểm ngưỡng offline:

```bash
docker run --rm --entrypoint promtool -v "$PWD/infra/monitoring/prometheus:/rules:ro" \
  prom/prometheus:v3.5.0 test rules /rules/alerts.test.yml
```

CDC-12 (`tests/integration/test_monitoring.py -m runtime`) chạy trên project
`tohaku-cdc-test-*` có profile monitoring: target UP, 8 rule đã nạp, dashboard provision;
dừng `connect-status-exporter` thì `CdcTargetDown` fire và `up` về 0; dừng cả profile thì
Connect vẫn phục vụ. Case task FAILED trên nguồn thật cần handoff (BLOCKED).
