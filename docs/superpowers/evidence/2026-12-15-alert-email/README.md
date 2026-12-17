# Bằng chứng: gửi alert qua email (2026-12-15/16)

Spec `docs/superpowers/specs/2026-12-15-alert-email-delivery-design.md`, plan cùng ngày. Chạy trên compose project
riêng `tohaku-alert-test` (Prometheus v3.5.0, Alertmanager v0.35.1, Mailpit v1.35.1 thật, cổng 29090/29093/28025),
không đụng stack khác. Stack `lake` đầy đủ không dựng được (máy còn khoảng 5 GB RAM trống): thay `dagster-status-exporter`
bằng một exporter giả cùng tên mạng, phát `tohaku_lake_job_last_success_timestamp_seconds` cho `recon_fee_dbt_job` và
`maintenance` với giá trị `1` (năm 1970, tức chưa chạy hôm nay). Prometheus, rule, Alertmanager và Mailpit là thật.

| Kiểm | Kết quả |
|---|---|
| `promtool test rules alerts.test.yml` (ca A–E readiness, ca giao mốc 17:00 UTC, ca đường gửi thư) | `SUCCESS`; với `alerts.yml` cũ cùng bộ test: `FAILED` (đối chứng) |
| Sau review (2026-12-16): ca chuyển ngày (ngưỡng nửa đêm dời sang hôm sau: im lúc 00:00 VN, bắn lại 07:30/08:30 VN) và ca exporter chết (không bắn, tránh thư `[RESOLVED]` gây hiểu nhầm) | `SUCCESS`; ca exporter chết `FAILED` trước khi thêm điều kiện `tohaku_lake_exporter_up == 1` |
| `test_alert_email.py` khi Prometheus cùng bắn các alert khác vào Mailpit | `3 passed` x3 lượt |
| `promtool check config`, `amtool check-config` (cả file mẫu production có `auth_password_file`) | `SUCCESS` |
| `test_alert_email.py` | `3 passed`, 5 lượt liền nhau đều pass; bỏ inhibit khỏi cấu hình thì `test_by08_mutes_by07...` fail (đối chứng) |
| Nhãn sau scrape (`/api/v1/series`) | `job="recon_fee_dbt_job"`, `job="maintenance"`, không có `exported_job` |
| 16:55 UTC (23:55 VN) | Email `[FIRING:CRITICAL] ReconFeeNotReadyBy08`; `ReconFeeNotReadyBy07` ở trạng thái `suppressed`; `LakeMaintenanceStale` bắn (trước `honor_labels` không thể khớp) |
| 17:00:45 UTC (00:00 VN) | Alert tự tắt, email `[RESOLVED] ReconFeeNotReadyBy08`; không có thư cho By07 (chưa từng gửi) |
| Restart Alertmanager | 400 giây sau không có thư trùng (6 thư trước và sau) |

Ảnh:

- `01-mailpit-inbox.png`: hộp thư sau khi alert bắn.
- `02-mailpit-recon-fee-critical.png`: nội dung thư `ReconFeeNotReadyBy08` (nhãn, summary, runbook tiếng Việt).
- `03-alertmanager-by07-inhibited.png`: hai nhóm ReconFee trên Alertmanager (By07 chỉ hiện khi bật lọc Inhibited).
- `04-prometheus-readiness-firing.png`: nhóm `tohaku-readiness`, By07 và By08 `FIRING`.
- `05-mailpit-resolved-after-vn-midnight.png`: thư `[RESOLVED]` sau nửa đêm VN.

Chưa kiểm: trên stack `lake` thật với `recon_fee_dbt_job` chạy thật; SMTP thật.

## Bổ sung 2026-12-17: ảnh cho các ca thêm sau review

Cùng cách dựng (compose project riêng `tohaku-alert-test`, Prometheus/Alertmanager/Mailpit thật, exporter giả đổi nội dung
`/metrics` theo từng ca), chạy lúc 07:20–08:10 giờ VN.

| Ca | Cách tạo | Kết quả | Ảnh |
|---|---|---|---|
| By08 của job khác không chặn By07 | POST By07 `job=recon_fee_dbt_job`, By08 `job=another_job` | Cả hai `active`, có thư `[FIRING:WARNING] ReconFeeNotReadyBy07` | `06-…` |
| SMTP lỗi | `docker compose stop mailpit`, gửi alert | `alertmanager_notifications_failed_total{reason="other"}` tăng, `AlertEmailFailing` FIRING; thư của nó tới sau khi Mailpit chạy lại | `07-…`, `07b-…` |
| Chưa từng thành công | exporter chỉ phát `tohaku_lake_exporter_up 1` | `ReconFeeNeverSucceeded` pending rồi FIRING sau 15 phút, thư có `job`, `reason=never_succeeded` | `08-…`, `08b-…` |
| Exporter chết, không báo nhầm | `exporter_up 0`, job trễ (timestamp 1) | cả ba rule ReconFee `inactive`; đối chứng: `exporter_up 1` thì By07 FIRING (07:4x VN) | `09-…`, `09b-…`, `09c-…` |
| Alertmanager chết | `docker compose stop alertmanager` hơn 5 phút | `AlertmanagerDown` FIRING, target `alertmanager` DOWN. Không gửi được thư cho chính nó: production cần Watchdog/kênh thứ hai (`infra/README.md`) | `10-…`, `10b-…` |
| CI | `gh pr checks 25`, log job `alert-rules` run 49796681102 | 8 check pass; promtool/amtool `SUCCESS`; 7 test monitoring pass | `11-…` |
