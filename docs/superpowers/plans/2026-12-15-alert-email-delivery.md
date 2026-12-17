# Alert Email Delivery Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Gửi mọi alert Prometheus qua email (Alertmanager + Mailpit ở local), sửa nhãn `job` của exporter Dagster, và thêm alert giờ sẵn sàng 07:00/08:00 VN cho `recon_fee_dbt_job`.

**Architecture:** Prometheus (đã có) → Alertmanager (mới, profile `monitoring`) → SMTP. Local dùng Mailpit làm hộp thư giả; môi trường thật chỉ đổi file cấu hình Alertmanager qua biến Compose `TOHAKU_ALERTMANAGER_CONFIG`. Rule mới nằm trong `alerts.yml`, kiểm bằng `promtool test rules`.

**Tech Stack:** Prometheus v3.5.0, Alertmanager (`prom/alertmanager`), Mailpit (`axllent/mailpit`), Docker Compose, pytest + httpx, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-12-15-alert-email-delivery-design.md`

## Global Constraints

- Branch `feat/alert-email`. Không push `origin`; chỉ `customer`, và chỉ khi được yêu cầu.
- Commit message không có dòng `Co-Authored-By` hay attribution AI (`AGENTS.md`).
- Comment, tên trong code: tiếng Anh. Tài liệu `docs/`, `README`: tiếng Việt. Annotation `summary` của alert: tiếng Việt như các rule hiện có.
- Image ghim theo tag + digest trong `infra/services/versions.lock.json` (khối image, như `prom/prometheus:v3.5.0`).
- Cổng host chỉ bind `127.0.0.1`, có biến `TOHAKU_*_PORT` như các service khác.
- Không secret trong repo. Mật khẩu SMTP production: `auth_password_file: /run/secrets/alertmanager-smtp-password`.
- Giờ VN = UTC+7. Nửa đêm VN hôm nay theo UTC: `floor((time() + 25200) / 86400) * 86400 - 25200`.
- Định tuyến: `group_by: [alertname]`, `group_wait: 30s`, `group_interval: 5m`, `repeat_interval: 4h`.
- Inhibit duy nhất: `ReconFeeNotReadyBy07` bị chặn khi `ReconFeeNotReadyBy08` bắn. Không inhibit theo `LakeDbtStale`.

## Review Focus

1. Ranh giới đổi ngày VN (17:00 UTC): job chạy 06:15 VN hôm nay phải tính là "đã sẵn sàng", job chạy hôm qua phải bắn sau 07:00 VN. Test ở Task 1.
2. Khung 00:00–06:59 VN (17:00–23:59 UTC): không được bắn dù job chưa chạy hôm nay. Test ở Task 1.
3. Nhãn `job` thật trên stack: selector phải khớp sau khi scrape, không chỉ trong promtool. Kiểm ở Task 3, bước stack thật.
4. Alert hết lỗi phải sinh thư `[RESOLVED]`, không im lặng. Test ở Task 3.
5. Alertmanager khởi động lại không gửi lại thư đã gửi (volume `alertmanager-data`). Kiểm tay ở Task 3, ghi kết quả.

---

### Task 1: Nhãn `job` của exporter Dagster và alert giờ sẵn sàng

**Files:**
- Modify: `infra/monitoring/prometheus/prometheus.yml` (job `dagster-status`, khoảng dòng 34)
- Modify: `infra/monitoring/prometheus/alerts.yml` (thêm nhóm `tohaku-readiness` cuối file)
- Test: `infra/monitoring/prometheus/alerts.test.yml`

**Interfaces:**
- Consumes: metric `tohaku_lake_job_last_success_timestamp_seconds{job="recon_fee_dbt_job"}` và `tohaku_lake_exporter_up` (đã có, `metrics.py`).
- Produces: alert `ReconFeeNotReadyBy07` (`severity: warning`), `ReconFeeNotReadyBy08` (`severity: critical`), `ReconFeeNeverSucceeded` (`severity: warning`). Task 2 dùng hai tên đầu cho inhibit.

- [ ] **Step 1: Viết test promtool (fail)** trong `alerts.test.yml`. Mỗi ca một khối `tests:`, `interval: 1m`. Dùng `eval_time` tính từ epoch 0 (1970-01-01 00:00 UTC = 07:00 VN ngày 01/01):
  - Ca A, job thành công hôm qua (giá trị series `-30000`, tức 22:40 VN ngày 31/12/1969, trước nửa đêm VN `-25200`): tại `eval_time: 30m` (07:30 VN) có `ReconFeeNotReadyBy07`, không có `ReconFeeNotReadyBy08`; tại `eval_time: 90m` (08:30 VN) có cả hai.
  - Ca B, job thành công 06:15 VN hôm nay (giá trị `-2700`): tại `90m` không có alert nào. (Nửa đêm VN hôm đó là `-25200`.)
  - Ca C, khung đêm: series `-30000`, `eval_time: 17h30m` (00:30 VN ngày hôm sau): không có `ReconFeeNotReadyBy07/08`. Đối chứng cùng khối: tại `16h50m` (23:50 VN) `ReconFeeNotReadyBy07` phải bắn, để chứng minh series còn sống chứ không phải test xanh vì hết dữ liệu.
  - Ca D, series vắng, `tohaku_lake_exporter_up` = `1`: tại `eval_time: 5m` chưa có (alert đang pending vì `for: 15m`), tại `20m` có `ReconFeeNeverSucceeded`.
  - Ca E, series vắng, `tohaku_lake_exporter_up` = `0`: tại `20m` không có `ReconFeeNeverSucceeded`.
  Độ dài series phải phủ hết `eval_time` lớn nhất (ở 1m/mẫu): dùng `values: '-30000x1100'` cho ca A và C (series hết mẫu quá 5 phút là stale, vector rỗng). Nếu promtool không nhận giá trị âm ở đầu, dịch **cả giá trị series lẫn mọi `eval_time`** thêm 1 ngày (giá trị `+86400`, `eval_time` `30m` thành `24h30m`, v.v.) và ghi lại phép dịch trong comment. Series dùng nhãn `job="recon_fee_dbt_job"` (sau Task 1 nhãn được giữ nguyên nhờ `honor_labels`).

- [ ] **Step 2: Chạy, xác nhận fail**
  Run: `docker run --rm --entrypoint promtool -v "$PWD/infra/monitoring/prometheus:/rules:ro" prom/prometheus:v3.5.0 test rules /rules/alerts.test.yml`
  Expected: FAIL, các alert `ReconFee*` không tồn tại.

- [ ] **Step 3: Thêm `honor_labels: true` cho job `dagster-status`** trong `prometheus.yml`, kèm comment một dòng: exporter tự đặt nhãn `job` là tên job Dagster.

- [ ] **Step 4: Thêm nhóm `tohaku-readiness`** vào `alerts.yml`:
  - `ReconFeeNotReadyBy07`: `tohaku_lake_job_last_success_timestamp_seconds{job="recon_fee_dbt_job"} < scalar(floor((time() + 25200) / 86400) * 86400 - 25200) and on() (hour() < 17)`; `for: 0m`; `severity: warning`.
  - `ReconFeeNotReadyBy08`: như trên, thêm `and on() (hour() >= 1)`; `severity: critical`.
  - `ReconFeeNeverSucceeded`: `absent(tohaku_lake_job_last_success_timestamp_seconds{job="recon_fee_dbt_job"}) and on() tohaku_lake_exporter_up == 1`; `for: 15m`; `severity: warning`.
  - Annotation `summary` (tiếng Việt) nêu: đối soát và phí ngày hôm qua chưa có; nếu `LakeLandingStale` hoặc check `landing_fresh_ibis` cũng đỏ thì là chưa có file Ibis, liên hệ acquirer.

- [ ] **Step 5: Chạy promtool, xác nhận pass** (lệnh ở Step 2). Expected: `SUCCESS`. Kiểm luôn hai rule `LakeMaintenanceStale` cũ vẫn pass.

- [ ] **Step 6: Commit**
  ```bash
  git add infra/monitoring/prometheus/
  git commit -m "feat(monitoring): recon/fee readiness alerts; keep Dagster job label"
  ```

### Task 2: Alertmanager, Mailpit và alert giám sát đường gửi thư

**Files:**
- Create: `infra/monitoring/alertmanager/alertmanager.yml` (cấu hình local)
- Modify: `docker-compose.yml` (service `alertmanager`, `mailpit`, volume `alertmanager-data`)
- Modify: `infra/monitoring/prometheus/prometheus.yml` (khối `alerting:` và scrape job `alertmanager`)
- Modify: `infra/monitoring/prometheus/alerts.yml`, `alerts.test.yml` (`AlertmanagerDown`, `AlertEmailFailing`)
- Modify: `infra/services/versions.lock.json` (digest hai image mới)
- Modify: `.github/workflows/cdc.yml` (job `alert-rules`: thêm `amtool check-config`)

**Interfaces:**
- Consumes: tên alert từ Task 1.
- Produces: Alertmanager ở `alertmanager:9093` (host `127.0.0.1:${TOHAKU_ALERTMANAGER_PORT:-19093}`), Mailpit SMTP `mailpit:1025`, UI/API host `127.0.0.1:${TOHAKU_MAILPIT_PORT:-18025}`. Task 3 dùng hai cổng host này.

- [ ] **Step 1: Test promtool (fail)** cho `AlertmanagerDown` (`up{job="alertmanager"}` = 0 suốt 6 phút → bắn, `severity: critical`; 4 phút → chưa) và `AlertEmailFailing` (`alertmanager_notifications_failed_total{integration="email"}` tăng 1 trong 15 phút → bắn, `critical`). Chạy lệnh promtool của Task 1, expected FAIL.

- [ ] **Step 2: Thêm hai rule** vào nhóm `tohaku-readiness` (hoặc nhóm mới `tohaku-alerting`): `AlertmanagerDown` `up{job="alertmanager"} == 0` `for: 5m`; `AlertEmailFailing` `increase(alertmanager_notifications_failed_total{integration="email"}[15m]) > 0`. Chạy promtool, expected `SUCCESS`.

- [ ] **Step 3: Viết `alertmanager.yml`** với: định tuyến theo Global Constraints; một receiver `email` gửi tới `alerts@tohaku.local`, `from: tohaku-alerts@tohaku.local`, `smarthost: mailpit:1025`, `require_tls: false`, `send_resolved: true`; route con cho smoke test: `matchers: [alertname="TohakuEmailSmokeTest"]`, `group_by: [alertname, run_id]`, `group_wait: 0s`, `group_interval: 10s` (chỉ phục vụ test gửi thư; không ảnh hưởng alert thật); tiêu đề `[{{ .Status | toUpper }}{{ if eq .Status "firing" }}:{{ .CommonLabels.severity | toUpper }}{{ end }}] {{ .CommonLabels.alertname }}`; inhibit `source_matchers: [alertname="ReconFeeNotReadyBy08"]`, `target_matchers: [alertname="ReconFeeNotReadyBy07"]`. Comment đầu file: file này chỉ cho local; production dùng file riêng qua `TOHAKU_ALERTMANAGER_CONFIG`.

- [ ] **Step 4: Kiểm cấu hình**
  Run: `docker run --rm --entrypoint amtool -v "$PWD/infra/monitoring/alertmanager:/cfg:ro" prom/alertmanager:<tag> check-config /cfg/alertmanager.yml`
  Expected: `SUCCESS`. Chọn tag Alertmanager ổn định mới nhất (tối thiểu bản có `auth_password_file` trong `email_config`, xem https://prometheus.io/docs/alerting/latest/configuration/#email_config và CHANGELOG của tag); ghi tag và căn cứ vào commit message.

- [ ] **Step 5: Thêm service vào `docker-compose.yml`**, profile `[monitoring]`:
  - `alertmanager`: image ghim; `command: ["--config.file=/etc/alertmanager/alertmanager.yml", "--storage.path=/alertmanager"]`; mount `${TOHAKU_ALERTMANAGER_CONFIG:-./infra/monitoring/alertmanager/alertmanager.yml}:/etc/alertmanager/alertmanager.yml:ro` và volume `alertmanager-data:/alertmanager`; cổng như Interfaces; `mem_limit: 128m`.
  - `mailpit`: image ghim; cổng UI `8025` ra host như Interfaces (SMTP 1025 không mở ra host); `mem_limit: 128m`. Comment: chỉ dành cho local/CI.
  - Thêm `alertmanager-data:` vào khối `volumes:`.
  - Ghi digest hai image vào `versions.lock.json` (lấy bằng `docker buildx imagetools inspect <image:tag>`).

- [ ] **Step 6: Nối Prometheus**: trong `prometheus.yml` thêm `alerting: {alertmanagers: [{static_configs: [{targets: ["alertmanager:9093"]}]}]}` và scrape job `alertmanager` (`alertmanager:9093`). Chạy `promtool check config` (cùng image, `check config /rules/prometheus.yml`), expected `SUCCESS`.

- [ ] **Step 7: CI**: trong job `alert-rules` của `.github/workflows/cdc.yml` thêm bước `amtool check-config` (lệnh Step 4) và `promtool check config`.

- [ ] **Step 8: Commit**
  ```bash
  git add docker-compose.yml infra/ .github/workflows/cdc.yml
  git commit -m "feat(monitoring): Alertmanager email delivery with Mailpit for local"
  ```

### Task 3: Test gửi thư thật qua Mailpit, kiểm trên stack, tài liệu

**Files:**
- Create: `infra/monitoring/tests/test_alert_email.py`
- Modify: `infra/README.md`, `README.md`, `docs/STATUS.md`

**Interfaces:**
- Consumes: cổng host Alertmanager và Mailpit từ Task 2.

- [ ] **Step 1: Viết test** `test_alert_email_firing_then_resolved` (pytest + httpx; skip với lý do rõ nếu `GET http://127.0.0.1:19093/-/ready` không trả 200):
  - Xoá hộp thư: `DELETE http://127.0.0.1:18025/api/v1/messages`.
  - `POST /api/v2/alerts` với một alert `alertname=TohakuEmailSmokeTest`, `severity=warning`, `run_id=<uuid4 mới mỗi lần chạy>`, `startsAt` = bây giờ. `run_id` làm mỗi lượt là một group mới, nên chạy lại liền nhau không bị kẹt `group_interval`.
  - Đợi tối đa 60 giây (thăm dò mỗi 2 giây) tới khi `GET /api/v1/messages` có thư; assert tiêu đề chứa `FIRING:WARNING` và `TohakuEmailSmokeTest`.
  - `POST` lại alert với `endsAt` = bây giờ; đợi tối đa 60 giây (route con có `group_interval: 10s`) tới khi có thư chứa `RESOLVED`.
  Xác nhận đường dẫn API Mailpit với bản đã ghim trước khi viết (spec ghi UNVERIFIED).

- [ ] **Step 2: Chạy test, xác nhận pass** trên stack `monitoring`:
  Run: `docker compose --profile monitoring up -d alertmanager mailpit && uv run --with pytest --with httpx pytest -q infra/monitoring/tests/test_alert_email.py`
  Expected: `1 passed`.

- [ ] **Step 3: Kiểm trên stack thật** (profile `lake` + `monitoring`, dùng project compose riêng, không đụng stack của phiên khác):
  - `curl -s 'http://127.0.0.1:19090/api/v1/series?match[]=tohaku_lake_job_last_success_timestamp_seconds'` phải thấy `job="recon_fee_dbt_job"` (cần chạy job đó một lần) và không thấy `exported_job`; series `job="maintenance"` cũng phải có (hai rule `LakeMaintenanceStale` cũ giờ mới khớp được).
  - Restart `alertmanager`; xác nhận Mailpit không nhận thêm thư trùng trong 5 phút.
  Ghi kết quả (lệnh, đầu ra rút gọn, ngày) vào `docs/STATUS.md`.

- [ ] **Step 4: Tài liệu**
  - `infra/README.md`: sửa dòng "Không có Alertmanager" trong bảng "Yêu cầu môi trường thật" thành các dòng: Mailpit + `require_tls: false` + địa chỉ giả chỉ cho local; production cần file cấu hình riêng (SMTP thật, TLS, `auth_password_file`), file đó nằm ngoài repo nên CI không `amtool check-config` nó; kênh đánh thức người (on-call) cho `critical` vẫn là việc lát vận hành; `AlertEmailFailing` gửi qua chính đường email đang hỏng nên không tự báo được, production cần kênh thứ hai hoặc dead-man's switch (alert `Watchdog` luôn bắn, bên ngoài báo khi nó im). Thêm cách mở Mailpit và cách chạy test gửi thư.
  - `README.md`: dòng Monitoring cập nhật trạng thái (có Alertmanager, email).
  - `docs/STATUS.md`: thêm dòng cho lát này với bằng chứng thật đã chạy.

- [ ] **Step 5: Commit**
  ```bash
  git add infra/monitoring/tests/ infra/README.md README.md docs/STATUS.md
  git commit -m "test(monitoring): email smoke test through Mailpit; document alert delivery"
  ```
