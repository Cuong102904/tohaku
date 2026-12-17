# Gửi alert qua email và alert theo giờ sẵn sàng của đối soát, phí

**Ngày:** 2026-12-15. **Trạng thái:** chờ duyệt. **Cỡ việc:** nhỏ (thiết kế ngắn).

## 1. Vì sao

Stack đã có khoảng 34 alert Prometheus (`infra/monitoring/prometheus/alerts.yml`) nhưng **không gửi đi đâu**: chưa có
Alertmanager (`infra/README.md`, mục "Yêu cầu môi trường thật"). Bằng chứng: nightly `lake-integration` đỏ 5 ngày
(07/12 → 11/12) mà không ai biết.

Cuối dây chuyền cũng chưa có người gác: không có alert nào hỏi "báo cáo đối soát và phí của ngày hôm qua đã có chưa".
Phần lớn alert hiện có gác máy móc (Trino, Connect, CDC), không gác con số người dùng đọc.

## 2. Mục tiêu

1. Mọi alert đang có được gửi qua **email**, có gom nhóm, nhắc lại và báo khi đã hết lỗi.
2. Thêm alert theo **giờ sẵn sàng** của đối soát và phí, hai nấc:
   - 07:00 giờ VN chưa có kết quả ngày D-1: `warning`.
   - 08:00 giờ VN chưa có: `critical`.
3. Thử được hết ở local mà không gửi thư thật.

**Không làm:** kênh khác (Slack, Telegram, PagerDuty); alert KPI nghiệp vụ (tỉ lệ authorize, volume bất thường); dọn bớt
alert hạ tầng; owner theo asset; quét PAN. Các việc này để lát sau.

**Không được xảy ra:** email dồn dập (mỗi 15 giây một thư); mật khẩu SMTP nằm trong repo; cấu hình local trở thành mặc
định khi go-live mà không ai biết.

## 3. Ràng buộc

- Giờ chốt **08:00** là mặc định do Claude đề xuất, chủ repo chưa có giờ chốt nghiệp vụ (2026-12-15). Căn cứ: file Ibis tới
  06:00 (`docs/05` §7.3); lịch `recon_dbt_daily` chạy `recon_fee_dbt_job` (đối soát rồi phí, một job) lúc 06:15
  (`definitions.py`); job này mất khoảng 100 giây trên 14 ngày dữ liệu (`docs/STATUS.md`, S9a). `recon_dbt_job` không có
  lịch, chỉ chạy tay; lịch 06:30 là `perf_dbt_job` (hiệu suất), ngoài phạm vi lát này. Đổi giờ chỉ là đổi một số trong rule.
- Đổi nguồn khi go-live chỉ bằng cấu hình (`AGENTS.md`): SMTP thật thay Mailpit, không sửa code.
- Secret qua file trong `.secrets/`, như các service khác.

## 4. Các cách đã cân nhắc

| Cách | Được | Mất | Chọn |
|---|---|---|---|
| **A. Alertmanager gửi email qua SMTP** (Prometheus → Alertmanager → SMTP) | Một đường cho mọi alert; gom nhóm, nhắc lại, resolved, silence có sẵn; chuẩn của hệ Prometheus | Thêm một service | **Có** |
| B. Grafana Alerting gửi email | Grafana đã có | Hai nơi định nghĩa alert (Prometheus rule và Grafana rule); `promtool test` không kiểm rule Grafana | Không |
| C. Dagster tự gửi email (failure sensor) | Báo đúng run fail | Chỉ phủ Dagster; CDC, sink, Trino vẫn câm; trùng với exporter `dagster-status` đã có | Không |

Chủ repo đồng ý cách A cùng Mailpit cho local (2026-12-15).

## 5. Thiết kế

### 5.1 Service mới (profile `monitoring`)

- **Alertmanager** (`prom/alertmanager`, ghim digest như các image khác trong `infra/services/versions.lock.json`), cấu hình ở
  `infra/monitoring/alertmanager/alertmanager.yml`. Cổng chỉ bind `127.0.0.1`.
- **Mailpit** (hộp thư giả): nhận SMTP ở cổng 1025, giao diện xem thư ở `127.0.0.1:8025`. Chỉ dành cho local và CI.
- `prometheus.yml` thêm khối `alerting:` trỏ tới Alertmanager.

### 5.2 Định tuyến

- `group_by: [alertname]`, `group_wait: 30s`, `group_interval: 5m`, `repeat_interval: 4h`.
- `critical` và `warning` cùng gửi tới một địa chỉ (đặt trong file cấu hình của từng môi trường, §5.3). Tiêu đề thư có mức độ: `[CRITICAL]`,
  `[WARNING]`, `[RESOLVED]`.
- Inhibit duy nhất: `ReconFeeNotReadyBy07` (`warning`) bị chặn khi `ReconFeeNotReadyBy08` (`critical`) đang bắn, để
  sau 08:00 chỉ còn một thư. Không inhibit theo `LakeDbtStale`: hai alert không chung nhãn nào, nên inhibit sẽ tắt
  alert 08:00 mỗi khi `raw` trễ 30 phút ở bất kỳ giờ nào, mà alert 08:00 mới là cái người dùng cần.
- Alertmanager có volume dữ liệu riêng (`alertmanager-data`) để giữ silence và nhật ký đã gửi; mất volume thì khởi động lại
  sẽ gửi lại thư và mất silence.

### 5.3 Cấu hình SMTP

| Biến | Local (mặc định) | Môi trường thật |
|---|---|---|
| `smarthost` | `mailpit:1025` | SMTP công ty hoặc dịch vụ gửi thư (SES, SendGrid, Mailgun), TLS bắt buộc |
| `require_tls` | `false` (chỉ Mailpit) | `true` |
| Mật khẩu | không cần | `.secrets/alertmanager-smtp-password`, đọc qua `auth_password_file` |
| Người nhận | địa chỉ giả `alerts@tohaku.local` | địa chỉ thật |

Alertmanager không đọc biến môi trường trong file cấu hình. Cách chọn: **mỗi môi trường một file**
(`alertmanager.yml` cho local, file production do lát hạ tầng tạo ngoài repo hoặc qua secret), mount bằng biến Compose
`TOHAKU_ALERTMANAGER_CONFIG` (mặc định file local). Không thêm entrypoint render template.

`require_tls: false` và địa chỉ giả là thiết lập tạm cho local; thêm một dòng vào bảng "Yêu cầu môi trường thật" của
`infra/README.md` (kèm ghi chú: file production nằm ngoài repo nên CI không chạy `amtool check-config` trên nó; lát hạ tầng phải tự kiểm), và sửa dòng "Không có Alertmanager" (dòng đó nói on-call chỉ cho `critical`; lát này gửi cả `warning`
qua email, on-call đánh thức người vẫn chỉ cho `critical` khi có kênh đó).

### 5.4 Sửa nhãn `job` của exporter Dagster (lỗi có sẵn)

Exporter `dagster-status` phát metric có nhãn `job="<tên job Dagster>"` (`metrics.py`), nhưng scrape config
`dagster-status` (`prometheus.yml`) không có `honor_labels: true`. Prometheus ghi đè `job` thành `dagster-status` và đổi
nhãn gốc thành `exported_job`, nên selector `{job="maintenance"}` của `LakeMaintenanceStale` có khả năng **không bao giờ
khớp** trên stack thật; `promtool test` vẫn xanh vì dùng series tự tạo. Sửa: thêm `honor_labels: true` cho job
`dagster-status` (exporter là của mình, không có nhãn nào khác bị ghi đè ngoài ý muốn), rồi kiểm trên stack thật bằng
`GET /api/v1/series?match[]=tohaku_lake_job_last_success_timestamp_seconds` phải thấy `job="recon_fee_dbt_job"`.

### 5.5 Alert giờ sẵn sàng

Nhóm mới `tohaku-readiness` trong `alerts.yml`, gác **một job**: `recon_fee_dbt_job` (đối soát rồi phí). Metric:
`tohaku_lake_job_last_success_timestamp_seconds{job="recon_fee_dbt_job"}` (đã có, `JOBS` trong `metrics.py`).

Nửa đêm VN hôm nay tính theo UTC: `floor((time() + 25200) / 86400) * 86400 - 25200`. Giờ VN = UTC + 7, không có giờ
mùa hè. Dùng mốc nửa đêm thay cho "06:00" để không phụ thuộc lịch chạy.

- `ReconFeeNotReadyBy07` (`warning`): lần thành công gần nhất trước nửa đêm VN hôm nay, và giờ VN trong khoảng
  07:00–23:59 (UTC `hour() >= 0 and hour() < 17`).
- `ReconFeeNotReadyBy08` (`critical`): như trên, giờ VN 08:00–23:59 (UTC `hour() >= 1 and hour() < 17`).
- `ReconFeeNeverSucceeded` (`warning`): series vắng mặt khi exporter còn sống
  (`absent(...) and on() tohaku_lake_exporter_up == 1`), cùng mẫu với `LakeMaintenanceStale` lý do `never_succeeded`.
- Annotation nói rõ việc cần làm: nếu `LakeLandingStale` hoặc check `landing_fresh_ibis` cũng đỏ thì là **chưa có file
  Ibis** (liên hệ acquirer), không phải pipeline hỏng.

Giới hạn đã biết: "job thành công" chưa chắc là "đã có số của ngày D-1" (job vẫn thành công khi file chưa tới). Phần
"chưa có file" do alert landing bắt. Đo theo ngày dữ liệu trong `marts` là việc của lát sau.

### 5.6 Giám sát chính đường gửi thư

- `AlertmanagerDown` (`critical`): `up{job="alertmanager"} == 0` trong 5 phút (Prometheus scrape Alertmanager). Thư cho
  chính alert này không gửi được khi Alertmanager chết; nó hiện trên UI Prometheus và Grafana. Kênh thứ hai là việc của
  lát vận hành.
- `AlertEmailFailing` (`critical`): `increase(alertmanager_notifications_failed_total{integration="email"}[15m]) > 0`.

### 5.7 Kiểm chứng

1. `promtool check config` và `promtool test rules` cho rule mới (thêm ca vào `alerts.test.yml`): trước và sau 07:00 và
   08:00 VN, qua mốc 17:00 UTC (đổi ngày VN), job đã chạy hôm nay, và series vắng mặt.
2. `amtool check-config` cho `alertmanager.yml`.
3. Test tích hợp: bật profile `monitoring`, gửi một alert giả vào API của Alertmanager, đợi Mailpit nhận thư
   (API `GET /api/v1/messages`), kiểm tiêu đề có mức độ và tên alert. Rồi gửi resolved, kiểm thư `[RESOLVED]`.
4. Mở rộng bước promtool có sẵn trong `.github/workflows/cdc.yml` thêm `amtool check-config`; test gửi thư chạy trong
   workflow đó nếu dựng được Alertmanager + Mailpit mà không cần stack `lake`, nếu không thì ghi lệnh chạy local trong
   `infra/README.md`.
5. Trên stack thật (profile `lake` + `monitoring`): kiểm nhãn `job` như §5.4.

## 6. Để lại cho người làm

- Mẫu nội dung thư (template Alertmanager), miễn có: tên alert, mức độ, giờ bắt đầu, annotation `summary`, link Grafana.
- Tên service, cổng host cho Mailpit, vị trí file test.
- Cập nhật `README.md`, `infra/README.md` và `docs/STATUS.md` sau khi xong.
