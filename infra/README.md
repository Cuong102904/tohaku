# Hạ tầng local (một máy)

| Thư mục | Nội dung |
|---|---|
| `services/kafka/` | Broker KRaft 4.1.1, JMX agent, script tạo topic với topology cố định (1 partition, RF 1, retention 7 ngày) |
| `services/kafka-connect/` | Worker Connect + plugin Debezium 3.3.2, Apicurio converter, Iceberg sink 1.9.2, FileConfigProvider; overlay `source-network.compose.yml` để nối network nguồn, overlay `lake.compose.yml` mount secret của sink (bắt buộc khi tạo lại `connect`, xem README thư mục) |
| `services/cdc-tools/` | Image tooling Python (CLI `tohaku-cdc`, test, benchmark) |
| `services/postgres/` | **Chỉ** hợp đồng yêu cầu với nguồn (WAL, role, quyền monitor); không deploy PostgreSQL |
| `services/rustfs/`, `services/lakekeeper/`, `services/trino/` | Profile `lake`: object storage S3, Iceberg REST catalog (+ bootstrap warehouse `tohaku`, namespace `raw`, `events`, `core`), engine truy vấn. Bật bằng `docker compose --profile lake up -d`; kiểm tra bằng `services/lake/smoke.sh` |
| `services/versions.lock.json` | Checksum artifact (JMX agent, Debezium, Apicurio converter, Iceberg sink), digest image gốc và id image tự build trên máy dựng |
| `monitoring/` | Prometheus (scrape, alert rules `tohaku-cdc`, `tohaku-lake`, `tohaku-readiness`, `tohaku-alerting`, test promtool, query slot), Alertmanager gửi email (`alertmanager/`, Mailpit ở local), test gửi thư (`tests/`), Grafana provisioning, dashboard `Tohaku CDC` và `Tohaku Lake` |

Dagster (profile `lake`, UI `127.0.0.1:13001`): `dagster-db` (Postgres), `dagster-code`, `dagster-webserver`, `dagster-daemon` và `dagster-status-exporter`, cùng image build từ `pipelines/orchestration/dagster/Dockerfile` (README module).

Lệnh đầy đủ cho stack lake kèm monitoring (overlay bắt buộc vì `connect` mount secret của sink):

```bash
docker compose -f docker-compose.yml -f infra/services/kafka-connect/lake.compose.yml \
  --profile lake --profile monitoring up -d
```

### Chạy monitoring mà không bật lake

`prometheus.yml` scrape cố định cả target của lake, nên với `--profile monitoring` mà không có `--profile lake`, các
alert sau **luôn bắn** và đó là điều đã biết, không phải sự cố:

| Alert | Vì sao |
|---|---|
| `CdcTargetDown` (`up == 0`, 60 s), với `job` = `connect-status-lake`, `lakekeeper`, `trino` | Ba target này thuộc profile `lake` nên không tồn tại. (`job="postgres"` cũng bắn khi chưa có overlay nối network nguồn, không liên quan tới lake.) |
| `LakekeeperDown` (2 phút) | `up{job="lakekeeper"} == 0` |
| `TrinoDown` (2 phút) | `up{job="trino"} == 0` |

`LakeSinkTaskNotRunning` và `LakeSinkNoCommit` **không** bắn: exporter `connect-status-exporter-lake` nằm trong
profile `lake` (không phải `monitoring`), nên khi lake tắt không có series `tohaku_lake_sink_*` nào; JMX của Connect
cũng không có series của connector `tohaku-iceberg-cdc`. Compose không biểu diễn được "lake VÀ monitoring", nên
exporter này chạy cả khi chỉ bật `lake` (không ai scrape, 128 MB). Các alert này cũng được gửi email (Mailpit ở
local); muốn không nhận thì bật cả hai profile, hoặc tạo silence trên Alertmanager (`127.0.0.1:19093`).

### Gửi alert qua email

Prometheus gửi mọi alert sang Alertmanager, Alertmanager gửi email (spec
`docs/superpowers/specs/2026-12-15-alert-email-delivery-design.md`). Gom theo `alertname`, chờ 30 giây, nhắc lại mỗi
4 giờ, có thư `[RESOLVED]` khi hết lỗi. Tiêu đề thư: `[FIRING:CRITICAL] <alert>`, `[FIRING:WARNING] <alert>`,
`[RESOLVED] <alert>`.

- Local: cấu hình mặc định `monitoring/alertmanager/alertmanager.yml` gửi vào **Mailpit**, hộp thư giả không gửi ra
  ngoài. Xem thư ở `http://127.0.0.1:18025` (`TOHAKU_MAILPIT_PORT`). Alertmanager UI ở `http://127.0.0.1:19093`.
- Môi trường thật: đặt `TOHAKU_ALERTMANAGER_CONFIG` trỏ tới file cấu hình riêng (SMTP thật, `smtp_require_tls: true`,
  `auth_username`, `auth_password_file: /run/secrets/alertmanager-smtp-password`, địa chỉ nhận thật) và
  `TOHAKU_ALERTMANAGER_SMTP_PASSWORD_FILE` trỏ tới file mật khẩu SMTP (mặc định `/dev/null`). File cấu hình production
  phải giữ `templates: [/etc/alertmanager/email.tmpl]` (template luôn mount từ repo). Không sửa code. Profile
  `monitoring` vẫn bật `mailpit`; ở production không dùng thì không start nó (`up -d prometheus grafana alertmanager`).
  Chưa đặt `--web.external-url`, nên nút "View In Alertmanager" trong thư trỏ tới tên container.
- Alert giờ sẵn sàng (`tohaku-readiness`): `ReconFeeNotReadyBy07` (`warning`) và `ReconFeeNotReadyBy08`
  (`critical`) khi `recon_fee_dbt_job` chưa thành công từ nửa đêm VN, ngoài khung 00:00–06:59 VN; alert 08 chặn
  alert 07 để chỉ còn một thư. `ReconFeeNeverSucceeded` khi job chưa từng chạy thành công.
- Test gửi thư (cần `alertmanager` và `mailpit` đang chạy):

```bash
docker compose --profile monitoring up -d alertmanager mailpit
uv run --no-project --with pytest --with httpx pytest -q infra/monitoring/tests/test_alert_email.py
```

Secret cục bộ cần có trong `.secrets/` trước khi `up` (thiếu file thì Docker tạo thư mục tại đường dẫn đó):
`registry-db-password`, `registry.properties` (stack lõi), `rustfs-root`, `lakekeeper-db-password`,
`lakekeeper.properties`, `trino-iceberg.properties`, `iceberg-sink.properties`, `dagster-db-password` (lake), `grafana-admin-password`
(monitoring). Grafana chạy uid 472 nên file password của nó phải đọc được bởi uid đó (máy dựng đặt mode 644; các
file khác giữ 600). Cách tạo từng file: README của service tương ứng.

Thư mục `.data/lake/catalog-backup` phải có trước lần `up` đầu tiên của `dagster-status-exporter` (mount chỉ đọc;
thiếu thì Docker tạo bằng root và `backup.sh` không ghi được).

Các thiết lập local đã biết còn khác môi trường thật được liệt kê ở mục [Yêu cầu môi trường thật](#yêu-cầu-môi-trường-thật).

Compose project mặc định là `tohaku-cdc`. Stack test phải dùng project `tohaku-cdc-test-*` qua
`pipelines/ingestion/debezium/scripts/test-stack.sh`. `docker compose down` không kèm `-v` thì giữ
volume Kafka/Prometheus/Grafana; chỉ xóa volume của project test.

Khi bên nguồn bàn giao deployment, chỉ ghép network/DNS có sẵn qua overlay; không thêm hoặc ghi đè
service PostgreSQL của nguồn trong Compose này.

## Yêu cầu môi trường thật

Stack này chạy trên một máy để làm và kiểm nghiệp vụ (`AGENTS.md`, "Giai đoạn hiện tại"); hạ tầng production quyết
định sau. Bảng dưới liệt kê mọi thiết lập local đã biết là không dùng được cho production: mỗi dòng nói vì sao local
chọn vậy và môi trường thật phải làm gì. Spec: `docs/superpowers/specs/2026-11-12-lake-production-hardening-design.md` §5.2.

| Thiết lập local hiện tại | Vì sao ở local | Môi trường thật phải làm | Ai / lát |
|---|---|---|---|
| RustFS một node, một volume, chạy root (`user: "0"`), không versioning | Một máy; image chỉ ghi được volume bằng root | Object storage nhiều node hoặc S3 có replication; versioning hoặc object lock cho prefix `warehouse/raw/`; chạy non-root (bước init `chown`) | lát hạ tầng |
| Một khoá root RustFS dùng chung cho sink, Trino, Lakekeeper, init | Đơn giản hoá bootstrap | Mỗi service một principal: sink chỉ ghi prefix lake, Trino chỉ đọc `raw`, Lakekeeper khoá riêng; credential vending của Lakekeeper | lát hạ tầng |
| Lakekeeper, Trino, Connect REST không xác thực; Lakekeeper `delete-profile: hard` | Cổng chỉ bind `127.0.0.1` | OIDC + phân quyền (OpenFGA); `raw` không drop được bởi dbt/Dagster; Connect REST sau xác thực | lát hạ tầng |
| Kafka 1 partition, RF 1, retention 7 ngày, PLAINTEXT; `init-topics.sh` từ chối topology khác | Một broker | RF 3, `min.insync.replicas=2`, TLS; số partition theo tải; tham số hoá `init-topics.sh` | lát hạ tầng |
| Sink `tasks.max=1` | Chưa kiểm nhiều task với coordinator của sink | Test nhiều task/partition trước khi tăng | lát lake tiếp |
| Secret qua `env_file`/biến môi trường (Lakekeeper, Dagster) thấy được bằng `docker inspect` | Image không đọc secret từ file | Secret manager | lát hạ tầng |
| Backup catalog (`.data/lake/catalog-backup`), backup registry, quarantine bản ghi hỏng (`.data/lake/quarantine`) cùng máy | Một máy | Lưu ngoài máy: bucket riêng có retention, không cùng failure domain | lát hạ tầng |
| Giới hạn bộ nhớ: Trino heap 1536M (`query.max-memory=1GB`), Kafka/Connect/Trino/`dagster-code` 2 GB, RustFS và Lakekeeper 512 MB, Postgres catalog/Dagster 256 MB | Vừa máy dev, dữ liệu test nhỏ | Tính lại theo tải đo được (mục quy mô dưới), đặt request/limit theo đo đạc | lát hạ tầng |
| Alertmanager gửi vào Mailpit, `smtp_require_tls: false`, địa chỉ giả `alerts@tohaku.local` | Thử được đường gửi thư mà không gửi ra ngoài | File cấu hình riêng qua `TOHAKU_ALERTMANAGER_CONFIG`: SMTP thật có TLS, `auth_password_file`, người nhận thật. File này nằm ngoài repo nên CI không `amtool check-config` nó: phải tự kiểm khi đổi | lát hạ tầng |
| Chỉ có kênh email, không có kênh đánh thức người | Một kênh đủ cho giai đoạn này | Kênh on-call cho `critical`; kênh thứ hai hoặc dead-man's switch (alert `Watchdog` luôn bắn, hệ bên ngoài báo khi nó im), vì `AlertEmailFailing` đi qua chính đường email đang hỏng | lát vận hành |
| `core.stg_<bảng>` là view, window trên toàn bộ `events` | Dữ liệu nhỏ (spike S3: 180 nghìn dòng) | Chuyển sang bảng nạp tăng dần khi `events.<bảng>` vượt 50 triệu dòng hoặc truy vấn `stg_` quá 30 giây (ngưỡng đề xuất) | lát silver |
| Checksum plugin Iceberg sink (Confluent Hub) lấy từ chính file tải về | Hub không công bố checksum | Build sink từ source Apache Iceberg có ký, hoặc mirror nội bộ có kiểm | lát hạ tầng |
| Dagster một instance, run chạy trong code server | Một máy | Run launcher tách tiến trình (K8s/Docker launcher có health check), Postgres có backup | lát vận hành |

### Quy mô

Nguồn số liệu: `docs/05-fake-data-rules.md` §2 (khoảng 3.000 đơn/ngày) và chế độ stress §13 (×50: khoảng 450 nghìn
đơn trong ngày 11/11, đỉnh khoảng 40 nghìn đơn/giờ). Giả định khoảng 10 event CDC cho mỗi đơn (intent và attempt, tạo
và cập nhật), đỉnh là khoảng 110 event/giây; cần đo lại bằng benchmark khi có nguồn thật.

- Sink commit 5 phút, một task: khoảng 288 file mỗi ngày mỗi bảng `raw` (nhiều hơn khi một commit vắt qua nửa đêm UTC).
  `optimize` hằng đêm gộp partition các ngày trước về file `target-file-size-bytes` 128 MB (`raw`) và 256 MB (`events`).
- Snapshot: 288 mỗi ngày mỗi bảng; `expire` giữ 7 ngày (khoảng 2.016), tối đa 30 ngày khi dbt chậm (spec §3.1).
  Metadata giữ `previous-versions-max=2016` phiên bản cho cùng cửa sổ 7 ngày.
- dbt chạy khi `raw` có snapshot dữ liệu mới (theo dõi mỗi phút): tối đa khoảng 288 lần nạp mỗi ngày.

### Bộ nhớ đo được với `ci.compose.yml` (2026-11-12)

Chạy đủ 4 file test tích hợp (37 test, khoảng 47 phút) trên máy dev với override chỉ dành cho CI. Đỉnh RAM theo
`docker stats` (gồm cả page cache, nên chạm trần không có nghĩa là thiếu; không container nào bị OOM-kill):

| Container | Đỉnh / trần (MiB) |
|---|---|
| trino | 1280 / 1280 |
| connect | 838 / 1024 |
| kafka | 677 / 768 |
| rustfs | 507 / 512 |
| registry | 324 / 768 |
| dagster-code | 265 / 1024 |
| lakekeeper-db | 195 / 256 |
| dagster-webserver, dagster-daemon | khoảng 130 / 512 mỗi cái |
| còn lại (exporter, lakekeeper, registry-db, dagster-db) | dưới 100 mỗi cái |

Tổng các đỉnh khoảng 4,7 GB, vừa runner GitHub cho repo private (khoảng 7 GB). Đây không phải số đo hiệu năng.

