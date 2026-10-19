# Thiết kế generator dữ liệu giả (`simulator/`)

- **Ngày:** 2026-10-09
- **Trạng thái:** chờ duyệt
- **Đọc trước:** `03` (nguồn dữ liệu), `04` (bảng OLTP), `05` (luật sinh dữ liệu, đã duyệt), `decisions/006` (kiến trúc, cách xây từng lát cắt)

## 1. Mục tiêu

`05` đã chốt **sinh dữ liệu gì** và **theo luật nào**. Tài liệu này chốt **sinh bằng cách nào**: code đặt ở đâu, chia khối ra sao, chạy thế nào, kiểm tra thế nào.

Phạm vi theo cách xây của `006`:

- **Khung đầy đủ:** chốt kiến trúc cho toàn bộ `05`, để các lát cắt sau chỉ thêm khối, không phải đập đi.
- **Chi tiết cho lát 1:** chỉ phần generator mà lát 1 của pipeline cần (Postgres, `payment_intent` + `payment_attempt`). Plan và code đợt này chỉ làm phần này.

## 2. Nguồn dữ liệu và cách lấy

| Dữ liệu | Cách có | Nhãn | Lát cắt |
|---|---|---|---|
| Schema 13 bảng OLTP | Áp migration Hyperswitch v1 tại commit `1592793`, **tải về lúc setup**, không chép vào repo (`CLAUDE.md`) | thật | 1 |
| Nội dung OLTP | Generator sinh theo `05` | giả lập | 1 trở đi |
| File settlement 3 connector | Generator sinh từ sổ sự kiện (§4), format theo `03` §3.2 | theo mẫu tham khảo / giả lập | 6 trở đi |
| `fx_rate` | Script tải tỷ giá Vietcombank 12 tháng, lưu CSV | thật | 6 |
| `mcc` | Script tải `greggles/mcc-codes`, lưu CSV | thật (trừ `mcc_group`) | 6 |
| Lịch nghỉ lễ Việt Nam | Nhập tay vào file cấu hình, ghi nguồn (OQ-05-02) | thật | 6 |
| `merchant_profile`, `merchant_pricing`, `connector_cost` | Generator xuất từ cấu hình | giả lập / theo mẫu tham khảo | 6 |

Không dùng bộ dữ liệu công khai nào (PaySim, Kaggle…) làm nguồn cho OLTP. Lý do ở `decisions/004`: nghiệp vụ khác, không có intent/attempt/connector/settlement.

## 3. Bố cục thư mục

```
tohaku/
├── docs/
├── simulator/                 ← đóng vai PSP + acquirer (hệ thống bên ngoài)
│   ├── README.md              ← cách chạy
│   ├── pyproject.toml
│   ├── config/
│   │   └── default.yaml       ← mọi tham số mặc định của 05
│   ├── scripts/               ← setup: tải migration Hyperswitch, tải tỷ giá, MCC
│   ├── src/tohaku_sim/
│   │   ├── config.py          ← đọc và kiểm tra cấu hình
│   │   ├── rng.py             ← bộ sinh số ngẫu nhiên theo thực thể
│   │   ├── clock.py           ← đồng hồ mô phỏng, lịch, múi giờ
│   │   ├── world/             ← thực thể nền: merchant, connector, issuer, BIN, thẻ
│   │   ├── behavior/          ← vòng đời một đơn → chuỗi sự kiện
│   │   ├── scenarios/         ← D1–D6, S1–S3 (lát sau)
│   │   ├── ledger/            ← sổ sự kiện theo thời gian mô phỏng
│   │   ├── writers/           ← ghi ra ngoài: Postgres, file, CSV tham chiếu, đáp án
│   │   ├── faults/            ← làm hỏng đầu ra (lát sau)
│   │   ├── checks/            ← tự kiểm tra (05 §15)
│   │   └── cli.py
│   └── tests/
├── platform/                  ← nền tảng dữ liệu; tạo khi lát cắt cần, không tạo trước
├── docker-compose.yml
└── .data/                     ← gitignore; dữ liệu sinh ra
    ├── vendor/                ← migration Hyperswitch đã tải
    ├── landing/               ← file settlement + bảng tham chiếu (trước khi có RustFS)
    └── answers/               ← đáp án; pipeline không bao giờ đọc
```

- `simulator/` và `platform/` **không import lẫn nhau**. Hai bên chỉ gặp nhau qua Postgres và `landing/` (`006`).
- Khi có RustFS (lát 3), writer của `landing/` đổi sang ghi S3. Phần sinh dữ liệu không đổi.

## 4. Kiến trúc

```
config/default.yaml + seed
        │
        ▼
   world (sinh 1 lần) ──► behavior: mỗi đơn ──► sự kiện có mốc thời gian ──► ledger (heap theo thời gian)
                            ▲                                                       │ lấy ra theo thứ tự
                       scenarios                                                    ▼
                    (luật phụ, lát sau)                                  faults (lát sau) ──► writers
                                                                                               ├─ Postgres OLTP
                                                                                               ├─ landing/ file settlement
                                                                                               ├─ landing/ CSV tham chiếu
                                                                                               └─ answers/
```

### 4.1 Quyết định trọn vòng đời lúc tạo đơn

- Khi đến giờ tạo một đơn, `behavior` quyết định luôn cả vòng đời: các attempt, 3DS, retry, capture hoặc void, treo rồi được giải quyết. Về sau còn có refund và dispute.
- Kết quả là một danh sách sự kiện có mốc thời gian, phần lớn nằm trong tương lai. Danh sách được đẩy vào `ledger`.
- Phụ thuộc giữa các đơn (lát sau) vẫn đúng. Ví dụ blocklist sinh ra từ dispute gian lận lưu kèm mốc hiệu lực. Đơn gây ra nó luôn được tạo trước, nên khi xét đơn sau thì mốc đã biết.

### 4.2 Sổ sự kiện (`ledger`)

- Là một hàng đợi ưu tiên, khóa `(sim_time, seq)`. `seq` tăng dần để giữ thứ tự ổn định khi trùng thời điểm.
- Vòng chạy chính: xen kẽ giữa "tạo đơn kế tiếp" và "lấy sự kiện đã tới hạn", luôn theo thứ tự thời gian mô phỏng.
- Mỗi sự kiện là **một thay đổi nghiệp vụ**: tạo intent, tạo attempt, đổi trạng thái attempt, đổi trạng thái intent… Writer chuyển nó thành một lệnh insert hoặc update.
- Sổ còn được ghi ra Parquet (lát sau) làm đầu vào cho tự kiểm tra và đáp án. File settlement sinh từ sổ, **không đọc lại OLTP** (`05` §13.3).

### 4.3 Hai tầng tạo "vấn đề"

| Tầng | Làm gì | Ví dụ | Đáp án |
|---|---|---|---|
| `scenarios` | **Đổi luật của thế giới**: là các hàm chỉnh xác suất hoặc hành vi, bật theo ngày | D1: hệ số approve JCB × Heron × 18–23h × 0,65 từ 1/5 | `scenarios.csv` |
| `faults` | **Làm hỏng đầu ra**, sự thật trong sổ vẫn đúng | Bỏ một dòng `Settled` khỏi file Kestrel | `recon_breaks.csv`, `file_events.csv`, `dq_planted.csv` |

Mỗi lỗi được tiêm thì đồng thời ghi một dòng vào đáp án. Nhờ đó đáp án luôn khớp với cái đã cài.

### 4.4 Tái lập

- Mỗi thực thể có bộ sinh số ngẫu nhiên riêng, lấy từ `numpy.random.SeedSequence([seed, domain, index])`. `domain` là mã số nguyên cố định cho từng loại thực thể (ví dụ đơn hàng là `1`), `index` là số thứ tự thực thể. Đơn thứ `i` dùng `[seed, 1, i]`.
- Nhờ vậy, bật hay tắt một kịch bản chỉ làm đổi các đơn mà kịch bản đó chạm tới, không làm xáo trộn toàn bộ dữ liệu.
- ID (`pay_…`, `attempt_id`…) cũng sinh từ bộ số ngẫu nhiên của thực thể, nên cùng seed thì ra cùng ID.
- `run_info.csv` ghi seed, mã băm cấu hình, phiên bản generator và cửa sổ thời gian.

### 4.5 Thời gian

- Cửa sổ và mọi luật mùa vụ tính theo **giờ Việt Nam** (`05` §2).
- Cột `TIMESTAMP` trong OLTP lưu **UTC, không múi giờ** (`04` §5.0). Writer đổi sang UTC lúc ghi.
- `created_at`, `modified_at` lấy theo đồng hồ mô phỏng, không theo giờ máy (`05` §12).

### 4.6 Ghi vào Postgres

- Dùng psycopg 3. Gom nhiều lệnh vào một giao dịch DB để chạy nhanh. Mỗi update vẫn là một lệnh riêng, nên CDC thấy từng thay đổi (`05` §13.1).
- Lệnh được ghi đúng thứ tự lấy ra từ sổ, nên `lsn` tăng theo thời gian nghiệp vụ.
- Cột không dùng cho KPI điền theo `05` §12: cho phép `NULL` thì để `NULL`; `NOT NULL` thì điền hằng số hợp lệ; cột BYTEA thì điền bytes ngẫu nhiên.

### 4.7 Hai chế độ chạy

| Lệnh | Đồng hồ | Lát cắt |
|---|---|---|
| `tohaku-sim backfill --seed 42 [--from D --to D]` | Chạy nhanh hết mức | 1 |
| `tohaku-sim live --speed N` | Theo giờ thật, nhân tốc độ N | 2 |
| `tohaku-sim check` | Tự kiểm tra trên dữ liệu đã sinh; ghi `answers/summary.md` | 1 |
| `tohaku-sim trace <payment_id \| demo:<nhánh>>` | Kể lại vòng đời một đơn kèm lý do từng quyết định | 1 |

`--from/--to` cho phép chạy thử cửa sổ ngắn (ví dụ 1 tuần) trước khi chạy đủ 12 tháng. Phần lưu điểm dừng và chạy tiếp (`05` §13.4) làm cùng chế độ `live`, ở lát 2.

## 5. Lộ trình theo lát cắt

| Lát cắt pipeline (`006`) | Generator thêm gì |
|---|---|
| **1. Postgres, 2 bảng** | Phần chi tiết ở §6 |
| 2. Kafka + Debezium | Chế độ `live`, điểm dừng và chạy tiếp |
| 3–5. RustFS, lake, dbt, Dagster | Writer `landing/` ghi S3. Ghi thêm các bảng cấu hình: `merchant_account`, `business_profile`, `merchant_connector_account`, `gateway_status_map` |
| 6. File của 1 connector | Script tải tỷ giá và MCC; CSV tham chiếu; file Kestrel; `faults` cho break đối soát của Kestrel; đáp án `recon_breaks` |
| Mở rộng | `captures`, refund, dispute; file Heron, Ibis; `scenarios` D1–D6, S1–S3; lỗi file; lỗi DQ; khách, địa chỉ, blocklist, gian lận; sổ ra Parquet |

Mỗi bước có spec ngắn và plan riêng, giống pipeline.

## 6. Chi tiết lát 1

### 6.1 Làm

- **Setup:**
  - `docker-compose.yml` có service Postgres; ghim phiên bản lúc viết plan.
  - Script tải thư mục `migrations/` của Hyperswitch tại commit `1592793` về `.data/vendor/`, rồi áp `up.sql` theo thứ tự tên thư mục. Cả 13 bảng đều được tạo, nhưng lát 1 chỉ ghi vào 2 bảng.
- **Cấu hình:** `default.yaml` chứa các tham số của `05` mà lát 1 dùng.
- **`world`:**
  - 30 merchant thật; nhóm lớn/vừa/nhỏ, ngành, ngày bắt đầu hợp tác; 5 merchant nhận USD (`05` §3.1).
  - Connector của từng merchant và tỷ trọng định tuyến (`05` §3.2).
  - Issuer và BIN giả; thẻ có `fingerprint_id` ổn định (`05` §3.4).
  - Mã lỗi riêng của từng connector, kể cả 2 mã không có trong bảng ánh xạ (`05` §3.5). Lát 1 dùng để điền năm cột lỗi của attempt (`error_code`, `error_message`, `unified_code`, `unified_message`, `error_details`, `05` §4.5); mã chưa phân loại nhận `UE_9000`. Bảng `gateway_status_map` ghi ở lát 3–5, từ cùng danh mục mã.
- **`behavior`:**
  - Số đơn mỗi giờ theo mùa vụ (`05` §4.1); số tiền log-normal theo ngành (`05` §4.2).
  - Định tuyến lần đầu và khi retry (`05` §4.3); tỷ lệ approve và các điều chỉnh, trừ dòng "giao dịch gian lận" (`05` §4.4).
  - Lý do từ chối, trừ nhóm "PSP chặn" (`05` §4.5).
  - Vòng đời attempt: không 3DS, có 3DS, 3DS thất bại, 3DS bỏ dở, capture tự động, capture thủ công, void, `capture_failed`, zombie auth (`05` §4.6). `manual_multiple` sinh ở lát có bảng `captures`; ở lát 1, tỷ trọng 2% của nó được gộp vào `manual`.
  - Retry tự động và retry do khách; `payment_intent.status`, `attempt_count`, `active_attempt_id`, `amount_captured` được update cùng lúc (`05` §4.6).
  - Attempt treo và được giải quyết muộn (`05` §4.8).
- **`writers`:** writer Postgres cho `payment_intent` và `payment_attempt`; writer `answers/run_info.csv`.
- **`checks`:** các kiểm tra ở §6.3.
- **Theo dõi được từng đơn** (§6.4): nhánh vòng đời của mỗi đơn, đơn mẫu cho từng nhánh, lệnh `trace`, báo cáo tóm tắt.

### 6.2 Chưa làm ở lát 1

Merchant test và tài khoản `test_mode`; blocklist và `router_declined`; gian lận; `integrity_failure`; `scenarios`; `faults`; refund, dispute, `captures`; khách và địa chỉ (`customer_id` để `NULL`); file settlement; bảng tham chiếu; chế độ `live`.

### 6.3 Kiểm tra

| Loại | Nội dung | Ngưỡng |
|---|---|---|
| Unit test | Từng khối của `world` và `behavior` với seed cố định: phân phối, chuyển trạng thái hợp lệ, số tiền minor unit | Theo từng test |
| Test tích hợp | Chạy 1 ngày vào Postgres thật; mọi dòng đọc lại được; enum đúng; `attempt_id` = `payment_id` + `_` + số thứ tự | Không lỗi |
| Tái lập | Chạy 2 lần cùng seed, cửa sổ 1 ngày; so mã băm dữ liệu của 2 bảng | Giống hệt |
| Tự kiểm tra (`05` §15) | Số đơn/ngày; tỷ trọng network, tiền tệ, connector; tỷ lệ approve theo connector; chạy trên 1 tuần và 12 tháng | 3.000 ± 5%; ± 2 điểm; ± 1 điểm |
| Không dữ liệu thật | Không có số thẻ đầy đủ; mọi BIN nằm trong bảng BIN giả | Tuyệt đối |
| Tốc độ | Đo thời gian backfill 12 tháng cho 2 bảng | Ghi lại để so với mục tiêu dưới 2 giờ của `05` §13.2 |
| Nhánh vòng đời | Mọi đơn được xếp vào đúng một nhánh trong danh sách §6.4; các nhánh thường gặp đều xuất hiện trong 1 ngày dữ liệu | Không có đơn chưa phân loại |
| Đơn mẫu | Mỗi nhánh có ít nhất một đơn mẫu sau khi chạy 12 tháng | Đủ 13 nhánh |
| Trace | `trace` tính lại một đơn và ra **đúng** các sự kiện đã ghi vào DB; ghi chú lý do không làm đổi dữ liệu sinh ra | Giống hệt |

### 6.4 Theo dõi được từng đơn

Dữ liệu sinh theo xác suất nên khó lần ngược. Lát 1 có thêm ba thứ để đọc và hỏi về dữ liệu.

**Nhánh vòng đời.** Mỗi đơn được xếp vào **một** nhánh theo attempt cuối cùng của nó (`05` §4.6–§4.8):

| Nhánh | Nghĩa |
|---|---|
| `success_no_3ds`, `success_3ds` | Thành công ngay lần đầu, capture tự động |
| `auto_retry_rescued`, `manual_retry_rescued` | Thất bại rồi được cứu nhờ retry tự động / khách tự thử lại |
| `declined_gave_up` | Bị từ chối, hết lượt thử hoặc khách bỏ đi |
| `three_ds_failed`, `three_ds_abandoned` | Rớt ở 3DS / bỏ dở 3DS |
| `manual_capture`, `voided`, `capture_failed`, `zombie_auth` | Capture thủ công: thành công / bị hủy / capture lỗi / không ai xử lý |
| `hanging_resolved`, `hanging_forever` | Attempt treo, được giải quyết sau 1–3 ngày / treo mãi |

**Đơn mẫu.** Không chèn đơn giả có ID đặc biệt vào OLTP, vì pipeline chỉ được thấy dữ liệu như hệ thống thật. Thay vào đó, sau khi chạy, generator chọn **đơn đầu tiên theo thời gian** của mỗi nhánh làm đơn mẫu và ghi vào `answers/demo_orders.csv` (nhánh, `payment_id`, thời điểm tạo, merchant). Cùng seed thì cùng đơn mẫu. Gọi bằng tên: `tohaku-sim trace demo:zombie_auth`.

**Lệnh `trace`.**
- Generator ghi `answers/orders_index.csv.gz`: mỗi đơn một dòng `payment_id`, `hour_index`, `k`, nhánh. Đây là khóa để tạo lại đúng bộ sinh số ngẫu nhiên của đơn (§4.4).
- `trace` dựng lại `world`, lấy lại đơn từ `hour_index` và `k`, rồi chạy lại vòng đời của **riêng đơn đó** ở chế độ ghi chú. Chế độ này ghi lại lý do của từng quyết định (xác suất và số rút được, mã lỗi, vì sao retry) mà không rút thêm số ngẫu nhiên nào, nên kết quả trùng khít với lần chạy backfill.
- Đầu ra: thông tin đơn và thẻ, rồi dòng thời gian theo giờ VN xen giữa sự kiện ghi DB và lý do. Sự kiện rơi sau cửa sổ chạy được đánh dấu "không ghi". Nếu có `--dsn`, `trace` so trạng thái cuối trong DB với kết quả tính lại và báo `MATCH` hoặc `MISMATCH`.
- Không ghi file log lý do cho cả 1,1 triệu đơn: tính lại một đơn chỉ mất vài mili giây.

**Báo cáo tóm tắt.** `check` ghi thêm `answers/summary.md`: thông tin lần chạy, bảng PASS/FAIL, số đơn theo tháng, theo merchant, theo connector và network (đọc từ DB), số đơn theo nhánh (từ generator), và danh sách đơn mẫu.

### 6.5 Công cụ

Python 3.12; quản lý môi trường bằng `uv`; thư viện numpy, psycopg 3, pydantic, PyYAML; test bằng pytest. Ghim phiên bản lúc viết plan.

## 7. Việc phải xác minh khi viết plan

| Mã | Việc | Cách |
|---|---|---|
| OQ-05-03 | Tên trường JSON thông tin thẻ trong `payment_method_data` | Đọc mã nguồn Hyperswitch tại commit `1592793` |
| OQ-05-04 | Định dạng chính xác của các loại ID | Như trên |
| G-01 | Migration v1 có áp được bằng `psql` thuần không, hay cần `diesel` CLI | Thử áp trên Postgres sạch |
| G-02 | Phiên bản Postgres phù hợp với migration | Xem `docker-compose` của Hyperswitch tại commit đã chốt |

## 8. Ngoài phạm vi

- Code nền tảng dữ liệu (`platform/`).
- Chạy Hyperswitch thật để sinh dữ liệu. Có thể dùng về sau để đối chiếu hình dạng dữ liệu, không thuộc thiết kế này.
- Thay đổi luật trong `05`.
