# Simulator lát 1 — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Dựng generator `simulator/` đủ cho lát 1 của pipeline: sinh `payment_intent` + `payment_attempt` của "thế giới bình thường" trong 12 tháng vào Postgres có schema Hyperswitch v1, tái lập được theo seed, có bước tự kiểm tra, và theo dõi được từng đơn: nhánh vòng đời, đơn mẫu, lệnh `trace`, báo cáo `summary.md` (spec §6.4).

**Architecture:** Mỗi đơn được quyết định trọn vòng đời lúc tạo (`behavior/lifecycle.py`), sinh ra chuỗi sự kiện insert/update có mốc thời gian nghiệp vụ. Sự kiện được đẩy vào hàng đợi ưu tiên theo thời gian (`ledger/`), rồi `engine.py` lấy ra đúng thứ tự và giao cho sink (`writers/postgres.py`). Số ngẫu nhiên của mỗi đơn lấy từ `(seed, giờ, thứ tự trong giờ)`, nên chạy một cửa sổ con cho ra đúng các đơn như khi chạy cả năm.

**Tech Stack:** Python 3.12, uv, numpy 2, psycopg 3, pydantic 2, PyYAML, pytest; Postgres 17.11 qua docker compose.

**Spec:** `docs/superpowers/specs/2026-10-09-data-generator-design.md` (luật nghiệp vụ ở `docs/05-fake-data-rules.md`).

## Global Constraints

- Python `>=3.12`; quản lý bằng `uv`; commit `simulator/uv.lock`.
- Postgres image `postgres:17.11`; cổng host `55432`; compose project `name: tohaku-psp` (máy này đã có một compose project tên `tohaku` ở thư mục khác, cổng 25432; không được đụng tới).
- Hyperswitch commit `1592793d526a62dc08e70f4480ea16eed1728301`, chỉ thư mục `migrations/` (schema v1). Tải về `.data/vendor/hyperswitch/`, **không commit**, không chép code Hyperswitch vào repo.
- Comment, docstring, tên biến/hàm bằng **tiếng Anh**. Tài liệu trong `docs/` và README bằng tiếng Việt.
- Không dữ liệu thẻ hay cá nhân thật: không sinh số thẻ đầy đủ, chỉ BIN giả 6 số + 4 số cuối; tên issuer, merchant hư cấu; không có tên chủ thẻ.
- Tiền ở minor unit: VND không phần lẻ, USD tính bằng cent.
- Thời gian nghiệp vụ theo giờ Việt Nam (UTC+7); cột `TIMESTAMP` trong OLTP lưu UTC không múi giờ.
- Cùng seed + cùng cấu hình + cùng cửa sổ chạy → dữ liệu giống hệt, kể cả ID.
- `simulator/` chỉ ghi vào Postgres OLTP và `.data/`; không import code nền tảng dữ liệu.
- Commit message **không** có dòng `Co-Authored-By` hay attribution AI (`CLAUDE.md`).
- Mọi lệnh chạy từ **thư mục gốc repo**, dạng `uv run --project simulator ...`.

## Review Focus

1. **Chạy backfill hai lần vào cùng DB** → phải từ chối ngay với thông báo rõ, exit code 2, không ghi dòng nào (trừ khi có `--truncate`). Test ở Task 13.
2. **Test tích hợp xóa nhầm dữ liệu thật** → test chỉ chạy trên DB có tên kết thúc bằng `_test` (biến `TOHAKU_TEST_OLTP_DSN`), fixture từ chối DB khác. Test ở Task 12.
3. **Trùng tên compose project với project `tohaku` khác trên máy** → `name: tohaku-psp`, kiểm bằng `docker compose config`. Bước kiểm ở Task 1.
4. **Chạy cửa sổ con (`--from/--to`)** → các đơn trong cửa sổ con phải giống hệt khi chạy cửa sổ lớn; cửa sổ nằm ngoài cấu hình hoặc rỗng phải bị từ chối. Test ở Task 11 và Task 13.
5. **Giờ Việt Nam so với UTC** → đơn lúc 00:30 ngày 1/10 giờ VN được lưu `2025-09-30 17:30` trong DB. Test ở Task 4 và Task 12.
6. **Ghi chú lý do làm lệch dữ liệu** → `notes` không được rút thêm số ngẫu nhiên; plan có và không có ghi chú phải giống hệt, và `trace` tính lại phải trùng với DB. Test ở Task 10 và Task 15.

## Ghi chú đã xác minh khi viết plan (spec §7)

| Mã | Kết quả |
|---|---|
| G-01 | 540 migration áp được bằng `psql` thuần lên Postgres 17. 20 migration có `metadata.toml` với `run_in_transaction = false` (tạo index `CONCURRENTLY`) phải chạy **ngoài** transaction; các migration khác chạy trong transaction (`psql -1`). |
| G-02 | `docker-compose.yml` của Hyperswitch dùng `postgres:latest`; ta ghim `postgres:17.11` (đã thử). |
| OQ-05-04 | ID mặc định: `<prefix>_` + 20 ký tự `[0-9a-zA-Z]` (`common_utils/src/consts.rs`: `ID_LENGTH = 20`, `ALPHABETS`). `attempt_id` = `payment_id` + `_` + số thứ tự (`id_type/payment.rs::get_attempt_id`). |
| OQ-05-03 | `payment_method_data` theo `AdditionalPaymentData::Card(AdditionalCardInfo)` → JSON `{"card": {...}}` với các trường `card_issuer`, `card_network`, `card_type`, `card_issuing_country`, `card_issuing_country_code`, `last4`, `card_isin`, `card_exp_month`, `card_exp_year` (`api_models/src/payments.rs`). Không điền `card_holder_name`. |
| Cột NOT NULL không có default | `payment_intent`: `payment_id, merchant_id, status, amount, created_at, modified_at`. `payment_attempt`: `payment_id, merchant_id, attempt_id, status, amount, confirm, created_at, modified_at`. Khóa chính: `(payment_id, merchant_id)` và `(attempt_id, merchant_id)`. |
| Kiểu enum Postgres | `status` (`"IntentStatus"`, `"AttemptStatus"`), `currency` (`"Currency"`), `authentication_type` (`"AuthenticationType"`), `capture_method` (`"CaptureMethod"`), `routing_approach` (`"RoutingApproach"`). `card_network`, `connector`, `payment_method`, `payment_method_type`, `retry_type` là `VARCHAR`. |
| **Phát hiện 1** | Enum `CardNetwork` của Hyperswitch **không có NAPAS**. Cột `card_network` là `VARCHAR` nên ghi `"Napas"` vẫn hợp lệ trong DB; ghi nhận để bổ sung vào `05`. |
| **Phát hiện 2** | Nhãn trạng thái trong DB là `integrity`, không phải `integrity_failure` như `05` §4.7 viết. Không ảnh hưởng lát 1. |
| Quyết định của plan | `unified_code`, `unified_message`, `error_details` để `NULL` ở lát 1: định dạng unified code chưa kiểm, sẽ điền cùng lúc với bảng `gateway_status_map` (lát 3–5). |

## Cấu trúc file

```
.gitignore                              (mới)  bỏ qua .data/, .venv/, cache
docker-compose.yml                      (mới)  service oltp
simulator/
  README.md                             (mới)  cách setup, chạy, test
  pyproject.toml, uv.lock               (mới)
  config/default.yaml                   (mới)  mọi tham số mặc định của 05 dùng ở lát 1
  scripts/fetch_hyperswitch_migrations.sh  (mới)  tải migration về .data/vendor
  scripts/apply_migrations.sh           (mới)  chạy trong container: áp migration vào một DB
  src/tohaku_sim/
    __init__.py                         __version__
    config.py                           pydantic models + load_config + config_hash
    rng.py                              Domain, rng_for, random_string, hyperswitch_id
    clock.py                            VN_TZ, vn_datetime, to_db_timestamp, hour_index, days
    world/merchants.py                  Merchant, build_merchants, onboarding_ramp
    world/connectors.py                 CONNECTORS, connector_transaction_id
    world/decline_codes.py              DeclineCode, CATALOG, codes_for
    world/cards.py                      Issuer, Bin, Card, CardWorld, build_card_world, new_card
    behavior/seasonality.py             hệ số mùa vụ
    behavior/amounts.py                 sample_amount
    behavior/arrivals.py                Arrival, merchant_lambdas, sample_hour
    behavior/approval.py                AttemptContext, approve_probability, amount_in_vnd
    behavior/decline.py                 pick_decline, pick_authentication_failure, declined_status
    behavior/routing.py                 chọn connector lần đầu / retry
    behavior/lifecycle.py               simulate_order → OrderPlan (ghi chú lý do tùy chọn)
    behavior/paths.py                   PATHS, classify: nhánh vòng đời của một đơn
    ledger/events.py                    Event
    ledger/queue.py                     EventQueue
    engine.py                           World, RunStats, run_backfill
    writers/postgres.py                 PostgresSink, build_statement, count_rows, truncate
    writers/answers.py                  write_answers, OrdersIndex
    trace.py                            find_order, resimulate, format_trace (lệnh trace)
    checks/report.py                    run_checks, format_report
    checks/summary.py                   build_summary → answers/summary.md
    cli.py                              tohaku-sim backfill | check | trace
  tests/
    conftest.py, helpers.py
    unit/test_*.py
    integration/conftest.py, integration/test_*.py
```

Thư mục `scenarios/`, `faults/` trong spec chưa tạo: lát 1 không dùng.

---

### Task 1: Hạ tầng — compose, migration, khung package

**Files:**
- Create: `.gitignore`, `docker-compose.yml`, `simulator/pyproject.toml`, `simulator/README.md`, `simulator/scripts/fetch_hyperswitch_migrations.sh`, `simulator/scripts/apply_migrations.sh`, `simulator/src/tohaku_sim/__init__.py`
- Test: `simulator/tests/unit/test_package.py`

**Interfaces:**
- Produces: package `tohaku_sim` với `__version__ = "0.1.0"`; service compose `oltp` có DB `oltp` và `oltp_test` mang đủ schema Hyperswitch v1.

- [ ] **Step 1: Tạo `.gitignore` ở gốc repo**

```gitignore
.data/
.venv/
__pycache__/
*.pyc
.pytest_cache/
```

- [ ] **Step 2: Tạo `simulator/pyproject.toml`**

```toml
[project]
name = "tohaku-sim"
version = "0.1.0"
description = "Simulator for the tohaku PSP data platform: plays the PSP and its acquirers and writes fake OLTP data."
requires-python = ">=3.12"
dependencies = [
    "numpy>=2.1,<3",
    "psycopg[binary]>=3.2,<4",
    "pydantic>=2.9,<3",
    "pyyaml>=6.0,<7",
]

[project.scripts]
tohaku-sim = "tohaku_sim.cli:main"

[dependency-groups]
dev = ["pytest>=8.3,<9"]

[build-system]
requires = ["hatchling>=1.25"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["src/tohaku_sim"]

[tool.pytest.ini_options]
testpaths = ["tests"]
markers = ["integration: needs Postgres with the Hyperswitch schema (TOHAKU_TEST_OLTP_DSN)"]
```

- [ ] **Step 3: Viết test smoke `simulator/tests/unit/test_package.py`**

```python
import tohaku_sim


def test_package_exposes_version():
    assert tohaku_sim.__version__ == "0.1.0"
```

- [ ] **Step 4: Chạy test, thấy lỗi**

Run: `uv run --project simulator pytest simulator/tests/unit/test_package.py -v`
Expected: FAIL, `ModuleNotFoundError: No module named 'tohaku_sim'` (hoặc lỗi build vì chưa có `src/tohaku_sim`).

- [ ] **Step 5: Tạo `simulator/src/tohaku_sim/__init__.py`**

```python
"""tohaku simulator: plays the PSP and its acquirers and writes fake data (docs/05)."""

__version__ = "0.1.0"
```

- [ ] **Step 6: Chạy lại test**

Run: `uv run --project simulator pytest simulator/tests/unit/test_package.py -v`
Expected: PASS. File `simulator/uv.lock` được tạo.

- [ ] **Step 7: Tạo `simulator/scripts/fetch_hyperswitch_migrations.sh`**

```bash
#!/usr/bin/env bash
# Download Hyperswitch v1 migrations at the pinned commit into .data/vendor (never committed).
set -euo pipefail

COMMIT=1592793d526a62dc08e70f4480ea16eed1728301
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DEST="$ROOT/.data/vendor/hyperswitch"

if [ -f "$DEST/COMMIT" ] && [ "$(cat "$DEST/COMMIT")" = "$COMMIT" ]; then
  echo "migrations already fetched at $COMMIT"
  exit 0
fi

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
git -C "$TMP" init -q
git -C "$TMP" remote add origin https://github.com/juspay/hyperswitch.git
git -C "$TMP" sparse-checkout set --no-cone /migrations/
git -C "$TMP" fetch -q --depth 1 origin "$COMMIT"
git -C "$TMP" checkout -q FETCH_HEAD

rm -rf "$DEST"
mkdir -p "$DEST"
mv "$TMP/migrations" "$DEST/migrations"
echo "$COMMIT" > "$DEST/COMMIT"
echo "fetched $(ls "$DEST/migrations" | wc -l) migrations at $COMMIT"
```

- [ ] **Step 8: Tạo `simulator/scripts/apply_migrations.sh`** (chạy **bên trong** container `oltp`)

```bash
#!/usr/bin/env bash
# Apply Hyperswitch v1 migrations to one database inside the oltp container.
# Usage: apply_migrations.sh [database]   (default: $POSTGRES_DB)
# Migrations with metadata.toml (run_in_transaction = false) run outside a transaction, as diesel does.
set -euo pipefail

DB="${1:-$POSTGRES_DB}"
if [ "$(psql -U "$POSTGRES_USER" -d postgres -Atc "select 1 from pg_database where datname = '$DB'")" != "1" ]; then
  createdb -U "$POSTGRES_USER" "$DB"
fi

PSQL=(psql -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$DB")
if [ "$("${PSQL[@]}" -Atc "select to_regclass('public.payment_intent') is not null")" = "t" ]; then
  echo "$DB: schema already applied, skipping"
  exit 0
fi

count=0
for dir in $(ls -d /hyperswitch-migrations/*/ | sort); do
  if [ -f "${dir}metadata.toml" ]; then
    "${PSQL[@]}" -f "${dir}up.sql" > /dev/null
  else
    "${PSQL[@]}" -1 -f "${dir}up.sql" > /dev/null
  fi
  count=$((count + 1))
done
echo "$DB: applied $count migrations"
```

Run: `chmod +x simulator/scripts/*.sh`

- [ ] **Step 9: Tạo `docker-compose.yml` ở gốc repo**

```yaml
# Local stack for tohaku. Services are added slice by slice (docs/decisions/006).
name: tohaku-psp

services:
  oltp:
    image: postgres:17.11
    environment:
      POSTGRES_USER: tohaku
      POSTGRES_PASSWORD: tohaku
      POSTGRES_DB: oltp
    ports:
      - "55432:5432"
    volumes:
      - oltp-data:/var/lib/postgresql/data
      - ./.data/vendor/hyperswitch/migrations:/hyperswitch-migrations:ro
      - ./simulator/scripts/apply_migrations.sh:/apply_migrations.sh:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U tohaku -d oltp"]
      interval: 2s
      timeout: 3s
      retries: 30

volumes:
  oltp-data:
```

- [ ] **Step 10: Kiểm compose không đụng project `tohaku` khác**

Run: `docker compose config | head -3`
Expected: dòng đầu là `name: tohaku-psp`.

- [ ] **Step 11: Tải migration, dựng DB, áp schema cho cả `oltp` và `oltp_test`**

```bash
simulator/scripts/fetch_hyperswitch_migrations.sh
docker compose up -d --wait oltp
docker compose exec oltp bash /apply_migrations.sh oltp
docker compose exec oltp bash /apply_migrations.sh oltp_test
docker compose exec oltp psql -U tohaku -d oltp_test -Atc "select count(*) from information_schema.columns where table_name in ('payment_intent','payment_attempt')"
```

Expected: `fetched 540 migrations at 1592793…`; `oltp: applied 540 migrations`; `oltp_test: applied 540 migrations`; dòng cuối là `179` (82 cột intent + 97 cột attempt). Nếu áp lỗi giữa chừng: `docker compose down -v` rồi chạy lại.

- [ ] **Step 12: Viết `simulator/README.md`**

````markdown
# simulator — generator dữ liệu giả

Đóng vai **PSP và các acquirer** (hệ thống bên ngoài). Chỉ ghi vào Postgres OLTP và `.data/`. Luật sinh dữ liệu: `docs/05-fake-data-rules.md`. Thiết kế: `docs/superpowers/specs/2026-10-09-data-generator-design.md`.

## Setup (một lần)

```bash
simulator/scripts/fetch_hyperswitch_migrations.sh      # tải migration Hyperswitch v1 về .data/vendor
docker compose up -d --wait oltp
docker compose exec oltp bash /apply_migrations.sh oltp
docker compose exec oltp bash /apply_migrations.sh oltp_test
uv sync --project simulator
```

| Biến | Giá trị |
|---|---|
| `TOHAKU_OLTP_DSN` | `postgresql://tohaku:tohaku@localhost:55432/oltp` (dữ liệu thật của POC) |
| `TOHAKU_TEST_OLTP_DSN` | `postgresql://tohaku:tohaku@localhost:55432/oltp_test` (chỉ dùng cho test; test xóa sạch DB này) |

## Test

```bash
uv run --project simulator pytest simulator/tests -v
```

Test tích hợp tự bỏ qua nếu chưa đặt `TOHAKU_TEST_OLTP_DSN`.
````

- [ ] **Step 13: Commit**

```bash
git add .gitignore docker-compose.yml simulator/pyproject.toml simulator/uv.lock simulator/README.md simulator/scripts simulator/src/tohaku_sim/__init__.py simulator/tests/unit/test_package.py
git commit -m "feat(simulator): khung package, compose Postgres và script áp schema Hyperswitch v1"
```

---

### Task 2: Cấu hình

**Files:**
- Create: `simulator/config/default.yaml`, `simulator/src/tohaku_sim/config.py`, `simulator/tests/conftest.py`, `simulator/tests/__init__.py` (rỗng), `simulator/tests/unit/__init__.py` (rỗng)
- Test: `simulator/tests/unit/test_config.py`

**Interfaces:**
- Produces: `load_config(path: Path = DEFAULT_CONFIG_PATH) -> SimConfig`; `SimConfig.config_hash() -> str`; các kiểu `Connector`, `Network`, `Currency`, `Industry`, `Segment`, `DeclineGroup`; các model con `MerchantCfg, SeasonalityCfg, CardsCfg, AmountCfg, ApprovalCfg, DeclinesCfg, LifecycleCfg, TimingsCfg, ChecksCfg`. Fixture pytest `cfg` (session) và hằng `SEED = 42` trong `tests/conftest.py`.

- [ ] **Step 1: Tạo `simulator/tests/__init__.py` và `simulator/tests/unit/__init__.py` (đều rỗng, để test import được `tests.conftest`, `tests.helpers`), rồi tạo `simulator/tests/conftest.py`**

```python
import pytest

from tohaku_sim.config import SimConfig, load_config

SEED = 42


@pytest.fixture(scope="session")
def cfg() -> SimConfig:
    return load_config()
```

- [ ] **Step 2: Viết test `simulator/tests/unit/test_config.py`**

```python
import pytest
import yaml
from pydantic import ValidationError

from tohaku_sim.config import DEFAULT_CONFIG_PATH, SimConfig, load_config


def _raw() -> dict:
    with open(DEFAULT_CONFIG_PATH, encoding="utf-8") as f:
        return yaml.safe_load(f)


def test_default_config_matches_docs_05(cfg):
    assert cfg.window_start.isoformat() == "2025-10-01"
    assert cfg.window_end_exclusive.isoformat() == "2026-10-01"
    assert cfg.daily_orders == 3000
    assert len(cfg.merchants) == 30
    assert sum(len(m.connectors) == 3 for m in cfg.merchants) == 20
    assert sum(m.usd_share > 0 for m in cfg.merchants) == 5
    assert sorted(str(m.onboarded_on) for m in cfg.merchants if m.onboarded_on) == [
        "2025-12-01", "2026-02-01", "2026-04-01", "2026-06-01",
    ]
    assert len(cfg.seasonality.hour_factors) == 24


def test_config_hash_is_stable_and_sensitive(cfg):
    assert cfg.config_hash() == load_config().config_hash()
    raw = _raw()
    raw["daily_orders"] = 3001
    assert SimConfig.model_validate(raw).config_hash() != cfg.config_hash()


def test_rejects_connector_weights_not_summing_to_one():
    raw = _raw()
    raw["merchants"][0]["connectors"] = {"kestrel": 0.5, "heron": 0.4}
    with pytest.raises(ValidationError, match="sum to 1"):
        SimConfig.model_validate(raw)


def test_rejects_duplicate_merchant_ids():
    raw = _raw()
    raw["merchants"][1]["merchant_id"] = raw["merchants"][0]["merchant_id"]
    with pytest.raises(ValidationError, match="duplicate merchant_id"):
        SimConfig.model_validate(raw)


def test_rejects_unknown_keys():
    raw = _raw()
    raw["daily_order"] = 1
    with pytest.raises(ValidationError):
        SimConfig.model_validate(raw)


def test_rejects_napas_as_international():
    raw = _raw()
    raw["cards"]["international_networks"] = {"visa": 0.5, "napas": 0.5}
    with pytest.raises(ValidationError, match="always domestic"):
        SimConfig.model_validate(raw)
```

- [ ] **Step 3: Chạy test, thấy lỗi**

Run: `uv run --project simulator pytest simulator/tests/unit/test_config.py -v`
Expected: FAIL, `ModuleNotFoundError: No module named 'tohaku_sim.config'`.

- [ ] **Step 4: Tạo `simulator/config/default.yaml`**

```yaml
# Default parameters of the simulator. Values come from docs/05-fake-data-rules.md;
# the section of 05 is noted on each block. Slice 1 uses only what is listed here.

window_start: 2025-10-01            # §2, Vietnam time
window_end_exclusive: 2026-10-01    # §2
daily_orders: 3000                  # §2, before seasonality
segment_shares: {large: 0.50, medium: 0.35, small: 0.15}   # §3.1
rank_ratio: 3.0                     # §3.1: first merchant of a segment ≈ 3x the last
onboarding_ramp_days: 60            # §3.1

# §3.1, §3.2. 20 merchants with 3 connectors, 10 with 2. Overall first-attempt share ≈ 45/35/20.
merchants:
  - {merchant_id: merchant_1720000001, segment: large,  rank: 1,  industry: ecommerce,     mcc: "5399", connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000002, segment: large,  rank: 2,  industry: food_delivery, mcc: "5814", connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000003, segment: large,  rank: 3,  industry: ecommerce,     mcc: "5399", usd_share: 0.15, connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000004, segment: medium, rank: 1,  industry: airline,       mcc: "4511", usd_share: 0.50, connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000005, segment: medium, rank: 2,  industry: hotel,         mcc: "7011", usd_share: 0.45, connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000006, segment: medium, rank: 3,  industry: travel,        mcc: "4722", usd_share: 0.45, connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000007, segment: medium, rank: 4,  industry: digital_goods, mcc: "5816", usd_share: 0.40, connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000008, segment: medium, rank: 5,  industry: fashion,       mcc: "5651", connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000009, segment: medium, rank: 6,  industry: electronics,   mcc: "5732", connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000010, segment: medium, rank: 7,  industry: ride_hailing,  mcc: "4121", connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000011, segment: medium, rank: 8,  industry: education,     mcc: "8299", connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000012, segment: medium, rank: 9,  industry: utilities,     mcc: "4900", connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000013, segment: medium, rank: 10, industry: fashion,       mcc: "5691", connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000014, segment: small,  rank: 1,  industry: books,         mcc: "5942", connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000015, segment: small,  rank: 2,  industry: electronics,   mcc: "5732", connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000016, segment: small,  rank: 3,  industry: fashion,       mcc: "5651", connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000017, segment: small,  rank: 4,  industry: food_delivery, mcc: "5814", connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000018, segment: small,  rank: 5,  industry: education,     mcc: "8299", connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000019, segment: small,  rank: 6,  industry: digital_goods, mcc: "5816", connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000020, segment: small,  rank: 7,  industry: utilities,     mcc: "4900", connectors: {kestrel: 0.44, heron: 0.34, ibis: 0.22}}
  - {merchant_id: merchant_1720000021, segment: small,  rank: 8,  industry: books,         mcc: "5942", onboarded_on: 2025-12-01, connectors: {kestrel: 0.55, heron: 0.45}}
  - {merchant_id: merchant_1720000022, segment: small,  rank: 9,  industry: fashion,       mcc: "5691", onboarded_on: 2026-02-01, connectors: {kestrel: 0.55, heron: 0.45}}
  - {merchant_id: merchant_1720000023, segment: small,  rank: 10, industry: ecommerce,     mcc: "5399", onboarded_on: 2026-04-01, connectors: {kestrel: 0.55, heron: 0.45}}
  - {merchant_id: merchant_1720000024, segment: small,  rank: 11, industry: food_delivery, mcc: "5814", onboarded_on: 2026-06-01, connectors: {kestrel: 0.55, heron: 0.45}}
  - {merchant_id: merchant_1720000025, segment: small,  rank: 12, industry: electronics,   mcc: "5732", connectors: {kestrel: 0.55, heron: 0.45}}
  - {merchant_id: merchant_1720000026, segment: small,  rank: 13, industry: education,     mcc: "8299", connectors: {kestrel: 0.55, heron: 0.45}}
  - {merchant_id: merchant_1720000027, segment: small,  rank: 14, industry: utilities,     mcc: "4900", connectors: {kestrel: 0.55, heron: 0.45}}
  - {merchant_id: merchant_1720000028, segment: small,  rank: 15, industry: ride_hailing,  mcc: "4121", connectors: {kestrel: 0.55, heron: 0.45}}
  - {merchant_id: merchant_1720000029, segment: small,  rank: 16, industry: books,         mcc: "5942", connectors: {kestrel: 0.55, heron: 0.45}}
  - {merchant_id: merchant_1720000030, segment: small,  rank: 17, industry: digital_goods, mcc: "5816", connectors: {kestrel: 0.55, heron: 0.45}}

seasonality:                        # §4.1
  hour_factors: [0.2, 0.2, 0.2, 0.2, 0.2, 0.2, 0.8, 0.8, 0.8, 0.8, 0.8, 1.6, 1.6, 1.6, 1.0, 1.0, 1.0, 1.0, 1.0, 1.8, 1.8, 1.8, 1.8, 0.8]
  weekday_factors: [0.95, 0.95, 0.95, 0.95, 1.0, 1.15, 1.15]   # Monday first
  payday_factor: 1.15
  payday_from_day: 25
  payday_to_day: 5
  special_days: {2025-10-10: 1.8, 2025-11-11: 3.0, 2025-11-28: 1.8, 2025-12-12: 3.0, 2026-09-09: 1.8}
  tet_day: 2026-02-17
  tet_pre_factor: 1.3
  tet_low_factor: 0.4
  tet_post_factor: 1.1
  industry_boosts:
    - {industries: [travel, hotel], months: [6, 7, 8], factor: 1.5}
    - {industries: [education], months: [8, 9], factor: 1.4}
  monthly_growth: 0.01
  noise: 0.10

cards:                              # §3.4: overall Visa 45, MC 30, NAPAS 15, JCB 10; 80% domestic
  international_share: {VND: 0.15, USD: 0.60}
  domestic_networks: {visa: 0.4375, mastercard: 0.30, jcb: 0.075, napas: 0.1875}
  international_networks: {visa: 0.50, mastercard: 0.30, jcb: 0.20}
  credit_share_domestic: 0.55
  credit_share_international: 0.80

amounts:                            # §4.2: log-normal; median in VND / USD
  food_delivery: {median_vnd: 120000,  median_usd: 10,  sigma: 0.35}
  ride_hailing:  {median_vnd: 120000,  median_usd: 10,  sigma: 0.35}
  fashion:       {median_vnd: 350000,  median_usd: 30,  sigma: 0.6}
  books:         {median_vnd: 350000,  median_usd: 30,  sigma: 0.6}
  utilities:     {median_vnd: 350000,  median_usd: 30,  sigma: 0.6}
  ecommerce:     {median_vnd: 450000,  median_usd: 60,  sigma: 0.9}
  education:     {median_vnd: 600000,  median_usd: 45,  sigma: 0.9}
  digital_goods: {median_vnd: 600000,  median_usd: 45,  sigma: 0.9}
  electronics:   {median_vnd: 3500000, median_usd: 150, sigma: 0.6}
  hotel:         {median_vnd: 2500000, median_usd: 180, sigma: 0.9}
  travel:        {median_vnd: 2500000, median_usd: 150, sigma: 0.9}
  airline:       {median_vnd: 4000000, median_usd: 180, sigma: 0.6}

approval:                           # §4.4
  base: {kestrel: 0.88, heron: 0.86, ibis: 0.82}
  network_adj: {napas: 0.03, visa: 0.0, mastercard: -0.01, jcb: -0.03}
  international_adj: -0.10
  large_amount_threshold_vnd: 10000000
  large_amount_adj: -0.05
  usd_to_vnd: 26000                 # only to compare USD amounts with the VND threshold
  night_hours: [0, 1, 2, 3, 4, 5]
  night_adj: -0.03
  affinity_adj: 0.04
  hard_retry_multiplier: 0.2
  min_p: 0.05
  max_p: 0.98

declines:                           # §4.5; "authentication" comes from 3DS, not from this draw
  group_weights: {customer_card: 0.35, issuer: 0.32, fraud_suspect: 0.08, technical: 0.05, unmapped: 0.005}
  issuer_soft_share: 0.6
  authorization_failed_share: 0.15

lifecycle:                          # §4.3, §4.6, §4.8
  three_ds_rate: {napas: 1.0, domestic: 0.70, international: 0.50}
  three_ds_drop_rate: 0.08
  three_ds_fail_share: 0.60
  manual_capture_share: {travel: 0.45, hotel: 0.45, airline: 0.45}   # overall ≈ 12% (manual 10% + manual_multiple 2%)
  manual_capture_share_default: 0.06
  manual_outcomes: {capture: 0.86, void: 0.08, capture_failed: 0.02, zombie: 0.04}   # zombie: never captured nor voided
  auto_retry_share: 0.60
  max_auto_retries: 2
  manual_retry_share: 0.25
  manual_retry_new_card_share: 0.30
  manual_retry_same_connector_share: 0.50
  max_attempts: 3
  volume_routing_share: 0.20
  hanging_rate: 0.002
  hanging_resolved_share: 0.70

timings_s:                          # §4.6, §4.8: [min, max] seconds, uniform
  connector_response: [1, 5]
  three_ds_start: [1, 3]
  otp: [20, 90]
  three_ds_fail: [30, 300]
  to_authorizing: [0.2, 1.0]
  auto_retry_gap: [1, 3]
  manual_retry_gap: [60, 600]
  give_up: [300, 1800]
  manual_capture: [7200, 432000]
  void: [3600, 172800]
  capture_settle: [1, 5]
  hanging_resolve: [86400, 259200]

checks:                             # §15
  orders_rel_tolerance: 0.05
  share_tolerance: 0.02
  approve_tolerance: 0.01
  network_shares: {visa: 0.45, mastercard: 0.30, napas: 0.15, jcb: 0.10}
  currency_shares: {VND: 0.90, USD: 0.10}
  connector_first_shares: {kestrel: 0.45, heron: 0.35, ibis: 0.20}
```

- [ ] **Step 5: Tạo `simulator/src/tohaku_sim/config.py`**

```python
"""Load and validate the simulator configuration.

Every default lives in config/default.yaml and comes from docs/05-fake-data-rules.md.
"""
from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

Connector = Literal["kestrel", "heron", "ibis"]
Network = Literal["visa", "mastercard", "jcb", "napas"]
Currency = Literal["VND", "USD"]
Segment = Literal["large", "medium", "small"]
Industry = Literal[
    "ecommerce", "fashion", "electronics", "food_delivery", "ride_hailing", "travel",
    "hotel", "airline", "digital_goods", "education", "utilities", "books",
]
DeclineGroup = Literal["customer_card", "issuer", "fraud_suspect", "technical", "unmapped"]
Range = tuple[float, float]

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "config" / "default.yaml"


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


def _check_distribution(name: str, weights: dict) -> None:
    if any(w < 0 for w in weights.values()) or abs(sum(weights.values()) - 1.0) > 1e-6:
        raise ValueError(f"{name} must be non-negative and sum to 1, got {weights}")


class MerchantCfg(_Model):
    merchant_id: str
    segment: Segment
    rank: int = Field(ge=1)
    industry: Industry
    mcc: str
    usd_share: float = Field(default=0.0, ge=0.0, le=1.0)
    onboarded_on: date | None = None
    connectors: dict[Connector, float]

    @model_validator(mode="after")
    def _check(self) -> MerchantCfg:
        if not 2 <= len(self.connectors) <= 3:
            raise ValueError(f"{self.merchant_id}: needs 2 or 3 connectors")
        _check_distribution(f"{self.merchant_id}.connectors", self.connectors)
        return self


class IndustryBoost(_Model):
    industries: list[Industry]
    months: list[int]
    factor: float = Field(gt=0)


class SeasonalityCfg(_Model):
    hour_factors: list[float] = Field(min_length=24, max_length=24)
    weekday_factors: list[float] = Field(min_length=7, max_length=7)
    payday_factor: float
    payday_from_day: int = Field(ge=1, le=31)
    payday_to_day: int = Field(ge=1, le=31)
    special_days: dict[date, float]
    tet_day: date
    tet_pre_factor: float
    tet_low_factor: float
    tet_post_factor: float
    industry_boosts: list[IndustryBoost]
    monthly_growth: float
    noise: float = Field(ge=0.0, lt=1.0)


class CardsCfg(_Model):
    international_share: dict[Currency, float]
    domestic_networks: dict[Network, float]
    international_networks: dict[Network, float]
    credit_share_domestic: float = Field(ge=0.0, le=1.0)
    credit_share_international: float = Field(ge=0.0, le=1.0)

    @model_validator(mode="after")
    def _check(self) -> CardsCfg:
        _check_distribution("domestic_networks", self.domestic_networks)
        _check_distribution("international_networks", self.international_networks)
        if "napas" in self.international_networks:
            raise ValueError("NAPAS cards are always domestic (docs/05 §3.4)")
        return self


class AmountCfg(_Model):
    median_vnd: int = Field(gt=0)
    median_usd: float = Field(gt=0)
    sigma: float = Field(gt=0)


class ApprovalCfg(_Model):
    base: dict[Connector, float]
    network_adj: dict[Network, float]
    international_adj: float
    large_amount_threshold_vnd: int
    large_amount_adj: float
    usd_to_vnd: int
    night_hours: list[int]
    night_adj: float
    affinity_adj: float
    hard_retry_multiplier: float
    min_p: float
    max_p: float


class DeclinesCfg(_Model):
    group_weights: dict[DeclineGroup, float]
    issuer_soft_share: float
    authorization_failed_share: float


class LifecycleCfg(_Model):
    three_ds_rate: dict[Literal["napas", "domestic", "international"], float]
    three_ds_drop_rate: float
    three_ds_fail_share: float
    manual_capture_share: dict[Industry, float]
    manual_capture_share_default: float
    manual_outcomes: dict[Literal["capture", "void", "capture_failed", "zombie"], float]
    auto_retry_share: float
    max_auto_retries: int
    manual_retry_share: float
    manual_retry_new_card_share: float
    manual_retry_same_connector_share: float
    max_attempts: int = Field(ge=1)
    volume_routing_share: float
    hanging_rate: float
    hanging_resolved_share: float

    @model_validator(mode="after")
    def _check(self) -> LifecycleCfg:
        _check_distribution("manual_outcomes", self.manual_outcomes)
        return self


class TimingsCfg(_Model):
    connector_response: Range
    three_ds_start: Range
    otp: Range
    three_ds_fail: Range
    to_authorizing: Range
    auto_retry_gap: Range
    manual_retry_gap: Range
    give_up: Range
    manual_capture: Range
    void: Range
    capture_settle: Range
    hanging_resolve: Range


class ChecksCfg(_Model):
    orders_rel_tolerance: float
    share_tolerance: float
    approve_tolerance: float
    network_shares: dict[Network, float]
    currency_shares: dict[Currency, float]
    connector_first_shares: dict[Connector, float]


class SimConfig(_Model):
    window_start: date
    window_end_exclusive: date
    daily_orders: float = Field(gt=0)
    segment_shares: dict[Segment, float]
    rank_ratio: float = Field(ge=1.0)
    onboarding_ramp_days: int = Field(ge=1)
    merchants: list[MerchantCfg]
    seasonality: SeasonalityCfg
    cards: CardsCfg
    amounts: dict[Industry, AmountCfg]
    approval: ApprovalCfg
    declines: DeclinesCfg
    lifecycle: LifecycleCfg
    timings_s: TimingsCfg
    checks: ChecksCfg

    @model_validator(mode="after")
    def _check(self) -> SimConfig:
        if self.window_start >= self.window_end_exclusive:
            raise ValueError("window_start must be before window_end_exclusive")
        _check_distribution("segment_shares", self.segment_shares)
        ids = [m.merchant_id for m in self.merchants]
        if len(set(ids)) != len(ids):
            raise ValueError("duplicate merchant_id in merchants")
        missing = {m.industry for m in self.merchants} - set(self.amounts)
        if missing:
            raise ValueError(f"no amount config for industries {sorted(missing)}")
        for segment in self.segment_shares:
            ranks = sorted(m.rank for m in self.merchants if m.segment == segment)
            if ranks != list(range(1, len(ranks) + 1)):
                raise ValueError(f"ranks of segment {segment} must be 1..n, got {ranks}")
        return self

    def config_hash(self) -> str:
        canonical = json.dumps(self.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def load_config(path: Path = DEFAULT_CONFIG_PATH) -> SimConfig:
    with open(path, encoding="utf-8") as f:
        return SimConfig.model_validate(yaml.safe_load(f))
```

- [ ] **Step 6: Chạy test**

Run: `uv run --project simulator pytest simulator/tests/unit/test_config.py -v`
Expected: 6 passed.

- [ ] **Step 7: Commit**

```bash
git add simulator/config simulator/src/tohaku_sim/config.py simulator/tests/conftest.py simulator/tests/unit/test_config.py
git commit -m "feat(simulator): cấu hình mặc định theo 05 và kiểm tra cấu hình"
```

---

### Task 3: Bộ sinh số ngẫu nhiên và ID

**Files:**
- Create: `simulator/src/tohaku_sim/rng.py`
- Test: `simulator/tests/unit/test_rng.py`

**Interfaces:**
- Produces: `class Domain(IntEnum): WORLD=1, ARRIVALS=2, ORDER=3`; `rng_for(seed: int, domain: Domain, *index: int) -> np.random.Generator`; `random_string(rng, length: int, alphabet: str = ALPHANUMERIC) -> str`; `hyperswitch_id(rng, prefix: str) -> str`; hằng `ALPHANUMERIC`, `UPPER_ALNUM`.

- [ ] **Step 1: Viết test `simulator/tests/unit/test_rng.py`**

```python
import re

from tohaku_sim.rng import UPPER_ALNUM, Domain, hyperswitch_id, random_string, rng_for


def test_same_key_gives_same_stream():
    a = rng_for(42, Domain.ORDER, 10, 3).random(5)
    b = rng_for(42, Domain.ORDER, 10, 3).random(5)
    assert list(a) == list(b)


def test_different_keys_give_different_streams():
    base = list(rng_for(42, Domain.ORDER, 10, 3).random(3))
    assert base != list(rng_for(42, Domain.ORDER, 10, 4).random(3))
    assert base != list(rng_for(42, Domain.ARRIVALS, 10, 3).random(3))
    assert base != list(rng_for(43, Domain.ORDER, 10, 3).random(3))


def test_hyperswitch_id_format():
    rng = rng_for(42, Domain.WORLD, 0)
    assert re.fullmatch(r"pay_[0-9A-Za-z]{20}", hyperswitch_id(rng, "pay"))


def test_random_string_respects_alphabet():
    s = random_string(rng_for(1, Domain.WORLD, 0), 200, UPPER_ALNUM)
    assert len(s) == 200 and set(s) <= set(UPPER_ALNUM)
```

- [ ] **Step 2: Chạy test, thấy lỗi**

Run: `uv run --project simulator pytest simulator/tests/unit/test_rng.py -v`
Expected: FAIL, `ModuleNotFoundError: No module named 'tohaku_sim.rng'`.

- [ ] **Step 3: Tạo `simulator/src/tohaku_sim/rng.py`**

```python
"""Deterministic random streams keyed by (seed, domain, *index).

Each entity draws from its own stream, so turning one rule on or off only changes
the entities that rule touches, and a sub-window reproduces the same orders.
"""
from __future__ import annotations

from enum import IntEnum

import numpy as np

ALPHANUMERIC = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
UPPER_ALNUM = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"


class Domain(IntEnum):
    WORLD = 1
    ARRIVALS = 2
    ORDER = 3


def rng_for(seed: int, domain: Domain, *index: int) -> np.random.Generator:
    return np.random.Generator(np.random.PCG64(np.random.SeedSequence([seed, int(domain), *index])))


def random_string(rng: np.random.Generator, length: int, alphabet: str = ALPHANUMERIC) -> str:
    return "".join(alphabet[i] for i in rng.integers(0, len(alphabet), size=length))


def hyperswitch_id(rng: np.random.Generator, prefix: str) -> str:
    """Hyperswitch v1 default id: '<prefix>_' + 20 chars of [0-9a-zA-Z] (common_utils consts.rs)."""
    return f"{prefix}_{random_string(rng, 20)}"
```

- [ ] **Step 4: Chạy test**

Run: `uv run --project simulator pytest simulator/tests/unit/test_rng.py -v`
Expected: 4 passed.

- [ ] **Step 5: Commit**

```bash
git add simulator/src/tohaku_sim/rng.py simulator/tests/unit/test_rng.py
git commit -m "feat(simulator): bộ sinh số ngẫu nhiên theo thực thể và ID kiểu Hyperswitch"
```

---

### Task 4: Đồng hồ và hệ số mùa vụ

**Files:**
- Create: `simulator/src/tohaku_sim/clock.py`, `simulator/src/tohaku_sim/behavior/__init__.py` (rỗng), `simulator/src/tohaku_sim/behavior/seasonality.py`
- Test: `simulator/tests/unit/test_clock.py`, `simulator/tests/unit/test_seasonality.py`

**Interfaces:**
- Produces: `VN_TZ`; `vn_datetime(d: date, hour: int = 0) -> datetime` (aware, UTC+7); `to_db_timestamp(dt: datetime) -> datetime` (naive UTC; lỗi nếu `dt` naive); `hour_index(window_start: date, hour_start: datetime) -> int`; `days(start: date, end_exclusive: date) -> Iterator[date]`. `normalized_hour_factors(raw: list[float]) -> list[float]`; `day_factor(cfg: SeasonalityCfg, d: date) -> float`; `industry_factor(cfg: SeasonalityCfg, industry: str, d: date) -> float`; `growth_factor(cfg: SeasonalityCfg, window_start: date, d: date) -> float`.

- [ ] **Step 1: Viết test `simulator/tests/unit/test_clock.py`**

```python
from datetime import date, datetime, timedelta

import pytest

from tohaku_sim.clock import days, hour_index, to_db_timestamp, vn_datetime


def test_vn_time_is_stored_as_naive_utc():
    after_midnight_vn = vn_datetime(date(2025, 10, 1), 0) + timedelta(minutes=30)
    assert to_db_timestamp(after_midnight_vn) == datetime(2025, 9, 30, 17, 30)


def test_naive_datetime_is_rejected():
    with pytest.raises(ValueError, match="timezone-aware"):
        to_db_timestamp(datetime(2025, 10, 1))


def test_hour_index_counts_from_window_start():
    assert hour_index(date(2025, 10, 1), vn_datetime(date(2025, 10, 1), 0)) == 0
    assert hour_index(date(2025, 10, 1), vn_datetime(date(2025, 10, 2), 1)) == 25


def test_days_excludes_end():
    assert list(days(date(2025, 10, 30), date(2025, 11, 2))) == [
        date(2025, 10, 30), date(2025, 10, 31), date(2025, 11, 1),
    ]
```

- [ ] **Step 2: Viết test `simulator/tests/unit/test_seasonality.py`**

```python
from datetime import date

import pytest

from tohaku_sim.behavior.seasonality import (
    day_factor,
    growth_factor,
    industry_factor,
    normalized_hour_factors,
)


def test_hour_factors_average_to_one(cfg):
    hf = normalized_hour_factors(cfg.seasonality.hour_factors)
    assert sum(hf) / 24 == pytest.approx(1.0)
    assert hf[19] > hf[11] > hf[14] > hf[3]


@pytest.mark.parametrize(
    ("day", "expected"),
    [
        (date(2025, 10, 13), 0.95),          # Monday, plain day
        (date(2025, 10, 18), 1.15),          # Saturday
        (date(2025, 10, 27), 0.95 * 1.15),   # Monday in the payday window
        (date(2025, 11, 11), 0.95 * 3.0),    # Tuesday, big sale
        (date(2026, 2, 12), 0.95 * 1.3),     # Thursday, week before Tet
        (date(2026, 2, 17), 0.95 * 0.4),     # Tuesday, first day of Tet
        (date(2026, 2, 24), 0.95 * 1.1),     # Tuesday, two weeks after Tet
        (date(2026, 3, 7), 1.15),            # Saturday, after the post-Tet window
    ],
)
def test_day_factor(cfg, day, expected):
    assert day_factor(cfg.seasonality, day) == pytest.approx(expected)


def test_industry_factor(cfg):
    assert industry_factor(cfg.seasonality, "travel", date(2026, 7, 1)) == pytest.approx(1.5)
    assert industry_factor(cfg.seasonality, "education", date(2026, 9, 1)) == pytest.approx(1.4)
    assert industry_factor(cfg.seasonality, "fashion", date(2026, 7, 1)) == pytest.approx(1.0)


def test_growth_factor(cfg):
    start = cfg.window_start
    assert growth_factor(cfg.seasonality, start, start) == pytest.approx(1.0)
    assert growth_factor(cfg.seasonality, start, date(2026, 10, 1)) == pytest.approx(1.01 ** (365 / 30.4375))
```

- [ ] **Step 3: Chạy test, thấy lỗi**

Run: `uv run --project simulator pytest simulator/tests/unit/test_clock.py simulator/tests/unit/test_seasonality.py -v`
Expected: FAIL, `ModuleNotFoundError` cho `tohaku_sim.clock` và `tohaku_sim.behavior`.

- [ ] **Step 4: Tạo `simulator/src/tohaku_sim/clock.py`**

```python
"""Simulated time helpers.

Business rules use Vietnam time (docs/05 §2); the OLTP stores naive UTC timestamps (docs/04 §5.0).
"""
from __future__ import annotations

from collections.abc import Iterator
from datetime import date, datetime, timedelta, timezone

VN_TZ = timezone(timedelta(hours=7), name="Asia/Ho_Chi_Minh")


def vn_datetime(d: date, hour: int = 0) -> datetime:
    return datetime(d.year, d.month, d.day, hour, tzinfo=VN_TZ)


def to_db_timestamp(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        raise ValueError("business times must be timezone-aware")
    return dt.astimezone(timezone.utc).replace(tzinfo=None)


def hour_index(window_start: date, hour_start: datetime) -> int:
    return int((hour_start - vn_datetime(window_start)).total_seconds() // 3600)


def days(start: date, end_exclusive: date) -> Iterator[date]:
    d = start
    while d < end_exclusive:
        yield d
        d += timedelta(days=1)
```

- [ ] **Step 5: Tạo `simulator/src/tohaku_sim/behavior/__init__.py` (rỗng) và `simulator/src/tohaku_sim/behavior/seasonality.py`**

```python
"""Order-volume multipliers by hour, day and industry (docs/05 §4.1)."""
from __future__ import annotations

from datetime import date

from tohaku_sim.config import SeasonalityCfg

TET_PRE = range(-7, -2)    # the week before Tet, up to 3 days before
TET_LOW = range(-2, 4)     # 2 days before Tet to the 4th day of Tet
TET_POST = range(4, 18)    # the two weeks after the 4th day
DAYS_PER_MONTH = 30.4375


def normalized_hour_factors(raw: list[float]) -> list[float]:
    mean = sum(raw) / len(raw)
    return [f / mean for f in raw]


def day_factor(cfg: SeasonalityCfg, d: date) -> float:
    factor = cfg.weekday_factors[d.weekday()]
    if d.day >= cfg.payday_from_day or d.day <= cfg.payday_to_day:
        factor *= cfg.payday_factor
    factor *= cfg.special_days.get(d, 1.0)
    offset = (d - cfg.tet_day).days
    if offset in TET_PRE:
        factor *= cfg.tet_pre_factor
    elif offset in TET_LOW:
        factor *= cfg.tet_low_factor
    elif offset in TET_POST:
        factor *= cfg.tet_post_factor
    return factor


def industry_factor(cfg: SeasonalityCfg, industry: str, d: date) -> float:
    factor = 1.0
    for boost in cfg.industry_boosts:
        if industry in boost.industries and d.month in boost.months:
            factor *= boost.factor
    return factor


def growth_factor(cfg: SeasonalityCfg, window_start: date, d: date) -> float:
    return (1.0 + cfg.monthly_growth) ** ((d - window_start).days / DAYS_PER_MONTH)
```

- [ ] **Step 6: Chạy test**

Run: `uv run --project simulator pytest simulator/tests/unit/test_clock.py simulator/tests/unit/test_seasonality.py -v`
Expected: 15 passed.

- [ ] **Step 7: Commit**

```bash
git add simulator/src/tohaku_sim/clock.py simulator/src/tohaku_sim/behavior simulator/tests/unit/test_clock.py simulator/tests/unit/test_seasonality.py
git commit -m "feat(simulator): đồng hồ giờ VN/UTC và hệ số mùa vụ"
```

---

### Task 5: Merchant và connector

**Files:**
- Create: `simulator/src/tohaku_sim/world/__init__.py` (rỗng), `simulator/src/tohaku_sim/world/merchants.py`, `simulator/src/tohaku_sim/world/connectors.py`
- Modify: `simulator/tests/conftest.py` (thêm fixture `merchants`)
- Test: `simulator/tests/unit/test_merchants.py`

**Interfaces:**
- Consumes: `SimConfig` (Task 2), `rng_for`, `hyperswitch_id`, `random_string`, `UPPER_ALNUM` (Task 3).
- Produces: `@dataclass(frozen=True) Merchant(merchant_id: str, segment: str, industry: str, mcc: str, usd_share: float, onboarded_on: date | None, connectors: dict[str, float], base_share: float, profile_id: str, mca_ids: dict[str, str])`; `segment_rank_weights(n: int, ratio: float) -> list[float]`; `build_merchants(cfg: SimConfig, seed: int) -> list[Merchant]` (cùng thứ tự với `cfg.merchants`); `onboarding_ramp(merchant: Merchant, d: date, ramp_days: int) -> float`. `CONNECTORS = ("kestrel", "heron", "ibis")`; `connector_transaction_id(rng, connector: str) -> str`. Fixture `merchants` (session).

- [ ] **Step 1: Thêm fixture vào `simulator/tests/conftest.py`** (thêm vào cuối file, thêm import ở đầu)

```python
from tohaku_sim.world.merchants import Merchant, build_merchants


@pytest.fixture(scope="session")
def merchants(cfg) -> list[Merchant]:
    return build_merchants(cfg, SEED)
```

- [ ] **Step 2: Viết test `simulator/tests/unit/test_merchants.py`**

```python
import re
from datetime import date

import pytest

from tests.conftest import SEED
from tohaku_sim.rng import Domain, rng_for
from tohaku_sim.world.connectors import CONNECTORS, connector_transaction_id
from tohaku_sim.world.merchants import build_merchants, onboarding_ramp, segment_rank_weights


def test_rank_weights_first_is_ratio_times_last():
    w = segment_rank_weights(10, 3.0)
    assert sum(w) == pytest.approx(1.0)
    assert w[0] / w[-1] == pytest.approx(3.0)
    assert segment_rank_weights(1, 3.0) == [1.0]


def test_base_shares_follow_segments(merchants):
    assert sum(m.base_share for m in merchants) == pytest.approx(1.0)
    assert sum(m.base_share for m in merchants if m.segment == "large") == pytest.approx(0.5)


def test_first_attempt_connector_share_matches_docs(merchants):
    share = {c: sum(m.base_share * m.connectors.get(c, 0.0) for m in merchants) for c in CONNECTORS}
    assert share["kestrel"] == pytest.approx(0.45, abs=0.01)
    assert share["heron"] == pytest.approx(0.35, abs=0.01)
    assert share["ibis"] == pytest.approx(0.20, abs=0.01)


def test_usd_share_is_ten_percent(merchants):
    assert sum(m.base_share * m.usd_share for m in merchants) == pytest.approx(0.10, abs=0.005)


def test_ids_are_deterministic_unique_and_well_formed(cfg, merchants):
    assert build_merchants(cfg, SEED) == merchants
    assert build_merchants(cfg, SEED + 1)[0].profile_id != merchants[0].profile_id
    profile_ids = [m.profile_id for m in merchants]
    assert len(set(profile_ids)) == len(profile_ids)
    for m in merchants:
        assert re.fullmatch(r"pro_[0-9A-Za-z]{20}", m.profile_id)
        assert set(m.mca_ids) == set(m.connectors)
        assert all(re.fullmatch(r"mca_[0-9A-Za-z]{20}", v) for v in m.mca_ids.values())


def test_onboarding_ramp(merchants, cfg):
    new = next(m for m in merchants if m.onboarded_on == date(2025, 12, 1))
    ramp = cfg.onboarding_ramp_days
    assert onboarding_ramp(new, date(2025, 11, 30), ramp) == 0.0
    assert onboarding_ramp(new, date(2025, 12, 1), ramp) == pytest.approx(1 / 60)
    assert onboarding_ramp(new, date(2026, 1, 29), ramp) == pytest.approx(1.0)
    assert onboarding_ramp(new, date(2026, 3, 1), ramp) == 1.0
    assert onboarding_ramp(merchants[0], date(2025, 10, 1), ramp) == 1.0


@pytest.mark.parametrize(
    ("connector", "pattern"),
    [("kestrel", r"[0-9A-Z]{16}"), ("heron", r"ch_[0-9A-Za-z]{24}"), ("ibis", r"[0-9A-Z]{17}")],
)
def test_connector_transaction_id_format(connector, pattern):
    assert re.fullmatch(pattern, connector_transaction_id(rng_for(1, Domain.WORLD, 0), connector))
```

- [ ] **Step 3: Chạy test, thấy lỗi**

Run: `uv run --project simulator pytest simulator/tests/unit/test_merchants.py -v`
Expected: FAIL, `ModuleNotFoundError: No module named 'tohaku_sim.world'`.

- [ ] **Step 4: Tạo `simulator/src/tohaku_sim/world/__init__.py` (rỗng) và `simulator/src/tohaku_sim/world/connectors.py`**

```python
"""The three fictional connectors and their transaction-id formats (docs/05 §7.2)."""
from __future__ import annotations

import numpy as np

from tohaku_sim.rng import ALPHANUMERIC, UPPER_ALNUM, random_string

CONNECTORS = ("kestrel", "heron", "ibis")


def connector_transaction_id(rng: np.random.Generator, connector: str) -> str:
    if connector == "kestrel":
        return random_string(rng, 16, UPPER_ALNUM)
    if connector == "heron":
        return "ch_" + random_string(rng, 24, ALPHANUMERIC)
    if connector == "ibis":
        return random_string(rng, 17, UPPER_ALNUM)
    raise ValueError(f"unknown connector {connector!r}")
```

- [ ] **Step 5: Tạo `simulator/src/tohaku_sim/world/merchants.py`**

```python
"""Merchants and their connector accounts (docs/05 §3.1, §3.2)."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from tohaku_sim.config import SimConfig
from tohaku_sim.rng import Domain, hyperswitch_id, rng_for

WORLD_MERCHANT = 1  # sub-stream of Domain.WORLD


@dataclass(frozen=True)
class Merchant:
    merchant_id: str
    segment: str
    industry: str
    mcc: str
    usd_share: float
    onboarded_on: date | None
    connectors: dict[str, float]
    base_share: float           # share of orders before seasonality and onboarding ramp
    profile_id: str
    mca_ids: dict[str, str]     # connector -> merchant_connector_id


def segment_rank_weights(n: int, ratio: float) -> list[float]:
    """Geometric weights where rank 1 is `ratio` times rank n."""
    if n == 1:
        return [1.0]
    step = ratio ** (-1.0 / (n - 1))
    raw = [step**i for i in range(n)]
    total = sum(raw)
    return [w / total for w in raw]


def build_merchants(cfg: SimConfig, seed: int) -> list[Merchant]:
    out = []
    for i, m in enumerate(cfg.merchants):
        peers = sum(1 for other in cfg.merchants if other.segment == m.segment)
        weight = segment_rank_weights(peers, cfg.rank_ratio)[m.rank - 1]
        rng = rng_for(seed, Domain.WORLD, WORLD_MERCHANT, i)
        profile_id = hyperswitch_id(rng, "pro")
        mca_ids = {c: hyperswitch_id(rng, "mca") for c in sorted(m.connectors)}
        out.append(
            Merchant(
                merchant_id=m.merchant_id,
                segment=m.segment,
                industry=m.industry,
                mcc=m.mcc,
                usd_share=m.usd_share,
                onboarded_on=m.onboarded_on,
                connectors=dict(m.connectors),
                base_share=cfg.segment_shares[m.segment] * weight,
                profile_id=profile_id,
                mca_ids=mca_ids,
            )
        )
    return out


def onboarding_ramp(merchant: Merchant, d: date, ramp_days: int) -> float:
    if merchant.onboarded_on is None:
        return 1.0
    if d < merchant.onboarded_on:
        return 0.0
    return min(1.0, ((d - merchant.onboarded_on).days + 1) / ramp_days)
```

- [ ] **Step 6: Chạy test**

Run: `uv run --project simulator pytest simulator/tests/unit/test_merchants.py -v`
Expected: 9 passed.

- [ ] **Step 7: Commit**

```bash
git add simulator/src/tohaku_sim/world simulator/tests
git commit -m "feat(simulator): merchant, tài khoản connector và mã giao dịch connector"
```

---

### Task 6: Issuer, BIN giả, thẻ và mã lỗi connector

**Files:**
- Create: `simulator/src/tohaku_sim/world/cards.py`, `simulator/src/tohaku_sim/world/decline_codes.py`
- Modify: `simulator/tests/conftest.py` (thêm fixture `card_world`)
- Test: `simulator/tests/unit/test_cards.py`, `simulator/tests/unit/test_decline_codes.py`

**Interfaces:**
- Consumes: `CardsCfg` (Task 2), `rng_for`, `Domain` (Task 3), `CONNECTORS` (Task 5).
- Produces: `Issuer(issuer_id, name, country, good_connector, bad_connector)` có property `domestic`; `Bin(bin, issuer, network)`; `Card(bin: Bin, last4, exp_month, exp_year, card_type, fingerprint_id)` có property `network`, `issuer`, `domestic`; `CardWorld(issuers: tuple[Issuer, ...], bins: tuple[Bin, ...], index: dict[tuple[bool, str], tuple[Bin, ...]])` (khóa `(domestic, network)`); `NETWORK_LABELS`, `COUNTRY_NAMES`; `build_card_world(seed: int) -> CardWorld`; `new_card(world, cfg: CardsCfg, rng, currency: str) -> Card`; `card_payment_method_data(card) -> dict`. `DeclineCode(connector, group, code, message, soft)` có property `retryable`; `CATALOG: tuple[DeclineCode, ...]`; `codes_for(connector: str, group: str) -> tuple[DeclineCode, ...]`. Fixture `card_world` (session).

- [ ] **Step 1: Thêm fixture vào `simulator/tests/conftest.py`**

```python
from tohaku_sim.world.cards import CardWorld, build_card_world


@pytest.fixture(scope="session")
def card_world() -> CardWorld:
    return build_card_world(SEED)
```

- [ ] **Step 2: Viết test `simulator/tests/unit/test_cards.py`**

```python
import json
import re

import numpy as np
import pytest

from tests.conftest import SEED
from tohaku_sim.world.cards import build_card_world, card_payment_method_data, new_card

BIN_PATTERNS = {
    "visa": r"4\d{5}",
    "mastercard": r"5[1-5]\d{4}",
    "jcb": r"35(2[89]|[3-8]\d)\d{2}",
    "napas": r"9704\d{2}",
}


def test_issuers_are_fictional_and_have_2_to_6_bins(card_world):
    assert sum(i.domestic for i in card_world.issuers) == 12
    assert sum(not i.domestic for i in card_world.issuers) == 10
    for issuer in card_world.issuers:
        n = sum(b.issuer == issuer for b in card_world.bins)
        assert 2 <= n <= 6, issuer
        assert issuer.good_connector != issuer.bad_connector


def test_bins_follow_network_prefixes_and_are_unique(card_world):
    assert len({b.bin for b in card_world.bins}) == len(card_world.bins)
    for b in card_world.bins:
        assert re.fullmatch(BIN_PATTERNS[b.network], b.bin), b


def test_napas_bins_are_domestic_only(card_world):
    assert all(b.issuer.domestic for b in card_world.bins if b.network == "napas")
    assert (False, "napas") not in card_world.index


def test_card_world_is_deterministic(card_world):
    assert build_card_world(SEED) == card_world


def test_new_card_mix_for_vnd(cfg, card_world):
    rng = np.random.default_rng(1)
    cards = [new_card(card_world, cfg.cards, rng, "VND") for _ in range(20000)]
    intl = sum(not c.domestic for c in cards) / len(cards)
    assert intl == pytest.approx(0.15, abs=0.01)
    domestic = [c for c in cards if c.domestic]
    assert sum(c.network == "napas" for c in domestic) / len(domestic) == pytest.approx(0.1875, abs=0.015)
    assert all(c.card_type == "debit" for c in cards if c.network == "napas")


def test_card_never_holds_a_full_number(cfg, card_world):
    card = new_card(card_world, cfg.cards, np.random.default_rng(2), "USD")
    assert re.fullmatch(r"\d{6}", card.bin.bin) and re.fullmatch(r"\d{4}", card.last4)
    data = card_payment_method_data(card)
    assert "card_holder_name" not in data["card"]
    assert not re.search(r"\d{12,}", json.dumps(data))
    assert data["card"]["card_isin"] == card.bin.bin
```

- [ ] **Step 3: Viết test `simulator/tests/unit/test_decline_codes.py`**

```python
import re
from collections import Counter

import pytest

from tohaku_sim.world.decline_codes import CATALOG, codes_for

EXPECTED_COUNTS = {"customer_card": 4, "issuer": 3, "fraud_suspect": 1, "authentication": 2, "technical": 2, "unmapped": 2}


@pytest.mark.parametrize("connector", ["kestrel", "heron", "ibis"])
def test_catalog_shape(connector):
    counts = Counter(c.group for c in CATALOG if c.connector == connector)
    assert counts == EXPECTED_COUNTS
    assert sum(c.soft for c in codes_for(connector, "issuer")) == 2


def test_each_connector_has_its_own_code_style():
    for c in CATALOG:
        if c.connector == "kestrel":
            assert "/" not in c.code and not c.code.isdigit()
        elif c.connector == "heron":
            assert "/" in c.code
        else:
            assert re.fullmatch(r"\d{2}", c.code)


def test_codes_are_unique_per_connector():
    keys = [(c.connector, c.code) for c in CATALOG]
    assert len(keys) == len(set(keys))


def test_retryable_means_soft_issuer_or_technical():
    for c in CATALOG:
        assert c.retryable == (c.group == "technical" or (c.group == "issuer" and c.soft))
```

- [ ] **Step 4: Chạy test, thấy lỗi**

Run: `uv run --project simulator pytest simulator/tests/unit/test_cards.py simulator/tests/unit/test_decline_codes.py -v`
Expected: FAIL, `ModuleNotFoundError` cho `tohaku_sim.world.cards` và `tohaku_sim.world.decline_codes`.

- [ ] **Step 5: Tạo `simulator/src/tohaku_sim/world/decline_codes.py`**

```python
"""Per-connector decline codes (docs/05 §3.5).

Each connector writes codes its own way: Kestrel uses text reasons, Heron uses
'category/reason', Ibis uses 2-digit codes. Group "unmapped" holds codes that the
gateway_status_map will not contain (docs/05 §10.3).
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class DeclineCode:
    connector: str
    group: str        # customer_card | issuer | fraud_suspect | authentication | technical | unmapped
    code: str
    message: str
    soft: bool = False

    @property
    def retryable(self) -> bool:
        return self.group == "technical" or (self.group == "issuer" and self.soft)


_ROWS = [
    # connector, group, code, message, soft
    ("kestrel", "customer_card", "Not enough balance", "Refused: Not enough balance", False),
    ("kestrel", "customer_card", "Expired Card", "Refused: Expired Card", False),
    ("kestrel", "customer_card", "Invalid Card Number", "Refused: Invalid Card Number", False),
    ("kestrel", "customer_card", "CVC Declined", "Refused: CVC Declined", False),
    ("kestrel", "issuer", "Do Not Honor", "Refused: Do Not Honor", True),
    ("kestrel", "issuer", "Issuer Unavailable", "Refused: Issuer Unavailable", True),
    ("kestrel", "issuer", "Restricted Card", "Refused: Restricted Card", False),
    ("kestrel", "fraud_suspect", "FRAUD", "Refused: FRAUD", False),
    ("kestrel", "authentication", "3D Not Authenticated", "Refused: 3D Not Authenticated", False),
    ("kestrel", "authentication", "Authentication required", "Refused: Authentication required", False),
    ("kestrel", "technical", "Acquirer Error", "Error: Acquirer Error", False),
    ("kestrel", "technical", "Timeout", "Error: Timeout", False),
    ("kestrel", "unmapped", "Refused 913", "Refused: 913", False),
    ("kestrel", "unmapped", "Refused 950", "Refused: 950", False),
    ("heron", "customer_card", "card_declined/insufficient_funds", "Your card has insufficient funds.", False),
    ("heron", "customer_card", "card_declined/expired_card", "Your card has expired.", False),
    ("heron", "customer_card", "card_declined/incorrect_number", "Your card number is incorrect.", False),
    ("heron", "customer_card", "card_declined/incorrect_cvc", "Your card's security code is incorrect.", False),
    ("heron", "issuer", "card_declined/do_not_honor", "Your card was declined.", True),
    ("heron", "issuer", "card_declined/try_again_later", "Your card was declined, try again later.", True),
    ("heron", "issuer", "card_declined/restricted_card", "Your card is restricted.", False),
    ("heron", "fraud_suspect", "card_declined/fraudulent", "Your card was declined.", False),
    ("heron", "authentication", "authentication_required/authentication_failed", "Authentication failed.", False),
    ("heron", "authentication", "authentication_required/card_not_enrolled", "Card not enrolled in 3D Secure.", False),
    ("heron", "technical", "api_error/processing_error", "An error occurred while processing your card.", False),
    ("heron", "technical", "api_error/acquirer_timeout", "The acquirer did not respond in time.", False),
    ("heron", "unmapped", "card_declined/reenter_transaction", "Please re-enter the transaction.", False),
    ("heron", "unmapped", "card_declined/unknown_q7", "Unknown decline.", False),
    ("ibis", "customer_card", "51", "Insufficient funds", False),
    ("ibis", "customer_card", "54", "Expired card", False),
    ("ibis", "customer_card", "14", "Invalid card number", False),
    ("ibis", "customer_card", "82", "Invalid CVV", False),
    ("ibis", "issuer", "05", "Do not honor", True),
    ("ibis", "issuer", "91", "Issuer unavailable", True),
    ("ibis", "issuer", "62", "Restricted card", False),
    ("ibis", "fraud_suspect", "59", "Suspected fraud", False),
    ("ibis", "authentication", "65", "Authentication failed", False),
    ("ibis", "authentication", "63", "Authentication required", False),
    ("ibis", "technical", "96", "System malfunction", False),
    ("ibis", "technical", "68", "Response received too late", False),
    ("ibis", "unmapped", "77", "Unknown response 77", False),
    ("ibis", "unmapped", "88", "Unknown response 88", False),
]

CATALOG: tuple[DeclineCode, ...] = tuple(DeclineCode(*row) for row in _ROWS)


def codes_for(connector: str, group: str) -> tuple[DeclineCode, ...]:
    return tuple(c for c in CATALOG if c.connector == connector and c.group == group)
```

- [ ] **Step 6: Tạo `simulator/src/tohaku_sim/world/cards.py`**

```python
"""Fictional issuers, fake BINs and cards (docs/05 §3.4).

No full card number is ever produced: a card is a fake 6-digit BIN plus 4 last digits.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from tohaku_sim.config import CardsCfg
from tohaku_sim.rng import Domain, rng_for
from tohaku_sim.world.connectors import CONNECTORS

WORLD_CARDS = 2  # sub-stream of Domain.WORLD

VN_ISSUERS = (
    "Hong Ha Bank", "Truong Son Bank", "Cuu Long Bank", "Lac Long Bank", "Ban Mai Bank", "Phu Sa Bank",
    "Tay Nguyen Bank", "Song Huong Bank", "Bach Dang Bank", "Hai Van Bank", "Ngoc Lan Bank", "Thien Ly Bank",
)
FOREIGN_ISSUERS = (
    ("KR", "Seoul Maple Bank"), ("JP", "Kyoto Pine Bank"), ("US", "Lakeshore Prairie Bank"),
    ("SG", "Merlion Harbor Bank"), ("CN", "Jade River Bank"), ("AU", "Wattle Coast Bank"),
    ("TH", "Lotus Delta Bank"), ("FR", "Banque Lavande"), ("GB", "Thistle and Oak Bank"),
    ("DE", "Lindenhof Bank"),
)
COUNTRY_NAMES = {
    "VN": "VIETNAM", "KR": "KOREA, REPUBLIC OF", "JP": "JAPAN", "US": "UNITED STATES", "SG": "SINGAPORE",
    "CN": "CHINA", "AU": "AUSTRALIA", "TH": "THAILAND", "FR": "FRANCE", "GB": "UNITED KINGDOM", "DE": "GERMANY",
}
# Hyperswitch CardNetwork has no NAPAS; card_network is VARCHAR so "Napas" is still valid in the DB.
NETWORK_LABELS = {"visa": "Visa", "mastercard": "Mastercard", "jcb": "JCB", "napas": "Napas"}


@dataclass(frozen=True)
class Issuer:
    issuer_id: str
    name: str
    country: str
    good_connector: str   # approve +affinity on this connector (docs/05 §4.4)
    bad_connector: str    # approve -affinity on this connector

    @property
    def domestic(self) -> bool:
        return self.country == "VN"


@dataclass(frozen=True)
class Bin:
    bin: str
    issuer: Issuer
    network: str


@dataclass(frozen=True)
class Card:
    bin: Bin
    last4: str
    exp_month: str
    exp_year: str
    card_type: str        # credit | debit
    fingerprint_id: str

    @property
    def network(self) -> str:
        return self.bin.network

    @property
    def issuer(self) -> Issuer:
        return self.bin.issuer

    @property
    def domestic(self) -> bool:
        return self.bin.issuer.domestic


@dataclass(frozen=True)
class CardWorld:
    issuers: tuple[Issuer, ...]
    bins: tuple[Bin, ...]
    index: dict[tuple[bool, str], tuple[Bin, ...]]   # (domestic, network) -> bins


def _bin_number(rng: np.random.Generator, network: str) -> str:
    if network == "visa":
        return "4" + f"{rng.integers(0, 100_000):05d}"
    if network == "mastercard":
        return str(rng.integers(51, 56)) + f"{rng.integers(0, 10_000):04d}"
    if network == "jcb":
        return str(rng.integers(3528, 3590)) + f"{rng.integers(0, 100):02d}"
    if network == "napas":
        return "9704" + f"{rng.integers(0, 100):02d}"
    raise ValueError(f"unknown network {network!r}")


def build_card_world(seed: int) -> CardWorld:
    rng = rng_for(seed, Domain.WORLD, WORLD_CARDS)
    specs = [("VN", name) for name in VN_ISSUERS] + list(FOREIGN_ISSUERS)
    issuers, bins, used = [], [], set()
    for i, (country, name) in enumerate(specs):
        perm = rng.permutation(len(CONNECTORS))
        issuer = Issuer(f"iss_{i:02d}", name, country, CONNECTORS[perm[0]], CONNECTORS[perm[1]])
        issuers.append(issuer)
        if issuer.domestic:
            networks = ["napas", "visa", "mastercard"]
            if i < 6:
                networks.append("jcb")
        else:
            networks = ["visa", "mastercard"]
            if country in ("JP", "KR"):
                networks.append("jcb")
        if rng.random() < 0.5:
            networks.append("visa")
        for network in networks:
            number = _bin_number(rng, network)
            while number in used:
                number = _bin_number(rng, network)
            used.add(number)
            bins.append(Bin(number, issuer, network))
    index: dict[tuple[bool, str], list[Bin]] = {}
    for b in bins:
        index.setdefault((b.issuer.domestic, b.network), []).append(b)
    return CardWorld(tuple(issuers), tuple(bins), {k: tuple(v) for k, v in index.items()})


def _pick(rng: np.random.Generator, weights: dict[str, float]) -> str:
    names = sorted(weights)
    p = np.array([weights[n] for n in names])
    return names[rng.choice(len(names), p=p / p.sum())]


def new_card(world: CardWorld, cfg: CardsCfg, rng: np.random.Generator, currency: str) -> Card:
    international = rng.random() < cfg.international_share[currency]
    network = _pick(rng, cfg.international_networks if international else cfg.domestic_networks)
    candidates = world.index[(not international, network)]
    b = candidates[rng.integers(len(candidates))]
    if network == "napas":
        card_type = "debit"
    else:
        credit = cfg.credit_share_international if international else cfg.credit_share_domestic
        card_type = "credit" if rng.random() < credit else "debit"
    return Card(
        bin=b,
        last4=f"{rng.integers(0, 10_000):04d}",
        exp_month=f"{rng.integers(1, 13):02d}",
        exp_year=str(rng.integers(2026, 2032)),
        card_type=card_type,
        fingerprint_id=rng.bytes(16).hex(),
    )


def card_payment_method_data(card: Card) -> dict:
    """Shape of Hyperswitch AdditionalPaymentData::Card (api_models payments.rs at 1592793). No holder name."""
    return {
        "card": {
            "card_issuer": card.issuer.name,
            "card_network": NETWORK_LABELS[card.network],
            "card_type": card.card_type.upper(),
            "card_issuing_country": COUNTRY_NAMES[card.issuer.country],
            "card_issuing_country_code": card.issuer.country,
            "last4": card.last4,
            "card_isin": card.bin.bin,
            "card_exp_month": card.exp_month,
            "card_exp_year": card.exp_year,
        }
    }
```

- [ ] **Step 7: Chạy test**

Run: `uv run --project simulator pytest simulator/tests/unit/test_cards.py simulator/tests/unit/test_decline_codes.py -v`
Expected: 12 passed.

- [ ] **Step 8: Commit**

```bash
git add simulator/src/tohaku_sim/world simulator/tests
git commit -m "feat(simulator): issuer, BIN giả, thẻ và mã lỗi riêng từng connector"
```

---

### Task 7: Lượng đơn theo giờ và số tiền

**Files:**
- Create: `simulator/src/tohaku_sim/behavior/amounts.py`, `simulator/src/tohaku_sim/behavior/arrivals.py`
- Test: `simulator/tests/unit/test_amounts.py`, `simulator/tests/unit/test_arrivals.py`

**Interfaces:**
- Consumes: `SimConfig`, `AmountCfg` (Task 2); `rng_for`, `Domain` (Task 3); `hour_index`, `vn_datetime` (Task 4); hệ số mùa vụ (Task 4); `Merchant`, `onboarding_ramp` (Task 5).
- Produces: `sample_amount(rng, cfg: AmountCfg, currency: str) -> int` (minor unit); `@dataclass(frozen=True) Arrival(hour_index: int, k: int, created_at: datetime, merchant: Merchant)`; `merchant_lambdas(cfg, merchants, hour_start: datetime, hour_factors: list[float]) -> np.ndarray`; `sample_hour(cfg, merchants, hour_factors, seed: int, hour_start: datetime) -> tuple[list[Arrival], float]` (danh sách đơn đã sắp theo thời gian, và kỳ vọng số đơn của giờ đó).

- [ ] **Step 1: Viết test `simulator/tests/unit/test_amounts.py`**

```python
import numpy as np
import pytest

from tohaku_sim.behavior.amounts import sample_amount


def test_vnd_amounts_are_rounded_to_1000(cfg):
    rng = np.random.default_rng(5)
    values = [sample_amount(rng, cfg.amounts["electronics"], "VND") for _ in range(5000)]
    assert all(isinstance(v, int) and v % 1000 == 0 and v >= 10_000 for v in values)
    assert float(np.median(values)) == pytest.approx(3_500_000, rel=0.08)


def test_usd_amounts_are_cents(cfg):
    rng = np.random.default_rng(6)
    values = [sample_amount(rng, cfg.amounts["hotel"], "USD") for _ in range(5000)]
    assert all(isinstance(v, int) and v >= 100 for v in values)
    assert float(np.median(values)) == pytest.approx(18_000, rel=0.10)
```

- [ ] **Step 2: Viết test `simulator/tests/unit/test_arrivals.py`**

```python
from datetime import date, timedelta

import pytest

from tests.conftest import SEED
from tohaku_sim.behavior.arrivals import merchant_lambdas, sample_hour
from tohaku_sim.behavior.seasonality import growth_factor, normalized_hour_factors
from tohaku_sim.clock import days, vn_datetime


def test_expected_orders_for_a_plain_day(cfg, merchants):
    d = date(2025, 10, 14)  # Tuesday, no payday, no special day, no industry boost
    hf = normalized_hour_factors(cfg.seasonality.hour_factors)
    total = sum(merchant_lambdas(cfg, merchants, vn_datetime(d, h), hf).sum() for h in range(24))
    live_share = sum(m.base_share for m in merchants if m.onboarded_on is None)
    expected = 3000 * 0.95 * growth_factor(cfg.seasonality, cfg.window_start, d) * live_share
    assert total == pytest.approx(expected)


def test_new_merchant_gets_nothing_before_onboarding(cfg, merchants):
    hf = normalized_hour_factors(cfg.seasonality.hour_factors)
    i = next(i for i, m in enumerate(merchants) if m.onboarded_on == date(2025, 12, 1))
    assert merchant_lambdas(cfg, merchants, vn_datetime(date(2025, 11, 30), 20), hf)[i] == 0.0
    assert merchant_lambdas(cfg, merchants, vn_datetime(date(2025, 12, 1), 20), hf)[i] > 0.0


def test_sample_hour_is_sorted_inside_the_hour_and_deterministic(cfg, merchants):
    hf = normalized_hour_factors(cfg.seasonality.hour_factors)
    start = vn_datetime(date(2025, 10, 14), 20)
    a1, expected = sample_hour(cfg, merchants, hf, SEED, start)
    a2, _ = sample_hour(cfg, merchants, hf, SEED, start)
    assert a1 == a2
    assert expected > 100 and len(a1) > 0
    times = [a.created_at for a in a1]
    assert times == sorted(times)
    assert all(start <= t < start + timedelta(hours=1) for t in times)
    assert [a.k for a in a1] == list(range(len(a1)))
    assert {a.hour_index for a in a1} == {(14 - 1) * 24 + 20}


def test_counts_track_expectation_over_a_week(cfg, merchants):
    hf = normalized_hour_factors(cfg.seasonality.hour_factors)
    n, expected = 0, 0.0
    for d in days(date(2025, 10, 13), date(2025, 10, 20)):
        for h in range(24):
            arrivals, e = sample_hour(cfg, merchants, hf, SEED, vn_datetime(d, h))
            n += len(arrivals)
            expected += e
    assert n == pytest.approx(expected, rel=0.03)
```

- [ ] **Step 3: Chạy test, thấy lỗi**

Run: `uv run --project simulator pytest simulator/tests/unit/test_amounts.py simulator/tests/unit/test_arrivals.py -v`
Expected: FAIL, `ModuleNotFoundError` cho `tohaku_sim.behavior.amounts` và `tohaku_sim.behavior.arrivals`.

- [ ] **Step 4: Tạo `simulator/src/tohaku_sim/behavior/amounts.py`**

```python
"""Order amounts: log-normal by industry, in minor units (docs/05 §4.2)."""
from __future__ import annotations

import numpy as np

from tohaku_sim.config import AmountCfg


def sample_amount(rng: np.random.Generator, cfg: AmountCfg, currency: str) -> int:
    factor = float(np.exp(cfg.sigma * rng.standard_normal()))
    if currency == "VND":
        return max(10_000, int(round(cfg.median_vnd * factor / 1000.0)) * 1000)
    if currency == "USD":
        return max(100, int(round(cfg.median_usd * factor * 100)))
    raise ValueError(f"unsupported currency {currency!r}")
```

- [ ] **Step 5: Tạo `simulator/src/tohaku_sim/behavior/arrivals.py`**

```python
"""When orders arrive and for which merchant (docs/05 §4.1).

Expected orders of a merchant in one hour = daily mean / 24 × hour × day × growth
× merchant share × onboarding ramp × industry boost. The realized count is Poisson
around that, with ±noise.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

import numpy as np

from tohaku_sim.behavior.seasonality import day_factor, growth_factor, industry_factor
from tohaku_sim.clock import hour_index
from tohaku_sim.config import SimConfig
from tohaku_sim.rng import Domain, rng_for
from tohaku_sim.world.merchants import Merchant, onboarding_ramp


@dataclass(frozen=True)
class Arrival:
    hour_index: int        # hours since the config window start; part of the order's rng key
    k: int                 # position inside the hour; part of the order's rng key
    created_at: datetime   # Vietnam time, timezone-aware
    merchant: Merchant


def merchant_lambdas(
    cfg: SimConfig, merchants: list[Merchant], hour_start: datetime, hour_factors: list[float]
) -> np.ndarray:
    d = hour_start.date()
    s = cfg.seasonality
    common = (
        cfg.daily_orders / 24.0
        * hour_factors[hour_start.hour]
        * day_factor(s, d)
        * growth_factor(s, cfg.window_start, d)
    )
    return np.array(
        [
            common
            * m.base_share
            * onboarding_ramp(m, d, cfg.onboarding_ramp_days)
            * industry_factor(s, m.industry, d)
            for m in merchants
        ]
    )


def sample_hour(
    cfg: SimConfig,
    merchants: list[Merchant],
    hour_factors: list[float],
    seed: int,
    hour_start: datetime,
) -> tuple[list[Arrival], float]:
    lam = merchant_lambdas(cfg, merchants, hour_start, hour_factors)
    expected = float(lam.sum())
    if expected == 0.0:
        return [], 0.0
    hidx = hour_index(cfg.window_start, hour_start)
    rng = rng_for(seed, Domain.ARRIVALS, hidx)
    noise = cfg.seasonality.noise
    n = int(rng.poisson(expected * rng.uniform(1.0 - noise, 1.0 + noise)))
    picks = rng.choice(len(merchants), size=n, p=lam / expected)
    offsets = np.sort(rng.uniform(0.0, 3600.0, size=n))
    arrivals = [
        Arrival(hidx, k, hour_start + timedelta(seconds=round(float(o), 6)), merchants[int(i)])
        for k, (i, o) in enumerate(zip(picks, offsets, strict=True))
    ]
    return arrivals, expected
```

- [ ] **Step 6: Chạy test**

Run: `uv run --project simulator pytest simulator/tests/unit/test_amounts.py simulator/tests/unit/test_arrivals.py -v`
Expected: 6 passed.

- [ ] **Step 7: Commit**

```bash
git add simulator/src/tohaku_sim/behavior simulator/tests/unit/test_amounts.py simulator/tests/unit/test_arrivals.py
git commit -m "feat(simulator): lượng đơn theo giờ, theo merchant và số tiền log-normal"
```

---

### Task 8: Tỷ lệ approve, lý do từ chối, định tuyến

**Files:**
- Create: `simulator/src/tohaku_sim/behavior/approval.py`, `simulator/src/tohaku_sim/behavior/decline.py`, `simulator/src/tohaku_sim/behavior/routing.py`, `simulator/tests/helpers.py`
- Test: `simulator/tests/unit/test_approval.py`, `simulator/tests/unit/test_decline.py`, `simulator/tests/unit/test_routing.py`

**Interfaces:**
- Consumes: `ApprovalCfg`, `DeclinesCfg`, `LifecycleCfg` (Task 2); `Merchant` (Task 5); `Card`, `Issuer`, `Bin`, `DeclineCode`, `codes_for`, `CONNECTORS` (Task 5–6).
- Produces: `@dataclass(frozen=True) AttemptContext(connector: str, card: Card, amount_vnd: int, hour_vn: int, after_hard_decline: bool = False)`; `approve_probability(cfg: ApprovalCfg, ctx: AttemptContext) -> float`; `amount_in_vnd(cfg: ApprovalCfg, amount_minor: int, currency: str) -> int`. `pick_decline(rng, cfg: DeclinesCfg, connector: str) -> DeclineCode`; `pick_authentication_failure(rng, connector: str) -> DeclineCode`; `declined_status(rng, cfg: DeclinesCfg) -> str`. `first_connector(rng, merchant) -> str`; `auto_retry_connector(merchant, tried: set[str], card: Card, approval: ApprovalCfg) -> str | None`; `manual_retry_connector(rng, merchant, last: str, lc: LifecycleCfg) -> str`; `first_routing_approach(rng, lc: LifecycleCfg) -> str`. Helper test `make_card(network="visa", country="VN", good="heron", bad="ibis", card_type="credit") -> Card`.

- [ ] **Step 1: Tạo `simulator/tests/helpers.py`**

```python
from tohaku_sim.world.cards import Bin, Card, Issuer


def make_card(network="visa", country="VN", good="heron", bad="ibis", card_type="credit") -> Card:
    issuer = Issuer("iss_test", "Test Issuer", country, good, bad)
    return Card(Bin("412345", issuer, network), "0000", "01", "2030", card_type, "f" * 32)
```

- [ ] **Step 2: Viết test `simulator/tests/unit/test_approval.py`**

```python
import pytest

from tests.helpers import make_card
from tohaku_sim.behavior.approval import AttemptContext, amount_in_vnd, approve_probability


def test_base_rate_for_a_plain_domestic_visa(cfg):
    ctx = AttemptContext("kestrel", make_card("visa", "VN", good="heron", bad="ibis"), 500_000, 12)
    assert approve_probability(cfg.approval, ctx) == pytest.approx(0.88)


def test_adjustments_add_up(cfg):
    card = make_card("jcb", "JP", good="kestrel", bad="ibis")
    ctx = AttemptContext("kestrel", card, 12_000_000, 3)
    # 0.88 - 0.03 (jcb) - 0.10 (international) - 0.05 (>10M) - 0.03 (night) + 0.04 (good issuer)
    assert approve_probability(cfg.approval, ctx) == pytest.approx(0.71)


def test_bad_issuer_connector_pair(cfg):
    ctx = AttemptContext("ibis", make_card("napas", "VN", good="heron", bad="ibis", card_type="debit"), 100_000, 12)
    assert approve_probability(cfg.approval, ctx) == pytest.approx(0.82 + 0.03 - 0.04)


def test_hard_decline_retry_and_clamp(cfg):
    ctx = AttemptContext("kestrel", make_card(good="heron", bad="ibis"), 500_000, 12, after_hard_decline=True)
    assert approve_probability(cfg.approval, ctx) == pytest.approx(0.88 * 0.2)
    tiny = cfg.approval.model_copy(update={"hard_retry_multiplier": 0.01})
    assert approve_probability(tiny, ctx) == pytest.approx(0.05)


def test_amount_in_vnd(cfg):
    assert amount_in_vnd(cfg.approval, 1250, "USD") == 325_000
    assert amount_in_vnd(cfg.approval, 500_000, "VND") == 500_000
```

- [ ] **Step 3: Viết test `simulator/tests/unit/test_decline.py`**

```python
import numpy as np
import pytest

from tohaku_sim.behavior.decline import declined_status, pick_authentication_failure, pick_decline


def test_decline_group_mix(cfg):
    rng = np.random.default_rng(3)
    codes = [pick_decline(rng, cfg.declines, "kestrel") for _ in range(40000)]
    assert all(c.connector == "kestrel" and c.group != "authentication" for c in codes)
    share = lambda g: sum(c.group == g for c in codes) / len(codes)  # noqa: E731
    assert share("unmapped") == pytest.approx(0.005 / 0.805, abs=0.002)
    assert share("customer_card") == pytest.approx(0.35 / 0.805, abs=0.01)
    issuer = [c for c in codes if c.group == "issuer"]
    assert sum(c.soft for c in issuer) / len(issuer) == pytest.approx(0.6, abs=0.02)


def test_declined_status_share(cfg):
    rng = np.random.default_rng(4)
    statuses = [declined_status(rng, cfg.declines) for _ in range(20000)]
    assert set(statuses) == {"failure", "authorization_failed"}
    assert statuses.count("authorization_failed") / len(statuses) == pytest.approx(0.15, abs=0.01)


def test_authentication_failure_code():
    code = pick_authentication_failure(np.random.default_rng(5), "heron")
    assert code.connector == "heron" and code.group == "authentication"
```

- [ ] **Step 4: Viết test `simulator/tests/unit/test_routing.py`**

```python
import numpy as np
import pytest

from tests.helpers import make_card
from tohaku_sim.behavior.routing import (
    auto_retry_connector,
    first_connector,
    first_routing_approach,
    manual_retry_connector,
)


def _three_connector_merchant(merchants):
    return next(m for m in merchants if len(m.connectors) == 3)


def test_first_connector_follows_weights(merchants):
    m = _three_connector_merchant(merchants)
    rng = np.random.default_rng(7)
    picks = [first_connector(rng, m) for _ in range(20000)]
    assert picks.count("kestrel") / len(picks) == pytest.approx(0.44, abs=0.015)


def test_auto_retry_picks_best_untried(cfg, merchants):
    m = _three_connector_merchant(merchants)
    card = make_card("visa")
    assert auto_retry_connector(m, {"kestrel"}, card, cfg.approval) == "heron"
    assert auto_retry_connector(m, {"kestrel", "heron"}, card, cfg.approval) == "ibis"
    assert auto_retry_connector(m, {"kestrel", "heron", "ibis"}, card, cfg.approval) is None


def test_manual_retry_keeps_connector_about_half(cfg, merchants):
    m = _three_connector_merchant(merchants)
    rng = np.random.default_rng(8)
    picks = [manual_retry_connector(rng, m, "heron", cfg.lifecycle) for _ in range(20000)]
    assert picks.count("heron") / len(picks) == pytest.approx(0.5, abs=0.015)
    assert set(picks) <= set(m.connectors)


def test_first_routing_approach_share(cfg):
    rng = np.random.default_rng(9)
    picks = [first_routing_approach(rng, cfg.lifecycle) for _ in range(20000)]
    assert set(picks) == {"rule_based_routing", "volume_based_routing"}
    assert picks.count("volume_based_routing") / len(picks) == pytest.approx(0.2, abs=0.01)
```

- [ ] **Step 5: Chạy test, thấy lỗi**

Run: `uv run --project simulator pytest simulator/tests/unit/test_approval.py simulator/tests/unit/test_decline.py simulator/tests/unit/test_routing.py -v`
Expected: FAIL, `ModuleNotFoundError` cho `approval`, `decline`, `routing`.

- [ ] **Step 6: Tạo `simulator/src/tohaku_sim/behavior/approval.py`**

```python
"""Probability that an attempt sent to a connector is approved (docs/05 §4.4)."""
from __future__ import annotations

from dataclasses import dataclass

from tohaku_sim.config import ApprovalCfg
from tohaku_sim.world.cards import Card


@dataclass(frozen=True)
class AttemptContext:
    connector: str
    card: Card
    amount_vnd: int
    hour_vn: int
    after_hard_decline: bool = False


def amount_in_vnd(cfg: ApprovalCfg, amount_minor: int, currency: str) -> int:
    if currency == "VND":
        return amount_minor
    return amount_minor * cfg.usd_to_vnd // 100


def approve_probability(cfg: ApprovalCfg, ctx: AttemptContext) -> float:
    p = cfg.base[ctx.connector] + cfg.network_adj[ctx.card.network]
    if not ctx.card.domestic:
        p += cfg.international_adj
    if ctx.amount_vnd > cfg.large_amount_threshold_vnd:
        p += cfg.large_amount_adj
    if ctx.hour_vn in cfg.night_hours:
        p += cfg.night_adj
    if ctx.card.issuer.good_connector == ctx.connector:
        p += cfg.affinity_adj
    elif ctx.card.issuer.bad_connector == ctx.connector:
        p -= cfg.affinity_adj
    if ctx.after_hard_decline:
        p *= cfg.hard_retry_multiplier
    return min(cfg.max_p, max(cfg.min_p, p))
```

- [ ] **Step 7: Tạo `simulator/src/tohaku_sim/behavior/decline.py`**

```python
"""Pick why a declined attempt was declined (docs/05 §4.5)."""
from __future__ import annotations

import numpy as np

from tohaku_sim.config import DeclinesCfg
from tohaku_sim.world.decline_codes import DeclineCode, codes_for


def pick_decline(rng: np.random.Generator, cfg: DeclinesCfg, connector: str) -> DeclineCode:
    groups = sorted(cfg.group_weights)
    w = np.array([cfg.group_weights[g] for g in groups])
    group = groups[rng.choice(len(groups), p=w / w.sum())]
    codes = codes_for(connector, group)
    if group == "issuer":
        soft = bool(rng.random() < cfg.issuer_soft_share)
        codes = tuple(c for c in codes if c.soft == soft)
    return codes[rng.integers(len(codes))]


def pick_authentication_failure(rng: np.random.Generator, connector: str) -> DeclineCode:
    codes = codes_for(connector, "authentication")
    return codes[rng.integers(len(codes))]


def declined_status(rng: np.random.Generator, cfg: DeclinesCfg) -> str:
    return "authorization_failed" if rng.random() < cfg.authorization_failed_share else "failure"
```

- [ ] **Step 8: Tạo `simulator/src/tohaku_sim/behavior/routing.py`**

```python
"""Which connector an attempt goes to (docs/05 §4.3)."""
from __future__ import annotations

import numpy as np

from tohaku_sim.config import ApprovalCfg, LifecycleCfg
from tohaku_sim.world.cards import Card
from tohaku_sim.world.connectors import CONNECTORS
from tohaku_sim.world.merchants import Merchant


def _weighted(rng: np.random.Generator, weights: dict[str, float]) -> str:
    names = sorted(weights)
    w = np.array([weights[n] for n in names])
    return names[rng.choice(len(names), p=w / w.sum())]


def first_connector(rng: np.random.Generator, merchant: Merchant) -> str:
    return _weighted(rng, merchant.connectors)


def first_routing_approach(rng: np.random.Generator, lc: LifecycleCfg) -> str:
    return "volume_based_routing" if rng.random() < lc.volume_routing_share else "rule_based_routing"


def auto_retry_connector(merchant: Merchant, tried: set[str], card: Card, approval: ApprovalCfg) -> str | None:
    """PSP auto retry: an untried connector with the best approve rate for the card network."""
    candidates = [c for c in CONNECTORS if c in merchant.connectors and c not in tried]
    if not candidates:
        return None
    return max(candidates, key=lambda c: approval.base[c] + approval.network_adj[card.network])


def manual_retry_connector(rng: np.random.Generator, merchant: Merchant, last: str, lc: LifecycleCfg) -> str:
    if rng.random() < lc.manual_retry_same_connector_share:
        return last
    others = {c: w for c, w in merchant.connectors.items() if c != last}
    return _weighted(rng, others)
```

- [ ] **Step 9: Chạy test**

Run: `uv run --project simulator pytest simulator/tests/unit/test_approval.py simulator/tests/unit/test_decline.py simulator/tests/unit/test_routing.py -v`
Expected: 12 passed.

- [ ] **Step 10: Commit**

```bash
git add simulator/src/tohaku_sim/behavior simulator/tests
git commit -m "feat(simulator): tỷ lệ approve, lý do từ chối và định tuyến connector"
```

---

### Task 9: Sổ sự kiện

**Files:**
- Create: `simulator/src/tohaku_sim/ledger/__init__.py` (rỗng), `simulator/src/tohaku_sim/ledger/events.py`, `simulator/src/tohaku_sim/ledger/queue.py`
- Test: `simulator/tests/unit/test_ledger.py`

**Interfaces:**
- Produces: `@dataclass(frozen=True, slots=True) Event(at: datetime, op: Literal["insert", "update"], table: str, key: dict[str, str], values: dict[str, object])`. Với `insert`, các cột ghi = `key` ∪ `values`. Với `update`, `values` là các cột được `SET`. `EventQueue` có `push(event)`, `pop_until(t) -> Iterator[Event]` (lấy sự kiện có `at <= t`), `pop_before(t) -> Iterator[Event]` (lấy sự kiện có `at < t`), `__len__`. Trùng thời điểm thì giữ thứ tự `push`.

- [ ] **Step 1: Viết test `simulator/tests/unit/test_ledger.py`**

```python
from datetime import date, timedelta

from tohaku_sim.clock import vn_datetime
from tohaku_sim.ledger.events import Event
from tohaku_sim.ledger.queue import EventQueue

T0 = vn_datetime(date(2025, 10, 1), 10)


def _ev(seconds: float, n: int) -> Event:
    return Event(T0 + timedelta(seconds=seconds), "update", "payment_intent",
                 {"payment_id": f"p{n}", "merchant_id": "m"}, {"status": "processing"})


def test_pops_by_time_then_by_push_order():
    q = EventQueue()
    for ev in [_ev(5, 1), _ev(1, 2), _ev(5, 3), _ev(3, 4)]:
        q.push(ev)
    assert [e.key["payment_id"] for e in q.pop_until(T0 + timedelta(seconds=10))] == ["p2", "p4", "p1", "p3"]
    assert len(q) == 0


def test_pop_until_is_inclusive_and_pop_before_is_strict():
    q = EventQueue()
    q.push(_ev(5, 1))
    assert list(q.pop_before(T0 + timedelta(seconds=5))) == []
    assert [e.key["payment_id"] for e in q.pop_until(T0 + timedelta(seconds=5))] == ["p1"]
```

- [ ] **Step 2: Chạy test, thấy lỗi**

Run: `uv run --project simulator pytest simulator/tests/unit/test_ledger.py -v`
Expected: FAIL, `ModuleNotFoundError: No module named 'tohaku_sim.ledger'`.

- [ ] **Step 3: Tạo `simulator/src/tohaku_sim/ledger/__init__.py` (rỗng) và `simulator/src/tohaku_sim/ledger/events.py`**

```python
"""One business change = one event = one SQL statement (docs/05 §13.1)."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal


@dataclass(frozen=True, slots=True)
class Event:
    at: datetime                       # business time, timezone-aware
    op: Literal["insert", "update"]
    table: str                         # payment_intent | payment_attempt
    key: dict[str, str]                # primary-key columns
    values: dict[str, object]          # insert: other columns; update: columns to set
```

- [ ] **Step 4: Tạo `simulator/src/tohaku_sim/ledger/queue.py`**

```python
"""Priority queue of events ordered by business time, then by push order."""
from __future__ import annotations

import heapq
from collections.abc import Iterator
from datetime import datetime

from tohaku_sim.ledger.events import Event


class EventQueue:
    def __init__(self) -> None:
        self._heap: list[tuple[datetime, int, Event]] = []
        self._seq = 0

    def push(self, event: Event) -> None:
        heapq.heappush(self._heap, (event.at, self._seq, event))
        self._seq += 1

    def pop_until(self, t: datetime) -> Iterator[Event]:
        while self._heap and self._heap[0][0] <= t:
            yield heapq.heappop(self._heap)[2]

    def pop_before(self, t: datetime) -> Iterator[Event]:
        while self._heap and self._heap[0][0] < t:
            yield heapq.heappop(self._heap)[2]

    def __len__(self) -> int:
        return len(self._heap)
```

- [ ] **Step 5: Chạy test**

Run: `uv run --project simulator pytest simulator/tests/unit/test_ledger.py -v`
Expected: 2 passed.

- [ ] **Step 6: Commit**

```bash
git add simulator/src/tohaku_sim/ledger simulator/tests/unit/test_ledger.py
git commit -m "feat(simulator): sự kiện và hàng đợi theo thời gian mô phỏng"
```

---

### Task 10: Vòng đời một đơn

**Files:**
- Create: `simulator/src/tohaku_sim/behavior/lifecycle.py`
- Test: `simulator/tests/unit/test_lifecycle.py`

**Interfaces:**
- Consumes: mọi thứ của Task 2–9: `SimConfig`, `hyperswitch_id`, `Arrival`, `sample_amount`, `AttemptContext`, `approve_probability`, `amount_in_vnd`, `pick_decline`, `pick_authentication_failure`, `declined_status`, `first_connector`, `auto_retry_connector`, `manual_retry_connector`, `first_routing_approach`, `CardWorld`, `Card`, `new_card`, `card_payment_method_data`, `NETWORK_LABELS`, `connector_transaction_id`, `DeclineCode`, `Event`.
- Produces: `@dataclass(frozen=True) ApprovalDraw(connector: str, p: float, approved: bool)`; `@dataclass OrderPlan(payment_id: str, events: list[Event], draws: list[ApprovalDraw])`; `simulate_order(cfg: SimConfig, card_world: CardWorld, arrival: Arrival, rng: np.random.Generator, notes: list[tuple[datetime, str]] | None = None) -> OrderPlan`. Khi truyền `notes`, mỗi quyết định được ghi thêm một dòng lý do `(thời điểm, câu)`; ghi chú **không** rút thêm số ngẫu nhiên nên plan giống hệt khi không truyền (dùng cho `trace`, Task 15). Mọi `Event` đều có `values["modified_at"] == at`; sự kiện của một đơn đã theo thứ tự thời gian.

- [ ] **Step 1: Viết test `simulator/tests/unit/test_lifecycle.py`**

```python
from datetime import date, timedelta

import numpy as np
import pytest

from tests.conftest import SEED
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.lifecycle import simulate_order
from tohaku_sim.clock import vn_datetime

ALLOWED = {
    "started": {"authentication_pending", "authorizing"},
    "authentication_pending": {"authentication_failed", "authentication_successful"},
    "authentication_successful": {"authorizing"},
    "authorizing": {"pending", "charged", "authorized", "failure", "authorization_failed"},
    "pending": {"charged", "failure", "authorization_failed"},
    "authorized": {"capture_initiated", "void_initiated"},
    "capture_initiated": {"charged", "capture_failed"},
    "void_initiated": {"voided"},
}
T0 = vn_datetime(date(2025, 10, 14), 20)


def _make_plans(cfg, merchants, card_world, n=3000):
    plans = []
    for i in range(n):
        arrival = Arrival(0, i, T0 + timedelta(seconds=i), merchants[i % len(merchants)])
        plans.append(simulate_order(cfg, card_world, arrival, np.random.default_rng([SEED, i])))
    return plans


@pytest.fixture(scope="module")
def plans(cfg, merchants, card_world):
    return _make_plans(cfg, merchants, card_world)


def _attempts(plan):
    out = {}
    for e in plan.events:
        if e.table == "payment_attempt":
            out.setdefault(e.key["attempt_id"], []).append(e)
    return out


def _intent_statuses(plan):
    return [e.values["status"] for e in plan.events if e.table == "payment_intent"]


def test_events_are_time_ordered_and_start_with_intent_insert(plans):
    for plan in plans:
        first = plan.events[0]
        assert (first.op, first.table) == ("insert", "payment_intent")
        times = [e.at for e in plan.events]
        assert times == sorted(times)
        assert all(e.values["modified_at"] == e.at for e in plan.events)


def test_attempt_ids_are_sequential_and_at_most_three(plans):
    for plan in plans:
        ids = list(_attempts(plan))
        assert 1 <= len(ids) <= 3
        assert ids == [f"{plan.payment_id}_{n}" for n in range(1, len(ids) + 1)]


def test_attempt_status_transitions_are_valid(plans):
    for plan in plans:
        for events in _attempts(plan).values():
            assert events[0].op == "insert" and events[0].values["status"] == "started"
            statuses = [e.values["status"] for e in events]
            for a, b in zip(statuses, statuses[1:]):
                assert b in ALLOWED.get(a, set()), (plan.payment_id, statuses)


def test_intent_status_agrees_with_attempts(plans):
    for plan in plans:
        final = {aid: evs[-1].values["status"] for aid, evs in _attempts(plan).items()}
        statuses = _intent_statuses(plan)
        if "charged" in final.values():
            assert statuses[-1] == "succeeded"
            captured = [e.values["amount_captured"] for e in plan.events if "amount_captured" in e.values]
            assert captured == [plan.events[0].values["amount"]]
        else:
            assert "succeeded" not in statuses


def test_auto_retry_never_reuses_a_connector(plans):
    for plan in plans:
        seen = []
        for events in _attempts(plan).values():
            insert = events[0].values
            if insert["retry_type"] == "auto_retry":
                assert insert["connector"] not in seen
                assert insert["routing_approach"] == "default_fallback"
            seen.append(insert["connector"])


def test_abandoned_three_ds_stays_pending(plans):
    abandoned = [
        p for p in plans
        if list(_attempts(p).values())[-1][-1].values["status"] == "authentication_pending"
    ]
    assert abandoned
    assert all(_intent_statuses(p)[-1] == "requires_customer_action" for p in abandoned)


def test_same_rng_gives_same_plan(cfg, merchants, card_world):
    arrival = Arrival(0, 0, T0, merchants[0])
    a = simulate_order(cfg, card_world, arrival, np.random.default_rng([SEED, 0]))
    b = simulate_order(cfg, card_world, arrival, np.random.default_rng([SEED, 0]))
    assert a == b


def test_hanging_attempts_resolve_days_later(cfg, merchants, card_world):
    lc = cfg.lifecycle.model_copy(update={"hanging_rate": 1.0, "hanging_resolved_share": 1.0})
    hanging_cfg = cfg.model_copy(update={"lifecycle": lc})
    resolved = 0
    for plan in _make_plans(hanging_cfg, merchants, card_world, n=300):
        for events in _attempts(plan).values():
            statuses = [e.values["status"] for e in events]
            if "pending" in statuses:
                i = statuses.index("pending")
                assert statuses[i + 1] in {"charged", "failure", "authorization_failed"}
                assert events[i + 1].at - events[i].at >= timedelta(days=1)
                resolved += 1
    assert resolved > 100


def test_notes_do_not_change_the_plan(cfg, merchants, card_world):
    for i in range(200):
        arrival = Arrival(0, i, T0 + timedelta(seconds=i), merchants[i % len(merchants)])
        notes = []
        a = simulate_order(cfg, card_world, arrival, np.random.default_rng([SEED, i]))
        b = simulate_order(cfg, card_world, arrival, np.random.default_rng([SEED, i]), notes=notes)
        assert a == b
        assert notes and notes[0][0] == arrival.created_at


def test_zombie_auth_stays_authorized(cfg, merchants, card_world):
    lc = cfg.lifecycle.model_copy(update={
        "manual_capture_share": {}, "manual_capture_share_default": 1.0,
        "manual_outcomes": {"capture": 0.0, "void": 0.0, "capture_failed": 0.0, "zombie": 1.0},
    })
    zombie_cfg = cfg.model_copy(update={"lifecycle": lc})
    zombies = 0
    for plan in _make_plans(zombie_cfg, merchants, card_world, n=300):
        final = {aid: evs[-1].values["status"] for aid, evs in _attempts(plan).items()}
        if "authorized" in final.values():
            zombies += 1
            assert _intent_statuses(plan)[-1] == "requires_capture"
            assert not any("amount_captured" in e.values for e in plan.events)
    assert zombies > 100


def test_rates_are_in_the_expected_range(plans):
    draws = [d for p in plans for d in p.draws]
    assert sum(d.approved for d in draws) / len(draws) == pytest.approx(0.84, abs=0.04)
    retried = sum(len(_attempts(p)) > 1 for p in plans) / len(plans)
    assert 0.05 < retried < 0.25
```

- [ ] **Step 2: Chạy test, thấy lỗi**

Run: `uv run --project simulator pytest simulator/tests/unit/test_lifecycle.py -v`
Expected: FAIL, `ModuleNotFoundError: No module named 'tohaku_sim.behavior.lifecycle'`.

- [ ] **Step 3: Tạo `simulator/src/tohaku_sim/behavior/lifecycle.py`**

```python
"""Plan the whole life of one order at creation time (docs/05 §4.3–§4.8).

simulate_order returns every insert/update the order will cause, each stamped with
its business time. The engine pushes them into the ledger; nothing here touches a DB.
When `notes` is given, every decision also appends a human-readable reason; notes never
draw random numbers, so the plan is identical with or without them (used by `trace`).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta

import numpy as np

from tohaku_sim.behavior.amounts import sample_amount
from tohaku_sim.behavior.approval import AttemptContext, amount_in_vnd, approve_probability
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.decline import declined_status, pick_authentication_failure, pick_decline
from tohaku_sim.behavior.routing import (
    auto_retry_connector,
    first_connector,
    first_routing_approach,
    manual_retry_connector,
)
from tohaku_sim.config import SimConfig
from tohaku_sim.ledger.events import Event
from tohaku_sim.rng import hyperswitch_id
from tohaku_sim.world.cards import NETWORK_LABELS, Card, CardWorld, card_payment_method_data, new_card
from tohaku_sim.world.connectors import connector_transaction_id
from tohaku_sim.world.decline_codes import DeclineCode

SESSION_MINUTES = 15


@dataclass(frozen=True)
class ApprovalDraw:
    connector: str
    p: float
    approved: bool


@dataclass
class OrderPlan:
    payment_id: str
    events: list[Event] = field(default_factory=list)
    draws: list[ApprovalDraw] = field(default_factory=list)


@dataclass(frozen=True)
class _Outcome:
    kind: str                       # approved | declined | auth_failed | abandoned | hanging
    at: datetime
    decline: DeclineCode | None = None


Notes = list[tuple[datetime, str]]


def simulate_order(
    cfg: SimConfig, card_world: CardWorld, arrival: Arrival, rng: np.random.Generator, notes: Notes | None = None,
) -> OrderPlan:
    return _OrderSim(cfg, card_world, arrival, rng, notes).run()


class _OrderSim:
    def __init__(
        self, cfg: SimConfig, card_world: CardWorld, arrival: Arrival, rng: np.random.Generator, notes: Notes | None,
    ):
        self.cfg, self.cards, self.rng, self.notes = cfg, card_world, rng, notes
        self.merchant = arrival.merchant
        self.created_at = arrival.created_at
        m = self.merchant
        self.currency = "USD" if rng.random() < m.usd_share else "VND"
        self.amount = sample_amount(rng, cfg.amounts[m.industry], self.currency)
        self.amount_vnd = amount_in_vnd(cfg.approval, self.amount, self.currency)
        lc = cfg.lifecycle
        manual_share = lc.manual_capture_share.get(m.industry, lc.manual_capture_share_default)
        self.capture_method = "manual" if rng.random() < manual_share else "automatic"
        self.payment_id = hyperswitch_id(rng, "pay")
        self.plan = OrderPlan(self.payment_id)
        self.intent_status: str | None = None
        self._note(self.created_at, f"order at {m.merchant_id} ({m.industry}): {self.amount} {self.currency}, "
                                    f"capture {self.capture_method} (manual share {manual_share:.2f})")

    def _note(self, at: datetime, text: str) -> None:
        if self.notes is not None:
            self.notes.append((at, text))

    # ---- event helpers -------------------------------------------------------------

    def _intent_key(self) -> dict[str, str]:
        return {"payment_id": self.payment_id, "merchant_id": self.merchant.merchant_id}

    def _attempt_key(self, attempt_id: str) -> dict[str, str]:
        return {"attempt_id": attempt_id, "merchant_id": self.merchant.merchant_id}

    def _emit(self, at: datetime, op: str, table: str, key: dict[str, str], values: dict) -> None:
        self.plan.events.append(Event(at, op, table, key, {**values, "modified_at": at}))

    def _set_intent(self, at: datetime, status: str, **extra) -> None:
        if status == self.intent_status and not extra:
            return
        self.intent_status = status
        self._emit(at, "update", "payment_intent", self._intent_key(), {"status": status, **extra})

    def _set_attempt(self, at: datetime, attempt_id: str, status: str, **extra) -> None:
        self._emit(at, "update", "payment_attempt", self._attempt_key(attempt_id), {"status": status, **extra})

    def _wait(self, at: datetime, timing: str) -> datetime:
        lo, hi = getattr(self.cfg.timings_s, timing)
        return at + timedelta(seconds=float(self.rng.uniform(lo, hi)))

    def _draw(self, at: datetime, ctx: AttemptContext) -> bool:
        p = approve_probability(self.cfg.approval, ctx)
        u = float(self.rng.random())
        approved = u < p
        self.plan.draws.append(ApprovalDraw(ctx.connector, p, approved))
        self._note(at, f"approval on {ctx.connector}: p={p:.3f}, draw={u:.3f} -> {'approved' if approved else 'declined'}")
        return approved

    def _three_ds_rate(self, card: Card) -> float:
        rates = self.cfg.lifecycle.three_ds_rate
        if card.network == "napas":
            return rates["napas"]
        return rates["domestic"] if card.domestic else rates["international"]

    # ---- order -----------------------------------------------------------------------

    def run(self) -> OrderPlan:
        cfg, lc, rng, m = self.cfg, self.cfg.lifecycle, self.rng, self.merchant
        card = new_card(self.cards, cfg.cards, rng, self.currency)
        t = self.created_at
        self._note(t, f"card {card.network} BIN {card.bin.bin} ({card.issuer.name}, "
                      f"{'domestic' if card.domestic else 'international'} {card.card_type})")
        self.intent_status = "requires_payment_method"
        self._emit(t, "insert", "payment_intent", self._intent_key(), {
            "status": "requires_payment_method",
            "amount": self.amount,
            "currency": self.currency,
            "created_at": t,
            "active_attempt_id": f"{self.payment_id}_1",
            "attempt_count": 1,
            "profile_id": m.profile_id,
            "fingerprint_id": card.fingerprint_id,
            "session_expiry": t + timedelta(minutes=SESSION_MINUTES),
        })
        tried: set[str] = set()
        connector = first_connector(rng, m)
        retry_type, routing = None, first_routing_approach(rng, lc)
        self._note(t, f"first connector {connector} ({routing})")
        auto_retries, after_hard = 0, False
        for attempt_no in range(1, lc.max_attempts + 1):
            tried.add(connector)
            outcome = self._attempt(t, attempt_no, connector, card, retry_type, routing, after_hard)
            if outcome.kind in ("approved", "abandoned", "hanging"):
                return self.plan
            t = outcome.at
            if attempt_no == lc.max_attempts:
                break
            if (
                outcome.kind == "declined"
                and outcome.decline.retryable
                and auto_retries < lc.max_auto_retries
                and rng.random() < lc.auto_retry_share
            ):
                nxt = auto_retry_connector(m, tried, card, cfg.approval)
                if nxt is not None:
                    self._note(t, f"{outcome.decline.code} is retryable -> PSP auto-retries on {nxt}")
                    auto_retries += 1
                    connector, retry_type, routing, after_hard = nxt, "auto_retry", "default_fallback", False
                    t = self._wait(t, "auto_retry_gap")
                    continue
            if rng.random() < lc.manual_retry_share:
                new = rng.random() < lc.manual_retry_new_card_share
                if new:
                    card = new_card(self.cards, cfg.cards, rng, self.currency)
                connector = manual_retry_connector(rng, m, connector, lc)
                self._note(t, f"customer tries again on {connector}" + (f" with a new card BIN {card.bin.bin}" if new else ""))
                retry_type, routing = "manual_retry", "rule_based_routing"
                after_hard = outcome.kind == "declined" and not outcome.decline.retryable
                t = self._wait(t, "manual_retry_gap")
                continue
            break
        self._note(t, "no retry left or customer gives up -> order fails")
        self._set_intent(self._wait(t, "give_up"), "failed")
        return self.plan

    # ---- one attempt -----------------------------------------------------------------

    def _attempt(
        self, t: datetime, attempt_no: int, connector: str, card: Card,
        retry_type: str | None, routing: str, after_hard: bool,
    ) -> _Outcome:
        cfg, lc, rng, m = self.cfg, self.cfg.lifecycle, self.rng, self.merchant
        attempt_id = f"{self.payment_id}_{attempt_no}"
        rate = self._three_ds_rate(card)
        three_ds = rng.random() < rate
        self._note(t, f"attempt {attempt_no} on {connector}: 3DS {'yes' if three_ds else 'no'} (rate {rate:.2f})")
        self._emit(t, "insert", "payment_attempt", self._attempt_key(attempt_id), {
            "payment_id": self.payment_id,
            "status": "started",
            "amount": self.amount,
            "currency": self.currency,
            "net_amount": self.amount,
            "amount_capturable": 0,
            "confirm": True,
            "connector": connector,
            "merchant_connector_id": m.mca_ids[connector],
            "profile_id": m.profile_id,
            "payment_method": "card",
            "payment_method_type": card.card_type,
            "card_network": NETWORK_LABELS[card.network],
            "payment_method_data": card_payment_method_data(card),
            "authentication_type": "three_ds" if three_ds else "no_three_ds",
            "capture_method": self.capture_method,
            "routing_approach": routing,
            "retry_type": retry_type,
            "created_at": t,
        })
        extra = {} if attempt_no == 1 else {"active_attempt_id": attempt_id, "attempt_count": attempt_no}
        self._set_intent(t, "processing", **extra)

        if three_ds:
            t = self._wait(t, "three_ds_start")
            self._set_attempt(t, attempt_id, "authentication_pending")
            self._set_intent(t, "requires_customer_action")
            if rng.random() < lc.three_ds_drop_rate:
                if rng.random() < lc.three_ds_fail_share:
                    t = self._wait(t, "three_ds_fail")
                    code = pick_authentication_failure(rng, connector)
                    self._note(t, f"3DS fails: {code.code}")
                    self._set_attempt(t, attempt_id, "authentication_failed",
                                      error_code=code.code, error_message=code.message)
                    self._set_intent(t, "requires_payment_method")
                    return _Outcome("auth_failed", t, code)
                self._note(t, "customer abandons 3DS (attempt stays authentication_pending)")
                return _Outcome("abandoned", t)
            t = self._wait(t, "otp")
            self._set_attempt(t, attempt_id, "authentication_successful")
            self._set_intent(t, "processing")

        t = self._wait(t, "to_authorizing")
        self._set_attempt(t, attempt_id, "authorizing")
        txn_id = connector_transaction_id(rng, connector)
        ctx = AttemptContext(connector, card, self.amount_vnd, t.hour, after_hard)

        if self.capture_method == "automatic" and rng.random() < lc.hanging_rate:
            t = self._wait(t, "connector_response")
            self._set_attempt(t, attempt_id, "pending", connector_transaction_id=txn_id)
            resolved = rng.random() < lc.hanging_resolved_share
            self._note(t, "connector does not answer -> attempt hangs" + ("" if resolved else " forever"))
            if resolved:
                later = self._wait(t, "hanging_resolve")
                if self._draw(later, ctx):
                    self._set_attempt(later, attempt_id, "charged")
                    self._set_intent(later, "succeeded", amount_captured=self.amount)
                else:
                    code = pick_decline(rng, cfg.declines, connector)
                    self._note(later, f"decline {code.code} [{code.group}]")
                    self._set_attempt(later, attempt_id, declined_status(rng, cfg.declines),
                                      error_code=code.code, error_message=code.message)
                    self._set_intent(later, "failed")
            return _Outcome("hanging", t)

        approved = self._draw(t, ctx)
        t = self._wait(t, "connector_response")
        if not approved:
            code = pick_decline(rng, cfg.declines, connector)
            self._note(t, f"decline {code.code} [{code.group}, {'retryable' if code.retryable else 'not retryable'}]")
            self._set_attempt(t, attempt_id, declined_status(rng, cfg.declines),
                              connector_transaction_id=txn_id, error_code=code.code, error_message=code.message)
            self._set_intent(t, "requires_payment_method")
            return _Outcome("declined", t, code)
        if self.capture_method == "automatic":
            self._set_attempt(t, attempt_id, "charged", connector_transaction_id=txn_id)
            self._set_intent(t, "succeeded", amount_captured=self.amount)
            return _Outcome("approved", t)
        self._set_attempt(t, attempt_id, "authorized", connector_transaction_id=txn_id, amount_capturable=self.amount)
        self._set_intent(t, "requires_capture")
        self._manual_capture(t, attempt_id)
        return _Outcome("approved", t)

    def _manual_capture(self, t: datetime, attempt_id: str) -> None:
        outcomes = self.cfg.lifecycle.manual_outcomes
        names = ["capture", "void", "capture_failed", "zombie"]
        w = np.array([outcomes[n] for n in names])
        choice = names[self.rng.choice(len(names), p=w / w.sum())]
        self._note(t, f"merchant's manual capture outcome: {choice}")
        if choice == "zombie":
            return                      # nobody captures or voids: attempt stays authorized (docs/05 §4.6)
        if choice == "void":
            t = self._wait(t, "void")
            self._set_attempt(t, attempt_id, "void_initiated")
            t = self._wait(t, "capture_settle")
            self._set_attempt(t, attempt_id, "voided", amount_capturable=0)
            self._set_intent(t, "cancelled")
            return
        t = self._wait(t, "manual_capture")
        self._set_attempt(t, attempt_id, "capture_initiated")
        t = self._wait(t, "capture_settle")
        if choice == "capture":
            self._set_attempt(t, attempt_id, "charged", amount_capturable=0)
            self._set_intent(t, "succeeded", amount_captured=self.amount)
        else:
            self._set_attempt(t, attempt_id, "capture_failed", amount_capturable=0)
            self._set_intent(t, "failed")
```

- [ ] **Step 4: Chạy test**

Run: `uv run --project simulator pytest simulator/tests/unit/test_lifecycle.py -v`
Expected: 11 passed. Nếu `test_rates_are_in_the_expected_range` lệch, **không** sửa ngưỡng test: kiểm lại cấu hình và `approve_probability` so với `05` §4.4.

- [ ] **Step 5: Commit**

```bash
git add simulator/src/tohaku_sim/behavior/lifecycle.py simulator/tests/unit/test_lifecycle.py
git commit -m "feat(simulator): vòng đời đơn — 3DS, retry, capture thủ công, void, zombie, attempt treo, ghi chú lý do"
```

---

### Task 11: Engine backfill

**Files:**
- Create: `simulator/src/tohaku_sim/engine.py`
- Test: `simulator/tests/unit/test_engine.py`

**Interfaces:**
- Consumes: `build_merchants` (Task 5), `build_card_world` (Task 6), `normalized_hour_factors` (Task 4), `sample_hour`, `Arrival` (Task 7), `simulate_order`, `OrderPlan` (Task 10), `EventQueue`, `Event` (Task 9), `rng_for`, `Domain` (Task 3), `vn_datetime`, `days` (Task 4).
- Produces: `@dataclass(frozen=True) World(merchants, card_world, hour_factors)`; `build_world(cfg, seed) -> World`; `class Sink(Protocol)` với `write(event: Event) -> None`, `flush() -> None`; `@dataclass RunStats(expected_orders: float, orders: int, approve_p_sum: dict[str, float], approve_n: dict[str, int])` với `add(plan)`, `expected_approve_rate() -> dict[str, float]`, `to_dict() -> dict`; `run_backfill(cfg, seed: int, start: date, end_exclusive: date, sink: Sink, on_day_done: Callable[[date], None] | None = None) -> RunStats`. Ném `ValueError` nếu cửa sổ rỗng hoặc nằm ngoài cửa sổ cấu hình.

- [ ] **Step 1: Viết test `simulator/tests/unit/test_engine.py`**

```python
from datetime import date

import pytest

from tests.conftest import SEED
from tohaku_sim.clock import vn_datetime
from tohaku_sim.engine import run_backfill


class ListSink:
    def __init__(self):
        self.events = []
        self.flushed = 0

    def write(self, event):
        self.events.append(event)

    def flush(self):
        self.flushed += 1


def _run(cfg, start, end, **kwargs):
    sink = ListSink()
    stats = run_backfill(cfg, SEED, start, end, sink, **kwargs)
    return sink, stats


@pytest.fixture(scope="module")
def one_day(cfg):
    return _run(cfg, date(2025, 10, 14), date(2025, 10, 15))


def test_run_is_deterministic(cfg, one_day):
    again, _ = _run(cfg, date(2025, 10, 14), date(2025, 10, 15))
    assert again.events == one_day[0].events


def test_events_are_ordered_and_inside_the_window(one_day):
    sink, _ = one_day
    times = [e.at for e in sink.events]
    assert times == sorted(times)
    assert vn_datetime(date(2025, 10, 14)) <= times[0]
    assert times[-1] < vn_datetime(date(2025, 10, 15))
    assert sink.flushed == 1


def test_stats_count_orders(one_day):
    sink, stats = one_day
    inserts = sum(1 for e in sink.events if e.op == "insert" and e.table == "payment_intent")
    assert stats.orders == inserts
    assert stats.orders == pytest.approx(stats.expected_orders, rel=0.10)
    assert set(stats.expected_approve_rate()) == {"kestrel", "heron", "ibis"}


def test_sub_window_reproduces_the_same_orders(cfg):
    full, _ = _run(cfg, date(2025, 10, 13), date(2025, 10, 15))
    part, _ = _run(cfg, date(2025, 10, 14), date(2025, 10, 15))
    cut = vn_datetime(date(2025, 10, 14))
    owner = {e.key["attempt_id"]: e.values["payment_id"]
             for e in full.events if e.table == "payment_attempt" and e.op == "insert"}

    def pid(e):
        return e.key["payment_id"] if e.table == "payment_intent" else owner[e.key["attempt_id"]]

    pids = {e.key["payment_id"] for e in full.events
            if e.op == "insert" and e.table == "payment_intent" and e.at >= cut}
    assert [e for e in full.events if pid(e) in pids] == part.events


@pytest.mark.parametrize(
    ("start", "end"),
    [
        (date(2025, 9, 30), date(2025, 10, 2)),
        (date(2026, 9, 30), date(2026, 10, 2)),
        (date(2025, 10, 5), date(2025, 10, 5)),
    ],
)
def test_rejects_windows_outside_config(cfg, start, end):
    with pytest.raises(ValueError, match="run window"):
        run_backfill(cfg, SEED, start, end, ListSink())


def test_progress_callback_is_called_per_day(cfg):
    seen = []
    _run(cfg, date(2025, 10, 14), date(2025, 10, 15), on_day_done=seen.append)
    assert seen == [date(2025, 10, 14)]
```

- [ ] **Step 2: Chạy test, thấy lỗi**

Run: `uv run --project simulator pytest simulator/tests/unit/test_engine.py -v`
Expected: FAIL, `ModuleNotFoundError: No module named 'tohaku_sim.engine'`.

- [ ] **Step 3: Tạo `simulator/src/tohaku_sim/engine.py`**

```python
"""Drive a backfill: arrivals -> order plans -> ledger -> sink, in simulated-time order."""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date
from typing import Protocol

from tohaku_sim.behavior.arrivals import sample_hour
from tohaku_sim.behavior.lifecycle import OrderPlan, simulate_order
from tohaku_sim.behavior.seasonality import normalized_hour_factors
from tohaku_sim.clock import days, vn_datetime
from tohaku_sim.config import SimConfig
from tohaku_sim.ledger.events import Event
from tohaku_sim.ledger.queue import EventQueue
from tohaku_sim.rng import Domain, rng_for
from tohaku_sim.world.cards import CardWorld, build_card_world
from tohaku_sim.world.merchants import Merchant, build_merchants


class Sink(Protocol):
    def write(self, event: Event) -> None: ...
    def flush(self) -> None: ...


@dataclass(frozen=True)
class World:
    merchants: list[Merchant]
    card_world: CardWorld
    hour_factors: list[float]


def build_world(cfg: SimConfig, seed: int) -> World:
    return World(
        merchants=build_merchants(cfg, seed),
        card_world=build_card_world(seed),
        hour_factors=normalized_hour_factors(cfg.seasonality.hour_factors),
    )


@dataclass
class RunStats:
    expected_orders: float = 0.0
    orders: int = 0
    approve_p_sum: dict[str, float] = field(default_factory=dict)
    approve_n: dict[str, int] = field(default_factory=dict)

    def add(self, plan: OrderPlan) -> None:
        self.orders += 1
        for d in plan.draws:
            self.approve_p_sum[d.connector] = self.approve_p_sum.get(d.connector, 0.0) + d.p
            self.approve_n[d.connector] = self.approve_n.get(d.connector, 0) + 1

    def expected_approve_rate(self) -> dict[str, float]:
        return {c: self.approve_p_sum[c] / n for c, n in self.approve_n.items()}

    def to_dict(self) -> dict:
        return {
            "orders": self.orders,
            "expected_orders": self.expected_orders,
            "expected_approve_rate": self.expected_approve_rate(),
            "approve_draws": dict(self.approve_n),
        }


def run_backfill(
    cfg: SimConfig,
    seed: int,
    start: date,
    end_exclusive: date,
    sink: Sink,
    on_day_done: Callable[[date], None] | None = None,
) -> RunStats:
    if not (cfg.window_start <= start < end_exclusive <= cfg.window_end_exclusive):
        raise ValueError(
            f"run window {start}..{end_exclusive} must be non-empty and inside "
            f"{cfg.window_start}..{cfg.window_end_exclusive}"
        )
    world = build_world(cfg, seed)
    queue = EventQueue()
    stats = RunStats()
    for d in days(start, end_exclusive):
        for h in range(24):
            arrivals, expected = sample_hour(cfg, world.merchants, world.hour_factors, seed, vn_datetime(d, h))
            stats.expected_orders += expected
            for arrival in arrivals:
                for event in queue.pop_until(arrival.created_at):
                    sink.write(event)
                rng = rng_for(seed, Domain.ORDER, arrival.hour_index, arrival.k)
                plan = simulate_order(cfg, world.card_world, arrival, rng)
                stats.add(plan)
                for event in plan.events:
                    queue.push(event)
        if on_day_done is not None:
            on_day_done(d)
    # Events after the window end belong to the future: they are not written (slice 2 adds resume).
    for event in queue.pop_before(vn_datetime(end_exclusive)):
        sink.write(event)
    sink.flush()
    return stats
```

- [ ] **Step 4: Chạy test**

Run: `uv run --project simulator pytest simulator/tests/unit/test_engine.py -v`
Expected: 8 passed.

- [ ] **Step 5: Chạy toàn bộ unit test**

Run: `uv run --project simulator pytest simulator/tests/unit -v`
Expected: tất cả pass.

- [ ] **Step 6: Commit**

```bash
git add simulator/src/tohaku_sim/engine.py simulator/tests/unit/test_engine.py
git commit -m "feat(simulator): engine backfill theo đồng hồ mô phỏng, tái lập theo cửa sổ con"
```

---

### Task 12: Ghi vào Postgres và file đáp án

**Files:**
- Create: `simulator/src/tohaku_sim/writers/__init__.py` (rỗng), `simulator/src/tohaku_sim/writers/postgres.py`, `simulator/src/tohaku_sim/writers/answers.py`, `simulator/tests/integration/__init__.py` (rỗng), `simulator/tests/integration/conftest.py`
- Test: `simulator/tests/integration/test_postgres_sink.py`, `simulator/tests/unit/test_answers.py`

**Interfaces:**
- Consumes: `Event` (Task 9), `to_db_timestamp` (Task 4), `run_backfill`, `RunStats` (Task 11), `simulate_order` (Task 10), `CardWorld` (Task 6), `SimConfig` (Task 2), `__version__` (Task 1).
- Produces: `ENUM_CASTS: dict[tuple[str, str], str]`; `build_statement(event: Event) -> tuple[sql.Composed, list]`; `class PostgresSink(conn: psycopg.Connection, batch_size: int = 5000)` cài `Sink`; `count_rows(conn) -> dict[str, int]`; `truncate(conn) -> None`; `TABLES = ("payment_intent", "payment_attempt")`. `write_answers(answers_dir: Path, cfg, seed: int, run_from: date, run_to_exclusive: date, stats: RunStats, card_world: CardWorld) -> None` tạo `run_info.csv`, `expected_stats.json`, `bins.csv`. Fixture tích hợp `pg_dsn` (chỉ chấp nhận DB tên `*_test`) và `pg`.

- [ ] **Step 1: Tạo `simulator/tests/integration/conftest.py`**

```python
import os

import psycopg
import pytest

from tohaku_sim.writers.postgres import truncate


@pytest.fixture
def pg_dsn() -> str:
    dsn = os.environ.get("TOHAKU_TEST_OLTP_DSN")
    if not dsn:
        pytest.skip("TOHAKU_TEST_OLTP_DSN not set; see simulator/README.md")
    with psycopg.connect(dsn) as conn:
        dbname = conn.info.dbname
        if not dbname.endswith("_test"):
            pytest.fail(f"refusing to wipe database {dbname!r}: tests need a database named *_test")
        truncate(conn)
    return dsn


@pytest.fixture
def pg(pg_dsn):
    with psycopg.connect(pg_dsn) as conn:
        yield conn
```

- [ ] **Step 2: Viết test `simulator/tests/integration/test_postgres_sink.py`**

```python
from datetime import date, datetime, timedelta

import numpy as np
import pytest

from tests.conftest import SEED
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.lifecycle import simulate_order
from tohaku_sim.clock import vn_datetime
from tohaku_sim.engine import run_backfill
from tohaku_sim.writers.postgres import PostgresSink, build_statement, count_rows

pytestmark = pytest.mark.integration


def test_one_order_round_trips(pg, cfg, merchants, card_world):
    arrival = Arrival(0, 0, vn_datetime(date(2025, 10, 14), 20) + timedelta(minutes=15), merchants[0])
    plan = simulate_order(cfg, card_world, arrival, np.random.default_rng([SEED, 0]))
    sink = PostgresSink(pg)
    for event in plan.events:
        sink.write(event)
    sink.flush()

    status, created_at, attempt_count, active = pg.execute(
        "SELECT status::text, created_at, attempt_count, active_attempt_id FROM payment_intent WHERE payment_id = %s",
        [plan.payment_id],
    ).fetchone()
    intent_statuses = [e.values["status"] for e in plan.events if e.table == "payment_intent"]
    n_attempts = len({e.key["attempt_id"] for e in plan.events if e.table == "payment_attempt"})
    assert status == intent_statuses[-1]
    assert created_at == datetime(2025, 10, 14, 13, 15)          # 20:15 VN stored as 13:15 UTC
    assert attempt_count == n_attempts
    assert active == f"{plan.payment_id}_{n_attempts}"

    pmd = pg.execute(
        "SELECT payment_method_data FROM payment_attempt WHERE attempt_id = %s", [f"{plan.payment_id}_1"]
    ).fetchone()[0]
    assert pmd["card"]["card_isin"] in {b.bin for b in card_world.bins}


def test_enum_columns_are_cast(pg, cfg, merchants, card_world):
    arrival = Arrival(0, 0, vn_datetime(date(2025, 10, 14), 20), merchants[0])
    plan = simulate_order(cfg, card_world, arrival, np.random.default_rng([SEED, 1]))
    attempt_insert = next(e for e in plan.events if e.op == "insert" and e.table == "payment_attempt")
    rendered = build_statement(attempt_insert)[0].as_string(pg)
    for enum in ('"AttemptStatus"', '"Currency"', '"AuthenticationType"', '"CaptureMethod"', '"RoutingApproach"'):
        assert f"::{enum}" in rendered


def test_one_day_backfill_row_counts(pg, cfg):
    stats = run_backfill(cfg, SEED, date(2025, 10, 14), date(2025, 10, 15), PostgresSink(pg))
    counts = count_rows(pg)
    assert counts["payment_intent"] == stats.orders
    assert counts["payment_attempt"] >= stats.orders
```

- [ ] **Step 3: Viết test `simulator/tests/unit/test_answers.py`**

```python
import csv
import json
from datetime import date

import pytest

from tests.conftest import SEED
from tohaku_sim.engine import RunStats
from tohaku_sim.writers.answers import write_answers


def test_write_answers(tmp_path, cfg, card_world):
    stats = RunStats(expected_orders=2990.5, orders=3001, approve_p_sum={"kestrel": 8.6}, approve_n={"kestrel": 10})
    write_answers(tmp_path, cfg, SEED, date(2025, 10, 14), date(2025, 10, 15), stats, card_world)

    with open(tmp_path / "run_info.csv", encoding="utf-8") as f:
        (row,) = list(csv.DictReader(f))
    assert row["seed"] == "42"
    assert row["config_hash"] == cfg.config_hash()
    assert row["generator_version"] == "0.1.0"
    assert (row["run_from"], row["run_to_exclusive"]) == ("2025-10-14", "2025-10-15")

    expected = json.loads((tmp_path / "expected_stats.json").read_text(encoding="utf-8"))
    assert expected["orders"] == 3001
    assert expected["expected_approve_rate"]["kestrel"] == pytest.approx(0.86)

    with open(tmp_path / "bins.csv", encoding="utf-8") as f:
        assert {r["bin"] for r in csv.DictReader(f)} == {b.bin for b in card_world.bins}
```

- [ ] **Step 4: Chạy test, thấy lỗi**

Run: `TOHAKU_TEST_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/oltp_test uv run --project simulator pytest simulator/tests/integration/test_postgres_sink.py simulator/tests/unit/test_answers.py -v`
Expected: FAIL, `ModuleNotFoundError: No module named 'tohaku_sim.writers'`.

- [ ] **Step 5: Tạo `simulator/src/tohaku_sim/writers/__init__.py` (rỗng) và `simulator/src/tohaku_sim/writers/postgres.py`**

```python
"""Write ledger events into the Hyperswitch OLTP schema: one SQL statement per event.

Each update stays a separate statement so CDC sees every state change (docs/05 §13.1).
Statements are committed in batches for speed.
"""
from __future__ import annotations

from datetime import datetime
from functools import cache

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from tohaku_sim.clock import to_db_timestamp
from tohaku_sim.ledger.events import Event

TABLES = ("payment_intent", "payment_attempt")

ENUM_CASTS: dict[tuple[str, str], str] = {
    ("payment_intent", "status"): "IntentStatus",
    ("payment_intent", "currency"): "Currency",
    ("payment_attempt", "status"): "AttemptStatus",
    ("payment_attempt", "currency"): "Currency",
    ("payment_attempt", "authentication_type"): "AuthenticationType",
    ("payment_attempt", "capture_method"): "CaptureMethod",
    ("payment_attempt", "routing_approach"): "RoutingApproach",
}


def _adapt(value: object) -> object:
    if isinstance(value, datetime):
        return to_db_timestamp(value)
    if isinstance(value, dict):
        return Jsonb(value)
    return value


def _placeholder(table: str, column: str) -> sql.Composable:
    enum = ENUM_CASTS.get((table, column))
    return sql.SQL("%s") if enum is None else sql.SQL("%s::") + sql.Identifier(enum)


@cache
def _insert_sql(table: str, columns: tuple[str, ...]) -> sql.Composed:
    return sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        sql.Identifier(table),
        sql.SQL(", ").join(map(sql.Identifier, columns)),
        sql.SQL(", ").join(_placeholder(table, c) for c in columns),
    )


@cache
def _update_sql(table: str, columns: tuple[str, ...], keys: tuple[str, ...]) -> sql.Composed:
    return sql.SQL("UPDATE {} SET {} WHERE {}").format(
        sql.Identifier(table),
        sql.SQL(", ").join(sql.SQL("{} = ").format(sql.Identifier(c)) + _placeholder(table, c) for c in columns),
        sql.SQL(" AND ").join(sql.SQL("{} = %s").format(sql.Identifier(k)) for k in keys),
    )


def build_statement(event: Event) -> tuple[sql.Composed, list]:
    if event.op == "insert":
        row = {**event.key, **event.values}
        columns = tuple(row)
        return _insert_sql(event.table, columns), [_adapt(row[c]) for c in columns]
    columns, keys = tuple(event.values), tuple(event.key)
    params = [_adapt(event.values[c]) for c in columns] + [event.key[k] for k in keys]
    return _update_sql(event.table, columns, keys), params


class PostgresSink:
    def __init__(self, conn: psycopg.Connection, batch_size: int = 5000) -> None:
        self._conn = conn
        self._batch_size = batch_size
        self._pending = 0

    def write(self, event: Event) -> None:
        statement, params = build_statement(event)
        self._conn.execute(statement, params)
        self._pending += 1
        if self._pending >= self._batch_size:
            self.flush()

    def flush(self) -> None:
        self._conn.commit()
        self._pending = 0


def count_rows(conn: psycopg.Connection) -> dict[str, int]:
    return {
        t: conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(t))).fetchone()[0]
        for t in TABLES
    }


def truncate(conn: psycopg.Connection) -> None:
    conn.execute("TRUNCATE payment_intent, payment_attempt")
    conn.commit()
```

- [ ] **Step 6: Tạo `simulator/src/tohaku_sim/writers/answers.py`**

```python
"""Answer files for the checking step (docs/05 §14). The data platform never reads this directory."""
from __future__ import annotations

import csv
import json
from datetime import date
from pathlib import Path

from tohaku_sim import __version__
from tohaku_sim.config import SimConfig
from tohaku_sim.engine import RunStats
from tohaku_sim.world.cards import CardWorld


def write_answers(
    answers_dir: Path,
    cfg: SimConfig,
    seed: int,
    run_from: date,
    run_to_exclusive: date,
    stats: RunStats,
    card_world: CardWorld,
) -> None:
    answers_dir.mkdir(parents=True, exist_ok=True)
    with open(answers_dir / "run_info.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["seed", "config_hash", "generator_version", "window_start", "window_end_exclusive",
                         "run_from", "run_to_exclusive", "orders"])
        writer.writerow([seed, cfg.config_hash(), __version__, cfg.window_start, cfg.window_end_exclusive,
                         run_from, run_to_exclusive, stats.orders])
    (answers_dir / "expected_stats.json").write_text(
        json.dumps(stats.to_dict(), indent=2, sort_keys=True), encoding="utf-8"
    )
    with open(answers_dir / "bins.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["bin", "issuer_id", "issuer_name", "country", "network"])
        for b in card_world.bins:
            writer.writerow([b.bin, b.issuer.issuer_id, b.issuer.name, b.issuer.country, b.network])
```

- [ ] **Step 7: Chạy test**

Run: `TOHAKU_TEST_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/oltp_test uv run --project simulator pytest simulator/tests/integration/test_postgres_sink.py simulator/tests/unit/test_answers.py -v`
Expected: 4 passed. Nếu Postgres báo lỗi kiểu, ví dụ `column "status" is of type "AttemptStatus" but expression is of type text`, kiểm lại `ENUM_CASTS`.

- [ ] **Step 8: Commit**

```bash
git add simulator/src/tohaku_sim/writers simulator/tests/integration simulator/tests/unit/test_answers.py
git commit -m "feat(simulator): ghi sự kiện vào Postgres và xuất file đáp án"
```

---

### Task 13: Tự kiểm tra và CLI

**Files:**
- Create: `simulator/src/tohaku_sim/checks/__init__.py` (rỗng), `simulator/src/tohaku_sim/checks/report.py`, `simulator/src/tohaku_sim/cli.py`
- Modify: `simulator/README.md` (thêm phần "Chạy")
- Test: `simulator/tests/integration/test_cli.py`

**Interfaces:**
- Consumes: `load_config`, `DEFAULT_CONFIG_PATH` (Task 2); `run_backfill`, `build_world` (Task 11); `PostgresSink`, `count_rows`, `truncate` (Task 12); `write_answers` (Task 12).
- Produces: `@dataclass(frozen=True) CheckResult(name: str, expected: float, actual: float, tolerance: float)` có property `passed`; `run_checks(conn, cfg, answers_dir: Path) -> list[CheckResult]`; `format_report(results) -> str`. `main(argv: list[str] | None = None) -> int` với lệnh `backfill` (exit 0 khi xong; 2 khi DB không rỗng mà thiếu `--truncate`; `SystemExit(2)` khi tham số sai) và `check` (exit 0 khi mọi kiểm tra đạt, 1 khi có kiểm tra không đạt).

- [ ] **Step 1: Viết test `simulator/tests/integration/test_cli.py`**

```python
import pytest

from tohaku_sim.cli import main
from tohaku_sim.writers.postgres import count_rows

pytestmark = pytest.mark.integration


def test_one_week_backfill_then_check_passes(pg_dsn, tmp_path, capsys):
    rc = main(["backfill", "--dsn", pg_dsn, "--from", "2025-10-13", "--to", "2025-10-20",
               "--answers-dir", str(tmp_path), "--truncate"])
    assert rc == 0
    assert {p.name for p in tmp_path.iterdir()} == {"run_info.csv", "expected_stats.json", "bins.csv"}
    rc = main(["check", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)])
    out = capsys.readouterr().out
    assert rc == 0, out
    assert "FAIL" not in out


def test_backfill_refuses_a_non_empty_database(pg, pg_dsn, tmp_path, capsys):
    args = ["backfill", "--dsn", pg_dsn, "--from", "2025-10-14", "--to", "2025-10-15", "--answers-dir", str(tmp_path)]
    assert main(args) == 0
    before = count_rows(pg)
    assert main(args) == 2
    assert "--truncate" in capsys.readouterr().err
    assert count_rows(pg) == before


def test_check_fails_when_a_full_card_number_appears(pg, pg_dsn, tmp_path, capsys):
    assert main(["backfill", "--dsn", pg_dsn, "--from", "2025-10-14", "--to", "2025-10-15",
                 "--answers-dir", str(tmp_path)]) == 0
    pg.execute(
        "UPDATE payment_attempt SET payment_method_data = jsonb_set(payment_method_data, '{card,note}', "
        "'\"4111111111111111\"') WHERE attempt_id = (SELECT min(attempt_id) FROM payment_attempt)"
    )
    pg.commit()
    assert main(["check", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)]) == 1
    assert "FAIL  full_card_numbers" in capsys.readouterr().out


@pytest.mark.parametrize(("start", "end"), [("2025-09-30", "2025-10-02"), ("2025-10-05", "2025-10-05")])
def test_backfill_rejects_bad_windows(pg_dsn, tmp_path, start, end):
    with pytest.raises(SystemExit) as exc:
        main(["backfill", "--dsn", pg_dsn, "--from", start, "--to", end, "--answers-dir", str(tmp_path)])
    assert exc.value.code == 2


def test_backfill_requires_a_dsn(monkeypatch, tmp_path):
    monkeypatch.delenv("TOHAKU_OLTP_DSN", raising=False)
    with pytest.raises(SystemExit) as exc:
        main(["backfill", "--answers-dir", str(tmp_path)])
    assert exc.value.code == 2
```

- [ ] **Step 2: Chạy test, thấy lỗi**

Run: `TOHAKU_TEST_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/oltp_test uv run --project simulator pytest simulator/tests/integration/test_cli.py -v`
Expected: FAIL, `ModuleNotFoundError: No module named 'tohaku_sim.cli'`.

- [ ] **Step 3: Tạo `simulator/src/tohaku_sim/checks/__init__.py` (rỗng) và `simulator/src/tohaku_sim/checks/report.py`**

```python
"""Self-checks on generated data (docs/05 §15), the subset that applies to slice 1."""
from __future__ import annotations

import csv
import json
from dataclasses import dataclass
from pathlib import Path

import psycopg

from tohaku_sim.config import SimConfig

APPROVED = ["charged", "authorized", "capture_initiated", "capture_failed", "void_initiated", "voided"]
DECLINED = ["failure", "authorization_failed"]
NETWORK_FROM_LABEL = {"Visa": "visa", "Mastercard": "mastercard", "JCB": "jcb", "Napas": "napas"}


@dataclass(frozen=True)
class CheckResult:
    name: str
    expected: float
    actual: float
    tolerance: float

    @property
    def passed(self) -> bool:
        return abs(self.actual - self.expected) <= self.tolerance


def _shares(counts: dict[str, int]) -> dict[str, float]:
    total = sum(counts.values())
    return {k: n / total for k, n in counts.items()} if total else {}


def _share_checks(prefix: str, actual: dict[str, float], expected: dict[str, float], tol: float) -> list[CheckResult]:
    return [CheckResult(f"{prefix}:{k}", v, actual.get(k, 0.0), tol) for k, v in sorted(expected.items())]


def run_checks(conn: psycopg.Connection, cfg: SimConfig, answers_dir: Path) -> list[CheckResult]:
    stats = json.loads((answers_dir / "expected_stats.json").read_text(encoding="utf-8"))
    tol = cfg.checks
    results = []

    orders = conn.execute("SELECT count(*) FROM payment_intent").fetchone()[0]
    expected_orders = stats["expected_orders"]
    results.append(CheckResult("orders", expected_orders, orders, tol.orders_rel_tolerance * expected_orders))

    currencies = dict(conn.execute("SELECT currency::text, count(*) FROM payment_intent GROUP BY 1").fetchall())
    results += _share_checks("currency_share", _shares(currencies), tol.currency_shares, tol.share_tolerance)

    by_connector: dict[str, int] = {}
    by_network: dict[str, int] = {}
    for connector, label, n in conn.execute(
        "SELECT connector, card_network, count(*) FROM payment_attempt "
        "WHERE attempt_id = payment_id || '_1' GROUP BY 1, 2"
    ).fetchall():
        by_connector[connector] = by_connector.get(connector, 0) + n
        network = NETWORK_FROM_LABEL[label]
        by_network[network] = by_network.get(network, 0) + n
    results += _share_checks("connector_first_share", _shares(by_connector), tol.connector_first_shares,
                             tol.share_tolerance)
    results += _share_checks("network_share", _shares(by_network), tol.network_shares, tol.share_tolerance)

    for connector, approved, declined in sorted(conn.execute(
        "SELECT connector, count(*) FILTER (WHERE status::text = ANY(%s)), "
        "count(*) FILTER (WHERE status::text = ANY(%s)) FROM payment_attempt GROUP BY connector",
        [APPROVED, DECLINED],
    ).fetchall()):
        if approved + declined:
            results.append(CheckResult(f"approve_rate:{connector}", stats["expected_approve_rate"][connector],
                                       approved / (approved + declined), tol.approve_tolerance))

    with open(answers_dir / "bins.csv", encoding="utf-8") as f:
        known = {row["bin"] for row in csv.DictReader(f)}
    seen = {r[0] for r in conn.execute(
        "SELECT DISTINCT payment_method_data -> 'card' ->> 'card_isin' FROM payment_attempt").fetchall()}
    results.append(CheckResult("unknown_bins", 0, len(seen - known), 0))
    full_numbers = conn.execute(
        "SELECT count(*) FROM payment_attempt WHERE payment_method_data::text ~ '[0-9]{12,}'").fetchone()[0]
    results.append(CheckResult("full_card_numbers", 0, full_numbers, 0))
    return results


def format_report(results: list[CheckResult]) -> str:
    lines = [f"{'':5} {'check':32} {'expected':>12} {'actual':>12} {'tolerance':>10}"]
    for r in results:
        lines.append(f"{'PASS' if r.passed else 'FAIL':5} {r.name:32} {r.expected:12.4f} {r.actual:12.4f} {r.tolerance:10.4f}")
    return "\n".join(lines)
```

- [ ] **Step 4: Tạo `simulator/src/tohaku_sim/cli.py`**

```python
"""Command line: `tohaku-sim backfill` and `tohaku-sim check`."""
from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import date
from pathlib import Path

import psycopg

from tohaku_sim.checks.report import format_report, run_checks
from tohaku_sim.config import DEFAULT_CONFIG_PATH, load_config
from tohaku_sim.engine import build_world, run_backfill
from tohaku_sim.writers.answers import write_answers
from tohaku_sim.writers.postgres import PostgresSink, count_rows, truncate


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="tohaku-sim", description="Fake data generator for the tohaku PSP POC.")
    sub = parser.add_subparsers(dest="command", required=True)

    def common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--config", type=Path, default=DEFAULT_CONFIG_PATH)
        p.add_argument("--dsn", default=os.environ.get("TOHAKU_OLTP_DSN"),
                       help="Postgres DSN of the OLTP (default: $TOHAKU_OLTP_DSN)")
        p.add_argument("--answers-dir", type=Path, default=Path(".data/answers"))

    backfill = sub.add_parser("backfill", help="Generate history for a window into the OLTP")
    common(backfill)
    backfill.add_argument("--seed", type=int, default=42)
    backfill.add_argument("--from", dest="run_from", type=date.fromisoformat, help="first day (default: window start)")
    backfill.add_argument("--to", dest="run_to", type=date.fromisoformat, help="day after the last (default: window end)")
    backfill.add_argument("--truncate", action="store_true", help="empty the OLTP tables first")

    check = sub.add_parser("check", help="Self-check generated data against the configuration")
    common(check)
    return parser


def _backfill(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    cfg = load_config(args.config)
    run_from = args.run_from or cfg.window_start
    run_to = args.run_to or cfg.window_end_exclusive
    if not (cfg.window_start <= run_from < run_to <= cfg.window_end_exclusive):
        parser.error(f"--from/--to must be non-empty and inside {cfg.window_start}..{cfg.window_end_exclusive}")
    with psycopg.connect(args.dsn) as conn:
        counts = count_rows(conn)
        if any(counts.values()):
            if not args.truncate:
                print(f"OLTP is not empty ({counts}); rerun with --truncate to regenerate from scratch",
                      file=sys.stderr)
                return 2
            truncate(conn)
        started = time.monotonic()
        with conn.pipeline():
            stats = run_backfill(cfg, args.seed, run_from, run_to, PostgresSink(conn),
                                 on_day_done=lambda d: print(f"done {d}", file=sys.stderr, flush=True))
    write_answers(args.answers_dir, cfg, args.seed, run_from, run_to, stats, build_world(cfg, args.seed).card_world)
    print(f"backfill {run_from}..{run_to}: {stats.orders} orders in {time.monotonic() - started:.0f}s")
    return 0


def _check(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    with psycopg.connect(args.dsn) as conn:
        results = run_checks(conn, cfg, args.answers_dir)
    print(format_report(results))
    return 0 if all(r.passed for r in results) else 1


def main(argv: list[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    if not args.dsn:
        parser.error("no database: pass --dsn or set TOHAKU_OLTP_DSN")
    if args.command == "backfill":
        return _backfill(args, parser)
    return _check(args)


if __name__ == "__main__":
    sys.exit(main())
```

- [ ] **Step 5: Chạy test**

Run: `TOHAKU_TEST_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/oltp_test uv run --project simulator pytest simulator/tests/integration/test_cli.py -v`
Expected: 6 passed. Nếu `test_one_week_backfill_then_check_passes` có dòng FAIL, đọc bảng in ra: lệch tỷ trọng là lỗi cấu hình hoặc sinh dữ liệu, **không** nới ngưỡng.

- [ ] **Step 6: Thêm phần "Chạy" vào `simulator/README.md`** (sau phần Setup)

````markdown
## Chạy

```bash
export TOHAKU_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/oltp
uv run --project simulator tohaku-sim backfill --from 2025-10-13 --to 2025-10-20   # thử 1 tuần
uv run --project simulator tohaku-sim check
uv run --project simulator tohaku-sim backfill --truncate                           # đủ 12 tháng, sinh lại từ đầu
```

- `backfill` từ chối chạy nếu OLTP đã có dữ liệu; thêm `--truncate` để sinh lại từ đầu. Cùng `--seed` và cùng cấu hình thì ra cùng dữ liệu.
- `--to` là ngày **sau** ngày cuối. Sự kiện rơi sau `--to` (ví dụ capture thủ công vài ngày sau) không được ghi.
- Đáp án ghi vào `.data/answers/` (`run_info.csv`, `expected_stats.json`, `bins.csv`). Nền tảng dữ liệu không bao giờ đọc thư mục này.
- `check` in bảng PASS/FAIL theo `docs/05` §15; exit code 1 nếu có kiểm tra không đạt.
````

- [ ] **Step 7: Chạy toàn bộ test**

Run: `TOHAKU_TEST_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/oltp_test uv run --project simulator pytest simulator/tests -v`
Expected: tất cả pass, không có test bị skip.

- [ ] **Step 8: Commit**

```bash
git add simulator/src/tohaku_sim/checks simulator/src/tohaku_sim/cli.py simulator/tests/integration/test_cli.py simulator/README.md
git commit -m "feat(simulator): CLI backfill/check và tự kiểm tra theo 05 §15"
```

---

### Task 14: Nhánh vòng đời, đơn mẫu và chỉ mục đơn

Spec §6.4. Mỗi đơn được gán một nhánh; đơn đầu tiên của mỗi nhánh thành đơn mẫu; mọi đơn được ghi vào chỉ mục để `trace` (Task 15) tìm lại.

**Files:**
- Create: `simulator/src/tohaku_sim/behavior/paths.py`
- Modify: `simulator/src/tohaku_sim/engine.py`, `simulator/src/tohaku_sim/writers/answers.py`, `simulator/src/tohaku_sim/cli.py`, `simulator/tests/unit/test_answers.py`, `simulator/tests/integration/test_cli.py`
- Test: `simulator/tests/unit/test_paths.py`, `simulator/tests/unit/test_engine.py` (thêm test)

**Interfaces:**
- Consumes: `OrderPlan`, `simulate_order` (Task 10); `RunStats`, `run_backfill` (Task 11); `write_answers` (Task 12); CLI (Task 13).
- Produces: `PATHS: tuple[str, ...]` (13 nhánh, đúng thứ tự spec §6.4); `classify(plan: OrderPlan) -> str`. `RunStats` có thêm `paths: dict[str, int]`, `demo: dict[str, dict[str, str]]` (nhánh → `payment_id`, `created_at`, `merchant_id`); `RunStats.add(plan, arrival) -> str` trả về nhánh; `to_dict()` có thêm khóa `paths`, `demo_orders`. `run_backfill(..., on_order: Callable[[Arrival, OrderPlan, str], None] | None = None)`. `class OrdersIndex(answers_dir: Path)` (context manager, `add(arrival, plan, path)`, hằng `FILE = "orders_index.csv.gz"`). `write_answers` ghi thêm `demo_orders.csv`.

- [ ] **Step 1: Viết test `simulator/tests/unit/test_paths.py`**

```python
from datetime import date, timedelta

import numpy as np
import pytest

from tests.conftest import SEED
from tohaku_sim.behavior.arrivals import Arrival
from tohaku_sim.behavior.lifecycle import simulate_order
from tohaku_sim.behavior.paths import PATHS, classify
from tohaku_sim.clock import vn_datetime

T0 = vn_datetime(date(2025, 10, 14), 20)


@pytest.fixture(scope="module")
def plans(cfg, merchants, card_world):
    return [
        simulate_order(cfg, card_world, Arrival(0, i, T0 + timedelta(seconds=i), merchants[i % len(merchants)]),
                       np.random.default_rng([SEED, i]))
        for i in range(3000)
    ]


def test_there_are_thirteen_paths():
    assert len(PATHS) == len(set(PATHS)) == 13


def test_every_plan_gets_a_known_path(plans):
    assert all(classify(p) in PATHS for p in plans)


def test_common_paths_appear(plans):
    seen = {classify(p) for p in plans}
    assert {
        "success_no_3ds", "success_3ds", "auto_retry_rescued", "manual_retry_rescued", "declined_gave_up",
        "three_ds_failed", "three_ds_abandoned", "manual_capture", "voided", "zombie_auth",
    } <= seen


def test_path_matches_the_final_attempt(plans):
    for plan in plans:
        last_attempt = [e for e in plan.events if e.table == "payment_attempt"][-1].key["attempt_id"]
        final = [e.values["status"] for e in plan.events
                 if e.table == "payment_attempt" and e.key["attempt_id"] == last_attempt][-1]
        path = classify(plan)
        if path == "zombie_auth":
            assert final == "authorized"
        if path.endswith("_rescued"):
            assert final == "charged" and last_attempt.endswith(("_2", "_3"))
        if path in ("success_no_3ds", "success_3ds", "manual_capture"):
            assert final == "charged" and last_attempt.endswith("_1")
```

- [ ] **Step 2: Thêm test vào cuối `simulator/tests/unit/test_engine.py`**

```python
def test_paths_and_demo_orders(cfg):
    seen = []
    stats = run_backfill(cfg, SEED, date(2025, 10, 14), date(2025, 10, 15), ListSink(),
                         on_order=lambda a, p, path: seen.append((a.created_at, p.payment_id, path)))
    assert len(seen) == stats.orders == sum(stats.paths.values())
    assert set(stats.demo) == set(stats.paths)
    for path, demo in stats.demo.items():
        first = min((t, pid) for t, pid, p in seen if p == path)
        assert demo["payment_id"] == first[1]
    assert stats.to_dict()["paths"] == stats.paths
```

- [ ] **Step 3: Sửa `simulator/tests/unit/test_answers.py`** — thêm `demo` vào `RunStats` và kiểm hai file mới. Thay toàn bộ file bằng:

```python
import csv
import gzip
import json
from datetime import date

import pytest

from tests.conftest import SEED
from tohaku_sim.engine import RunStats, run_backfill
from tohaku_sim.writers.answers import OrdersIndex, write_answers


class _NullSink:
    def write(self, event):
        pass

    def flush(self):
        pass


def test_write_answers(tmp_path, cfg, card_world):
    stats = RunStats(
        expected_orders=2990.5, orders=3001, approve_p_sum={"kestrel": 8.6}, approve_n={"kestrel": 10},
        paths={"zombie_auth": 2, "success_3ds": 5},
        demo={
            "zombie_auth": {"payment_id": "pay_z", "created_at": "2025-10-14T08:00:00+07:00", "merchant_id": "m_01"},
            "success_3ds": {"payment_id": "pay_s", "created_at": "2025-10-14T07:00:00+07:00", "merchant_id": "m_02"},
        },
    )
    write_answers(tmp_path, cfg, SEED, date(2025, 10, 14), date(2025, 10, 15), stats, card_world)

    with open(tmp_path / "run_info.csv", encoding="utf-8") as f:
        (row,) = list(csv.DictReader(f))
    assert row["seed"] == "42"
    assert row["config_hash"] == cfg.config_hash()
    assert row["generator_version"] == "0.1.0"
    assert (row["run_from"], row["run_to_exclusive"]) == ("2025-10-14", "2025-10-15")

    expected = json.loads((tmp_path / "expected_stats.json").read_text(encoding="utf-8"))
    assert expected["orders"] == 3001
    assert expected["expected_approve_rate"]["kestrel"] == pytest.approx(0.86)
    assert expected["paths"] == {"zombie_auth": 2, "success_3ds": 5}

    with open(tmp_path / "bins.csv", encoding="utf-8") as f:
        assert {r["bin"] for r in csv.DictReader(f)} == {b.bin for b in card_world.bins}

    with open(tmp_path / "demo_orders.csv", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert [(r["path"], r["payment_id"]) for r in rows] == [("success_3ds", "pay_s"), ("zombie_auth", "pay_z")]


def test_orders_index_lists_every_order(tmp_path, cfg):
    with OrdersIndex(tmp_path) as index:
        stats = run_backfill(cfg, SEED, date(2025, 10, 14), date(2025, 10, 15), _NullSink(), on_order=index.add)
    with gzip.open(tmp_path / OrdersIndex.FILE, "rt", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == stats.orders
    assert len({r["payment_id"] for r in rows}) == stats.orders
    assert set(rows[0]) == {"payment_id", "hour_index", "k", "path"}
```

- [ ] **Step 4: Chạy test, thấy lỗi**

Run: `uv run --project simulator pytest simulator/tests/unit/test_paths.py simulator/tests/unit/test_engine.py simulator/tests/unit/test_answers.py -v`
Expected: FAIL, `ModuleNotFoundError: No module named 'tohaku_sim.behavior.paths'`.

- [ ] **Step 5: Tạo `simulator/src/tohaku_sim/behavior/paths.py`**

```python
"""Name the lifecycle path an order took (spec §6.4, docs/05 §4.6–§4.8).

The path is decided by the order's last attempt. It is generator-side metadata for demo
picks, trace and the summary; it is never written to the OLTP.
"""
from __future__ import annotations

from tohaku_sim.behavior.lifecycle import OrderPlan

PATHS = (
    "success_no_3ds",
    "success_3ds",
    "auto_retry_rescued",
    "manual_retry_rescued",
    "declined_gave_up",
    "three_ds_failed",
    "three_ds_abandoned",
    "manual_capture",
    "voided",
    "capture_failed",
    "zombie_auth",
    "hanging_resolved",
    "hanging_forever",
)

_BY_FINAL_STATUS = {
    "authentication_pending": "three_ds_abandoned",
    "authentication_failed": "three_ds_failed",
    "authorized": "zombie_auth",
    "voided": "voided",
    "capture_failed": "capture_failed",
}


def classify(plan: OrderPlan) -> str:
    attempts: dict[str, list] = {}
    for e in plan.events:
        if e.table == "payment_attempt":
            attempts.setdefault(e.key["attempt_id"], []).append(e)
    last = list(attempts.values())[-1]
    inserted = last[0].values
    statuses = [e.values["status"] for e in last]
    final = statuses[-1]
    if "pending" in statuses:
        return "hanging_forever" if final == "pending" else "hanging_resolved"
    if final in _BY_FINAL_STATUS:
        return _BY_FINAL_STATUS[final]
    if final == "charged":
        if len(attempts) > 1:
            return "auto_retry_rescued" if inserted["retry_type"] == "auto_retry" else "manual_retry_rescued"
        if inserted["capture_method"] == "manual":
            return "manual_capture"
        return "success_3ds" if inserted["authentication_type"] == "three_ds" else "success_no_3ds"
    return "declined_gave_up"
```

- [ ] **Step 6: Sửa `simulator/src/tohaku_sim/engine.py`**

Thêm import:

```python
from tohaku_sim.behavior.arrivals import Arrival, sample_hour
from tohaku_sim.behavior.paths import classify
```

(thay dòng `from tohaku_sim.behavior.arrivals import sample_hour`). Thay class `RunStats` bằng:

```python
@dataclass
class RunStats:
    expected_orders: float = 0.0
    orders: int = 0
    approve_p_sum: dict[str, float] = field(default_factory=dict)
    approve_n: dict[str, int] = field(default_factory=dict)
    paths: dict[str, int] = field(default_factory=dict)
    demo: dict[str, dict[str, str]] = field(default_factory=dict)   # path -> first order of that path

    def add(self, plan: OrderPlan, arrival: Arrival) -> str:
        self.orders += 1
        for d in plan.draws:
            self.approve_p_sum[d.connector] = self.approve_p_sum.get(d.connector, 0.0) + d.p
            self.approve_n[d.connector] = self.approve_n.get(d.connector, 0) + 1
        path = classify(plan)
        self.paths[path] = self.paths.get(path, 0) + 1
        if path not in self.demo:
            self.demo[path] = {
                "payment_id": plan.payment_id,
                "created_at": arrival.created_at.isoformat(),
                "merchant_id": arrival.merchant.merchant_id,
            }
        return path

    def expected_approve_rate(self) -> dict[str, float]:
        return {c: self.approve_p_sum[c] / n for c, n in self.approve_n.items()}

    def to_dict(self) -> dict:
        return {
            "orders": self.orders,
            "expected_orders": self.expected_orders,
            "expected_approve_rate": self.expected_approve_rate(),
            "approve_draws": dict(self.approve_n),
            "paths": dict(self.paths),
            "demo_orders": dict(self.demo),
        }
```

Trong `run_backfill`, thêm tham số cuối `on_order: Callable[[Arrival, OrderPlan, str], None] | None = None` và thay hai dòng

```python
                plan = simulate_order(cfg, world.card_world, arrival, rng)
                stats.add(plan)
```

bằng

```python
                plan = simulate_order(cfg, world.card_world, arrival, rng)
                path = stats.add(plan, arrival)
                if on_order is not None:
                    on_order(arrival, plan, path)
```

- [ ] **Step 7: Sửa `simulator/src/tohaku_sim/writers/answers.py`**

Thêm import `gzip`, `from tohaku_sim.behavior.arrivals import Arrival`, `from tohaku_sim.behavior.lifecycle import OrderPlan`, `from tohaku_sim.behavior.paths import PATHS`. Thêm vào cuối hàm `write_answers`:

```python
    with open(answers_dir / "demo_orders.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["path", "payment_id", "created_at_vn", "merchant_id"])
        for path in PATHS:
            if path in stats.demo:
                d = stats.demo[path]
                writer.writerow([path, d["payment_id"], d["created_at"], d["merchant_id"]])
```

Thêm vào cuối file:

```python
class OrdersIndex:
    """Streams one row per order: the (hour_index, k) key that re-creates its rng (spec §4.4, §6.4)."""

    FILE = "orders_index.csv.gz"

    def __init__(self, answers_dir: Path) -> None:
        answers_dir.mkdir(parents=True, exist_ok=True)
        self._file = gzip.open(answers_dir / self.FILE, "wt", newline="", encoding="utf-8")
        self._writer = csv.writer(self._file)
        self._writer.writerow(["payment_id", "hour_index", "k", "path"])

    def add(self, arrival: Arrival, plan: OrderPlan, path: str) -> None:
        self._writer.writerow([plan.payment_id, arrival.hour_index, arrival.k, path])

    def close(self) -> None:
        self._file.close()

    def __enter__(self) -> OrdersIndex:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
```

- [ ] **Step 8: Sửa `simulator/src/tohaku_sim/cli.py`** — ghi chỉ mục trong lúc backfill.

Thêm `OrdersIndex` vào import từ `tohaku_sim.writers.answers`. Thay

```python
        with conn.pipeline():
            stats = run_backfill(cfg, args.seed, run_from, run_to, PostgresSink(conn),
                                 on_day_done=lambda d: print(f"done {d}", file=sys.stderr, flush=True))
```

bằng

```python
        with OrdersIndex(args.answers_dir) as index, conn.pipeline():
            stats = run_backfill(cfg, args.seed, run_from, run_to, PostgresSink(conn),
                                 on_day_done=lambda d: print(f"done {d}", file=sys.stderr, flush=True),
                                 on_order=index.add)
```

- [ ] **Step 9: Sửa `simulator/tests/integration/test_cli.py`** — tập file đáp án sau backfill. Thay

```python
    assert {p.name for p in tmp_path.iterdir()} == {"run_info.csv", "expected_stats.json", "bins.csv"}
```

bằng

```python
    assert {p.name for p in tmp_path.iterdir()} == {
        "run_info.csv", "expected_stats.json", "bins.csv", "demo_orders.csv", "orders_index.csv.gz",
    }
```

- [ ] **Step 10: Chạy test**

Run: `TOHAKU_TEST_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/oltp_test uv run --project simulator pytest simulator/tests -v`
Expected: tất cả pass. `test_paths.py`: 4 passed.

- [ ] **Step 11: Commit**

```bash
git add simulator/src/tohaku_sim simulator/tests
git commit -m "feat(simulator): nhánh vòng đời, đơn mẫu và chỉ mục đơn"
```

---

### Task 15: Lệnh `trace`

Spec §6.4. Tính lại một đơn từ khóa trong chỉ mục, in dòng thời gian kèm lý do, và so với DB nếu có `--dsn`.

**Files:**
- Create: `simulator/src/tohaku_sim/trace.py`
- Modify: `simulator/src/tohaku_sim/cli.py`, `simulator/tests/integration/test_cli.py`
- Test: `simulator/tests/unit/test_trace.py`

**Interfaces:**
- Consumes: `simulate_order` với `notes` (Task 10); `classify` (Task 14); `World`, `build_world`, `run_backfill` (Task 11); `OrdersIndex`, `write_answers` (Task 12, 14); `sample_hour` (Task 7); `rng_for`, `Domain` (Task 3); `vn_datetime`, `VN_TZ` (Task 4).
- Produces: `read_run_info(answers_dir) -> dict[str, str]`; `find_order(answers_dir, ref: str) -> tuple[str, int, int, str]` (`ref` là `payment_id` hoặc `demo:<nhánh>`; ném `KeyError` nếu không thấy); `resimulate(cfg, world, seed, hour_index, k) -> tuple[Arrival, OrderPlan, list[tuple[datetime, str]]]`; `expected_final_states(plan, run_to_exclusive: date) -> dict[str, str]`; `db_final_states(conn, payment_id) -> dict[str, str]`; `format_trace(plan, path, notes, run_to_exclusive, db_states: dict | None) -> str`. CLI `tohaku-sim trace <ref> [--dsn]`: exit 0 khi in được (và `MATCH` nếu có DB); 1 khi không tìm thấy đơn hoặc `MISMATCH`; 2 khi cấu hình đã đổi so với lần backfill.

- [ ] **Step 1: Viết test `simulator/tests/unit/test_trace.py`**

```python
from datetime import date

import pytest

from tests.conftest import SEED
from tohaku_sim.engine import build_world, run_backfill
from tohaku_sim.trace import expected_final_states, find_order, format_trace, resimulate
from tohaku_sim.writers.answers import OrdersIndex, write_answers

DAY, NEXT = date(2025, 10, 14), date(2025, 10, 15)


class _NullSink:
    def write(self, event):
        pass

    def flush(self):
        pass


@pytest.fixture(scope="module")
def run(cfg, card_world, tmp_path_factory):
    answers = tmp_path_factory.mktemp("answers")
    plans = {}

    with OrdersIndex(answers) as index:
        def on_order(arrival, plan, path):
            index.add(arrival, plan, path)
            plans[plan.payment_id] = plan

        stats = run_backfill(cfg, SEED, DAY, NEXT, _NullSink(), on_order=on_order)
    write_answers(answers, cfg, SEED, DAY, NEXT, stats, card_world)
    return answers, plans, stats


def test_resimulated_orders_equal_the_backfill(cfg, run):
    answers, plans, _ = run
    world = build_world(cfg, SEED)
    sample = list(plans)[:: max(1, len(plans) // 40)]
    for pid in sample:
        found, hidx, k, _ = find_order(answers, pid)
        assert found == pid
        _, plan, notes = resimulate(cfg, world, SEED, hidx, k)
        assert plan == plans[pid]
        assert notes


def test_demo_reference_resolves(run):
    answers, _, stats = run
    path, demo = next(iter(stats.demo.items()))
    assert find_order(answers, f"demo:{path}")[0] == demo["payment_id"]
    with pytest.raises(KeyError):
        find_order(answers, "demo:no_such_path")
    with pytest.raises(KeyError):
        find_order(answers, "pay_missing")


def test_format_marks_events_after_the_run_window(cfg, run):
    answers, plans, _ = run
    world = build_world(cfg, SEED)
    _, hidx, k, path = find_order(answers, next(iter(plans)))
    _, plan, notes = resimulate(cfg, world, SEED, hidx, k)
    inside = format_trace(plan, path, notes, NEXT, None)
    assert "why:" in inside and "not written" not in inside
    cut = format_trace(plan, path, notes, DAY, None)          # window ends before the order: nothing written
    assert "not written" in cut
    assert expected_final_states(plan, DAY) == {}


def test_format_reports_db_match(cfg, run):
    answers, plans, _ = run
    world = build_world(cfg, SEED)
    _, hidx, k, path = find_order(answers, next(iter(plans)))
    _, plan, notes = resimulate(cfg, world, SEED, hidx, k)
    states = expected_final_states(plan, NEXT)
    assert "MATCH:" in format_trace(plan, path, notes, NEXT, states)
    wrong = {**states, plan.payment_id: "failed" if states[plan.payment_id] != "failed" else "succeeded"}
    assert "MISMATCH" in format_trace(plan, path, notes, NEXT, wrong)
```

- [ ] **Step 2: Chạy test, thấy lỗi**

Run: `uv run --project simulator pytest simulator/tests/unit/test_trace.py -v`
Expected: FAIL, `ModuleNotFoundError: No module named 'tohaku_sim.trace'`.

- [ ] **Step 3: Tạo `simulator/src/tohaku_sim/trace.py`**

```python
"""Explain one generated order (spec §6.4).

The order is re-simulated from its (hour_index, k) key with notes switched on. Notes never
draw random numbers, so the re-simulated plan equals the one the backfill wrote.
"""
from __future__ import annotations

import csv
import gzip
from datetime import date, datetime, timedelta
from pathlib import Path

import psycopg

from tohaku_sim.behavior.arrivals import Arrival, sample_hour
from tohaku_sim.behavior.lifecycle import OrderPlan, simulate_order
from tohaku_sim.clock import VN_TZ, vn_datetime
from tohaku_sim.config import SimConfig
from tohaku_sim.engine import World
from tohaku_sim.rng import Domain, rng_for

Notes = list[tuple[datetime, str]]


def read_run_info(answers_dir: Path) -> dict[str, str]:
    with open(answers_dir / "run_info.csv", encoding="utf-8") as f:
        (row,) = list(csv.DictReader(f))
    return row


def find_order(answers_dir: Path, ref: str) -> tuple[str, int, int, str]:
    """Resolve a payment_id or `demo:<path>` to (payment_id, hour_index, k, path)."""
    if ref.startswith("demo:"):
        wanted = ref.removeprefix("demo:")
        with open(answers_dir / "demo_orders.csv", encoding="utf-8") as f:
            demo = {r["path"]: r["payment_id"] for r in csv.DictReader(f)}
        if wanted not in demo:
            raise KeyError(f"no demo order for path {wanted!r}; known: {', '.join(demo)}")
        ref = demo[wanted]
    with gzip.open(answers_dir / "orders_index.csv.gz", "rt", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row["payment_id"] == ref:
                return ref, int(row["hour_index"]), int(row["k"]), row["path"]
    raise KeyError(f"payment {ref!r} is not in the orders index of {answers_dir}")


def resimulate(cfg: SimConfig, world: World, seed: int, hour_index: int, k: int) -> tuple[Arrival, OrderPlan, Notes]:
    hour_start = vn_datetime(cfg.window_start) + timedelta(hours=hour_index)   # Vietnam has no DST
    arrivals, _ = sample_hour(cfg, world.merchants, world.hour_factors, seed, hour_start)
    arrival = arrivals[k]
    notes: Notes = []
    rng = rng_for(seed, Domain.ORDER, arrival.hour_index, arrival.k)
    return arrival, simulate_order(cfg, world.card_world, arrival, rng, notes), notes


def _row_id(key: dict[str, str]) -> str:
    return key.get("attempt_id") or key["payment_id"]


def expected_final_states(plan: OrderPlan, run_to_exclusive: date) -> dict[str, str]:
    """Last status of the intent and each attempt among the events the backfill actually wrote."""
    end = vn_datetime(run_to_exclusive)
    states: dict[str, str] = {}
    for e in plan.events:
        if e.at < end and "status" in e.values:
            states[_row_id(e.key)] = str(e.values["status"])
    return states


def db_final_states(conn: psycopg.Connection, payment_id: str) -> dict[str, str]:
    rows = conn.execute(
        "SELECT payment_id, status::text FROM payment_intent WHERE payment_id = %s "
        "UNION ALL SELECT attempt_id, status::text FROM payment_attempt WHERE payment_id = %s",
        [payment_id, payment_id],
    ).fetchall()
    return dict(rows)


def format_trace(
    plan: OrderPlan, path: str, notes: Notes, run_to_exclusive: date, db_states: dict[str, str] | None,
) -> str:
    end = vn_datetime(run_to_exclusive)
    rows: list[tuple[datetime, int, str]] = [(at, 0, f"  why: {text}") for at, text in notes]
    for e in plan.events:
        status = e.values.get("status", "")
        late = "" if e.at < end else "   (after run window: not written)"
        rows.append((e.at, 1, f"  {e.op:6} {e.table:15} {_row_id(e.key):34} {status}{late}"))
    lines = [f"payment {plan.payment_id}   path {path}", ""]
    lines += [f"{at.astimezone(VN_TZ):%Y-%m-%d %H:%M:%S}{text}" for at, _, text in sorted(rows, key=lambda r: r[:2])]
    if db_states is not None:
        expected = expected_final_states(plan, run_to_exclusive)
        lines.append("")
        if expected == db_states:
            lines.append("MATCH: final states in the DB equal the re-simulated order")
        else:
            lines.append("MISMATCH between the DB and the re-simulated order:")
            for row_id in sorted(set(expected) | set(db_states)):
                lines.append(f"  {row_id:34} expected {expected.get(row_id)!s:24} db {db_states.get(row_id)!s}")
    return "\n".join(lines)
```

- [ ] **Step 4: Sửa `simulator/src/tohaku_sim/cli.py`** — thêm lệnh `trace`.

Thêm import:

```python
from tohaku_sim.behavior.paths import classify
from tohaku_sim.trace import db_final_states, find_order, format_trace, read_run_info, resimulate
```

Trong `_parser()`, sau khối `check`:

```python
    trace = sub.add_parser("trace", help="Explain one order: a payment_id or demo:<path>")
    common(trace)
    trace.add_argument("ref", help="payment_id, or demo:<path> (see answers/demo_orders.csv)")
```

Thêm hàm:

```python
def _trace(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    info = read_run_info(args.answers_dir)
    if info["config_hash"] != cfg.config_hash():
        print("config changed since the backfill; trace would not reproduce it", file=sys.stderr)
        return 2
    try:
        payment_id, hour_index, k, path = find_order(args.answers_dir, args.ref)
    except KeyError as exc:
        print(exc.args[0], file=sys.stderr)
        return 1
    seed = int(info["seed"])
    _, plan, notes = resimulate(cfg, build_world(cfg, seed), seed, hour_index, k)
    if plan.payment_id != payment_id or classify(plan) != path:
        print(f"re-simulation gave {plan.payment_id} ({classify(plan)}), expected {payment_id} ({path})",
              file=sys.stderr)
        return 1
    db_states = None
    if args.dsn:
        with psycopg.connect(args.dsn) as conn:
            db_states = db_final_states(conn, payment_id)
    report = format_trace(plan, path, notes, date.fromisoformat(info["run_to_exclusive"]), db_states)
    print(report)
    return 1 if "MISMATCH" in report else 0
```

Thay thân `main` bằng:

```python
def main(argv: list[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    if args.command == "trace":
        return _trace(args)
    if not args.dsn:
        parser.error("no database: pass --dsn or set TOHAKU_OLTP_DSN")
    if args.command == "backfill":
        return _backfill(args, parser)
    return _check(args)
```

- [ ] **Step 5: Thêm test tích hợp vào cuối `simulator/tests/integration/test_cli.py`**

```python
def test_trace_demo_orders_match_the_database(pg_dsn, tmp_path, capsys):
    assert main(["backfill", "--dsn", pg_dsn, "--from", "2025-10-14", "--to", "2025-10-15",
                 "--answers-dir", str(tmp_path), "--truncate"]) == 0
    capsys.readouterr()
    for path in ("success_3ds", "auto_retry_rescued", "declined_gave_up"):
        rc = main(["trace", f"demo:{path}", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)])
        out = capsys.readouterr().out
        assert rc == 0, out
        assert f"path {path}" in out and "MATCH:" in out and "why:" in out
    assert main(["trace", "pay_does_not_exist", "--answers-dir", str(tmp_path)]) == 1
```

- [ ] **Step 6: Chạy test**

Run: `TOHAKU_TEST_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/oltp_test uv run --project simulator pytest simulator/tests/unit/test_trace.py simulator/tests/integration/test_cli.py -v`
Expected: tất cả pass (`test_trace.py`: 4 passed). Nếu `test_resimulated_orders_equal_the_backfill` lệch: có chỗ ghi chú rút số ngẫu nhiên hoặc `resimulate` dựng sai giờ; **không** sửa test.

- [ ] **Step 7: Commit**

```bash
git add simulator/src/tohaku_sim/trace.py simulator/src/tohaku_sim/cli.py simulator/tests
git commit -m "feat(simulator): lệnh trace kể lại vòng đời một đơn và so với DB"
```

---

### Task 16: Báo cáo tóm tắt

Spec §6.4. `check` ghi thêm `answers/summary.md`: một trang để biết dữ liệu có gì.

**Files:**
- Create: `simulator/src/tohaku_sim/checks/summary.py`
- Modify: `simulator/src/tohaku_sim/cli.py`, `simulator/tests/integration/test_cli.py`, `simulator/README.md`
- Test: `simulator/tests/unit/test_summary.py`

**Interfaces:**
- Consumes: `CheckResult`, `run_checks` (Task 13); `PATHS` (Task 14); `read_run_info` (Task 15).
- Produces: `md_table(header: list[str], rows: list[list[object]]) -> str`; `build_summary(conn, answers_dir: Path, results: list[CheckResult]) -> str`; `check` ghi `answers_dir / "summary.md"`.

- [ ] **Step 1: Viết test `simulator/tests/unit/test_summary.py`**

```python
from tohaku_sim.checks.summary import md_table


def test_md_table():
    assert md_table(["a", "b"], [[1, "x"], [2, "y"]]) == "| a | b |\n|---|---|\n| 1 | x |\n| 2 | y |"


def test_md_table_formats_floats():
    assert md_table(["share"], [[0.123456]]) == "| share |\n|---|\n| 0.1235 |"
```

- [ ] **Step 2: Thêm test tích hợp vào cuối `simulator/tests/integration/test_cli.py`**

```python
def test_check_writes_a_summary(pg_dsn, tmp_path):
    assert main(["backfill", "--dsn", pg_dsn, "--from", "2025-10-14", "--to", "2025-10-15",
                 "--answers-dir", str(tmp_path), "--truncate"]) == 0
    main(["check", "--dsn", pg_dsn, "--answers-dir", str(tmp_path)])
    text = (tmp_path / "summary.md").read_text(encoding="utf-8")
    for heading in ("## Lần chạy", "## Tự kiểm tra", "## Số đơn theo tháng", "## Theo merchant",
                    "## Lần thử đầu theo connector và network", "## Trạng thái cuối của đơn",
                    "## Nhánh vòng đời", "## Đơn mẫu"):
        assert heading in text
    with open(tmp_path / "demo_orders.csv", encoding="utf-8") as f:
        next(f)
        for line in f:
            assert line.split(",")[1] in text
```

- [ ] **Step 3: Chạy test, thấy lỗi**

Run: `uv run --project simulator pytest simulator/tests/unit/test_summary.py -v`
Expected: FAIL, `ModuleNotFoundError: No module named 'tohaku_sim.checks.summary'`.

- [ ] **Step 4: Tạo `simulator/src/tohaku_sim/checks/summary.py`**

```python
"""One-page markdown summary of a generated dataset (spec §6.4). Written by `tohaku-sim check`."""
from __future__ import annotations

import csv
import json
from pathlib import Path

import psycopg

from tohaku_sim.behavior.paths import PATHS
from tohaku_sim.checks.report import CheckResult
from tohaku_sim.trace import read_run_info


def _cell(value: object) -> str:
    return f"{value:.4f}" if isinstance(value, float) else str(value)


def md_table(header: list[str], rows: list[list[object]]) -> str:
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(_cell(v) for v in row) + " |" for row in rows]
    return "\n".join(lines)


def _with_share(rows: list[tuple]) -> list[list[object]]:
    total = sum(r[-1] for r in rows) or 1
    return [[*r, r[-1] / total] for r in rows]


def build_summary(conn: psycopg.Connection, answers_dir: Path, results: list[CheckResult]) -> str:
    info = read_run_info(answers_dir)
    stats = json.loads((answers_dir / "expected_stats.json").read_text(encoding="utf-8"))
    with open(answers_dir / "demo_orders.csv", encoding="utf-8") as f:
        demo = list(csv.DictReader(f))

    by_month = conn.execute(
        "SELECT to_char(created_at + interval '7 hours', 'YYYY-MM'), count(*) FROM payment_intent GROUP BY 1 ORDER BY 1"
    ).fetchall()
    by_merchant = conn.execute(
        "SELECT merchant_id, count(*) FROM payment_intent GROUP BY 1 ORDER BY 2 DESC"
    ).fetchall()
    first_attempts = conn.execute(
        "SELECT connector, card_network, count(*) FROM payment_attempt "
        "WHERE attempt_id = payment_id || '_1' GROUP BY 1, 2 ORDER BY 1, 2"
    ).fetchall()
    final_status = conn.execute(
        "SELECT status::text, count(*) FROM payment_intent GROUP BY 1 ORDER BY 2 DESC"
    ).fetchall()
    paths = stats.get("paths", {})

    sections = [
        "# Tóm tắt dữ liệu sinh ra",
        "## Lần chạy",
        md_table(list(info), [list(info.values())]),
        "## Tự kiểm tra",
        md_table(["kết quả", "kiểm tra", "kỳ vọng", "thực tế", "sai số cho phép"],
                 [["PASS" if r.passed else "FAIL", r.name, r.expected, r.actual, r.tolerance] for r in results]),
        "## Số đơn theo tháng",
        md_table(["tháng (giờ VN)", "số đơn", "tỷ trọng"], _with_share(by_month)),
        "## Theo merchant",
        md_table(["merchant", "số đơn", "tỷ trọng"], _with_share(by_merchant)),
        "## Lần thử đầu theo connector và network",
        md_table(["connector", "network", "số attempt", "tỷ trọng"], _with_share(first_attempts)),
        "## Trạng thái cuối của đơn",
        md_table(["`payment_intent.status`", "số đơn", "tỷ trọng"], _with_share(final_status)),
        "## Nhánh vòng đời",
        "Tính từ sổ sự kiện của generator, kể cả sự kiện rơi sau cửa sổ chạy.",
        md_table(["nhánh", "số đơn", "tỷ trọng"], _with_share([(p, paths.get(p, 0)) for p in PATHS])),
        "## Đơn mẫu",
        "Xem chi tiết một đơn: `uv run --project simulator tohaku-sim trace demo:<nhánh>`.",
        md_table(["nhánh", "payment_id", "tạo lúc (giờ VN)", "merchant"],
                 [[d["path"], d["payment_id"], d["created_at_vn"], d["merchant_id"]] for d in demo]),
    ]
    return "\n\n".join(sections) + "\n"
```

- [ ] **Step 5: Sửa `_check` trong `simulator/src/tohaku_sim/cli.py`**

Thêm import `from tohaku_sim.checks.summary import build_summary`. Thay thân `_check` bằng:

```python
def _check(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    with psycopg.connect(args.dsn) as conn:
        results = run_checks(conn, cfg, args.answers_dir)
        summary = build_summary(conn, args.answers_dir, results)
    (args.answers_dir / "summary.md").write_text(summary, encoding="utf-8")
    print(format_report(results))
    print(f"summary written to {args.answers_dir / 'summary.md'}")
    return 0 if all(r.passed for r in results) else 1
```

- [ ] **Step 6: Sửa phần "Chạy" trong `simulator/README.md`** — thay hai gạch đầu dòng cuối bằng:

```markdown
- Đáp án ghi vào `.data/answers/`: `run_info.csv`, `expected_stats.json`, `bins.csv`, `demo_orders.csv` (đơn mẫu của từng nhánh vòng đời), `orders_index.csv.gz` (khóa để `trace` tính lại đơn). Nền tảng dữ liệu không bao giờ đọc thư mục này.
- `check` in bảng PASS/FAIL theo `docs/05` §15 (exit code 1 nếu có kiểm tra không đạt) và ghi `.data/answers/summary.md`: một trang tóm tắt dữ liệu có gì.
- `trace` kể lại một đơn kèm lý do từng quyết định, và so với DB nếu có `TOHAKU_OLTP_DSN`:

  ```bash
  uv run --project simulator tohaku-sim trace demo:zombie_auth
  uv run --project simulator tohaku-sim trace pay_XXXXXXXXXXXXXXXXXXXX
  ```

  Các nhánh: `success_no_3ds`, `success_3ds`, `auto_retry_rescued`, `manual_retry_rescued`, `declined_gave_up`, `three_ds_failed`, `three_ds_abandoned`, `manual_capture`, `voided`, `capture_failed`, `zombie_auth`, `hanging_resolved`, `hanging_forever`.
```

- [ ] **Step 7: Chạy toàn bộ test**

Run: `TOHAKU_TEST_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/oltp_test uv run --project simulator pytest simulator/tests -v`
Expected: tất cả pass, không có test bị skip.

- [ ] **Step 8: Commit**

```bash
git add simulator/src/tohaku_sim/checks/summary.py simulator/src/tohaku_sim/cli.py simulator/tests simulator/README.md
git commit -m "feat(simulator): báo cáo tóm tắt summary.md khi chạy check"
```

---

### Task 17: Chạy đủ 12 tháng, đo, cập nhật tài liệu

**Files:**
- Modify: `simulator/README.md` (thêm kết quả đo), `README.md` (trạng thái), `CLAUDE.md` (giai đoạn hiện tại)

**Interfaces:**
- Consumes: CLI (Task 13, 15, 16).
- Produces: dữ liệu 12 tháng trong DB `oltp`, đáp án trong `.data/answers/` (kể cả `summary.md`, `demo_orders.csv`), số đo thời gian chạy.

- [ ] **Step 1: Chạy backfill 12 tháng và đo thời gian**

```bash
export TOHAKU_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/oltp
time uv run --project simulator tohaku-sim backfill --truncate 2> .data/backfill.log
```

Expected: dòng cuối dạng `backfill 2025-10-01..2026-10-01: ~1100000 orders in Ns`. Ghi lại N và thời gian `real`.

- [ ] **Step 2: Chạy tự kiểm tra**

Run: `uv run --project simulator tohaku-sim check`
Expected: mọi dòng `PASS`, exit code 0, và có file `.data/answers/summary.md`. Có dòng `FAIL` thì dừng lại, tìm nguyên nhân bằng superpowers:systematic-debugging; không nới ngưỡng trong `config/default.yaml`.

- [ ] **Step 2b: Kiểm đơn mẫu và trace**

```bash
wc -l .data/answers/demo_orders.csv
for p in zombie_auth auto_retry_rescued hanging_forever three_ds_abandoned; do
  uv run --project simulator tohaku-sim trace demo:$p | tail -1
done
```

Expected: `demo_orders.csv` có 14 dòng (tiêu đề + 13 nhánh, spec §6.3). Mỗi lệnh `trace` kết thúc bằng dòng `MATCH: ...`.

- [ ] **Step 3: Đếm số dòng để so với ước lượng của `05` §16**

```bash
docker compose exec oltp psql -U tohaku -d oltp -Atc "select 'payment_intent', count(*) from payment_intent union all select 'payment_attempt', count(*) from payment_attempt"
```

Expected: `payment_intent` khoảng 1,1 triệu; `payment_attempt` khoảng 1,3–1,4 triệu.

- [ ] **Step 4: Ghi kết quả vào `simulator/README.md`** (thêm cuối file, thay `<…>` bằng số đo thật)

```markdown
## Kết quả đo (lát 1)

| Mục | Giá trị |
|---|---|
| Ngày đo | <yyyy-mm-dd> |
| Cửa sổ | 2025-10-01 → 2026-10-01, seed 42 |
| `payment_intent` | <số dòng> |
| `payment_attempt` | <số dòng> |
| Thời gian backfill | <phút> (mục tiêu của `05` §13.2: dưới 2 giờ cho toàn bộ dữ liệu) |
| `tohaku-sim check` | <tất cả PASS / danh sách FAIL> |
| Số đơn theo nhánh | <chép bảng "Nhánh vòng đời" từ `.data/answers/summary.md`> |
```

- [ ] **Step 5: Cập nhật `README.md`** — thay đoạn trong mục "Trạng thái":

Cũ:
```markdown
Đang ở **giai đoạn 0: nghiệp vụ**. Chưa có code.
```
Mới:
```markdown
Đang ở **giai đoạn 1: POC**, xây từng lát cắt theo [decisions/006](docs/decisions/006-tech-stack-lakehouse.md). Đã có generator dữ liệu giả cho lát 1 ([simulator/](simulator/README.md)): `payment_intent` và `payment_attempt` của 12 tháng.
```

- [ ] **Step 6: Cập nhật `CLAUDE.md`** — thay mục "Giai đoạn hiện tại":

Cũ:
```markdown
Giai đoạn 0: viết tài liệu nghiệp vụ (`docs/01`–`05`). **Chưa viết code** cho tới khi `docs/05-fake-data-rules.md` được duyệt.
```
Mới:
```markdown
Giai đoạn 1: POC, xây từng lát cắt theo `docs/decisions/006`. `docs/05-fake-data-rules.md` đã duyệt. Generator dữ liệu giả nằm ở `simulator/` (đóng vai PSP và acquirer, chỉ ghi vào Postgres OLTP và `.data/`); nền tảng dữ liệu sẽ nằm ở `platform/`. Hai bên không import lẫn nhau.
```

- [ ] **Step 7: Commit**

```bash
git add simulator/README.md README.md CLAUDE.md
git commit -m "docs: kết quả chạy generator lát 1 và cập nhật trạng thái dự án"
```
