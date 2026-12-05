# S8 — Nguồn 3: Dữ liệu tham chiếu và tỷ giá Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Sinh/tải dữ liệu sát thực tế cho 4 bảng tham chiếu còn lại của Nguồn 3 (`fx_rate`, `mcc`, `merchant_profile`, `merchant_pricing`), nạp qua PyIceberg vào `raw.ref_*`, chuẩn hoá thành `core.*` trong `lake_dbt`, và bổ sung job lấy tỷ giá hằng ngày kèm DQ + monitoring.

**Architecture:** `simulator/` chỉ đảm nhận backfill lịch sử `fx_rate` (từ VCB `?date=YYYY-MM-DD`, cache từng ngày), tải `mcc` (`greggles/mcc-codes`), và sinh `merchant_profile` / `merchant_pricing` (SCD2 khớp 32 merchant OLTP) xuất ra `landing/reference/<kind>/` qua CLI `tohaku-sim reference`. Phía `pipelines/` dùng lại khung S6 (`landing_ingest` → `raw.ref_*` → `lake_dbt` → `core.*`), tách riêng `fx_rate_daily_job` (VCB → `open.er-api.com` → `carry_forward` qua `parse_reference`), không import chéo với `simulator/`.

**Tech Stack:** Python 3.12 (`uv`), PyIceberg, PyArrow, Dagster, dbt-trino, Trino 484, Prometheus (`promtool`), pytest.

**Spec:** [docs/superpowers/specs/2026-12-03-reference-data-source-3-design.md](../specs/2026-12-03-reference-data-source-3-design.md)

## Global Constraints

- Không import giữa `simulator/` và `pipelines/`; hai bên chỉ giao tiếp qua `landing/reference/<kind>/<kind>_<yyyymmdd>.csv` (ghi nguyên tử qua `.tmp`).
- Không lặp logic HTTP tỷ giá: `simulator/` chỉ backfill lịch sử `[2025-09-21, 2026-09-30]`; `pipelines/` (`fx_rate_daily_job`) chỉ lấy tỷ giá ngày hiện tại (`today` theo `Asia/Ho_Chi_Minh`).
- Giữ nguyên CDC (`column-policy.yaml` không đổi, không viết Java SMT).
- Mọi phép so khớp SCD2 theo thời điểm (DQ và join downstream) quy đổi `created_at` về ngày giờ Việt Nam: `CAST(created_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date)`.
- Chuẩn `data_origin`: `"real"`, `"real_midmarket"`, `"carried_forward"`, `"reference_pattern"`, `"simulated"`.
- Mã nguồn, docstring, comment, tên biến/hàm viết bằng tiếng Anh; không gọi mạng thật trong unit test hay CI bắt buộc.

## Review Focus

1. **VCB trả HTTP 200 nhưng dữ liệu bị kẹt ngày cũ (stale) nhiều ngày làm việc liên tiếp:** `fx_rate_daily_job` phải kiểm tra trường `Date` trong JSON VCB, gắn metric/trạng thái stale và bắn alert khi stale `>= 2` ngày làm việc (pin test ở Task 5 & Task 7).
2. **`open.er-api.com` trả ngày không khớp `target_date` (chạy bù ngày cũ hoặc API chưa sang ngày mới):** Phải đối chiếu `time_last_update_unix` (quy về `Asia/Ho_Chi_Minh`) với `target_date`; lệch ngày thì từ chối fallback này và rơi xuống `carry_forward` (pin test ở Task 5).
3. **Thư mục `landing/reference/fx_rate/` có file bị lỗi/cụt khi `fx_rate_daily_job` cần đọc `carry_forward`:** Đường `carry_forward` phải chạy `parse_reference("fx_rate", ...)` trên từng file, bỏ qua file lỗi, chỉ lọc dòng hợp lệ có `rate_date < target_date` và `rate > 0` (pin test ở Task 5).
4. **File `mcc` có mã bắt đầu bằng số `0` (ví dụ `"0742"`) hoặc `merchant_pricing` bị cụt mất một phần dòng:** `mcc` phải giữ kiểu chuỗi 4 ký tự; truncation guard dùng ngưỡng cấu hình trong `Settings` để từ chối file bị cụt trước khi ghi đè `core.*` (pin test ở Task 1 & Task 4).
5. **Giao dịch phát sinh lúc `20:00 UTC` ngày `31/12/2025` (tức `03:00` sáng `01/01/2026` giờ VN) trùng ngày đổi giá D5 `2026-01-01`:** Join SCD2 phải lấy dòng mới `2.0%`/`2.6%` dựa trên ngày `Asia/Ho_Chi_Minh` (pin test ở Task 6).

---

## File Structure Map

| Khu vực | File (tạo mới / sửa) | Trách nhiệm |
|---|---|---|
| `simulator/` | `src/tohaku_sim/world/calendar.py` (sửa) | Mở rộng ngày nghỉ lễ VN hết `2027-12-31` |
| `simulator/` | `src/tohaku_sim/world/mcc.py` (mới) | Tải/đọc `greggles/mcc-codes`, chọn mô tả, map `mcc_group` |
| `simulator/` | `src/tohaku_sim/world/merchant_ref.py` (mới) | Sinh SCD2 `merchant_profile` & `merchant_pricing`, kiểm tra invariant `Napas` & point-in-time |
| `simulator/` | `src/tohaku_sim/world/fx_rate.py` (mới) | Backfill VCB `?date=YYYY-MM-DD` với cache từng ngày & `carry_forward` |
| `simulator/` | `src/tohaku_sim/writers/landing.py` (sửa), `cli.py` (sửa) | Thêm `export_source3_reference` và lệnh `tohaku-sim reference` |
| `simulator/` | `tests/unit/test_mcc.py`, `test_merchant_ref.py`, `test_fx_rate.py` (mới) | Unit tests cho toàn bộ sinh/tải Nguồn 3 |
| `dagster/` | `src/tohaku_lake/settings.py` (sửa) | Thêm cấu hình ngưỡng truncation guard & HTTP timeout cho FX |
| `dagster/` | `src/tohaku_lake/landing/reference.py` (sửa) | Thêm 4 `ReferenceKind` và `EXPECTED_HEADERS` |
| `dagster/` | `src/tohaku_lake/landing/store.py` (sửa) | Thêm `ref_fx_rate`, `ref_mcc`, `ref_merchant_profile`, `ref_merchant_pricing` |
| `dagster/` | `src/tohaku_lake/landing/ingest.py` (sửa) | `connector = ref_<kind>`, truncation guard cấu hình, tối ưu `existing_rows` |
| `dagster/` | `src/tohaku_lake/landing/fx_rate_daily.py` (mới) | Client VCB / `open.er-api.com` / `carry_forward` + xuất CSV hằng ngày |
| `dagster/` | `src/tohaku_lake/assets_landing.py`, `assets_dbt.py`, `definitions.py`, `maintenance.py` (sửa) | Asset/job/schedule `fx_rate_daily`, nối trigger `raw/ref_*` → `lake_dbt`, maintenance `raw.ref_*` |
| `dagster/` | `src/tohaku_lake/metrics.py` (sửa) | Metric FX job, stale/fallback streak (đọc `core.business_calendar`) |
| `dagster/` | `tests/unit/test_landing_reference.py`, `test_landing_ingest.py`, `test_fx_rate_daily.py` (sửa/mới) | Unit tests parser, truncation guard, `fx_rate_daily` fallback chain |
| `dbt/` | `models/landing_sources.yml`, `dbt_project.yml`, `seeds/pricing_exceptions.csv` | Khai báo `raw.ref_*`, cấu hình schema `core`, seed ngoại lệ D5 |
| `dbt/` | `models/core/fx_rate.sql`, `mcc.sql`, `merchant_profile.sql`, `merchant_pricing.sql`, `schema.yml` | 4 model `core.*` (`lake_dbt`, `latest_ingest`, `Asia/Ho_Chi_Minh`) + DQ tests |
| `monitoring/` | `infra/monitoring/prometheus/alerts.yml`, `alerts.test.yml` (sửa) | Alert `carry_forward >= 2` ngày làm việc, `open_er_api_fallback >= 3`, VCB stale `>= 2` |
| `integration/` | `pipelines/orchestration/dagster/tests/integration/test_reference_source_3_lake.py` (mới) | Test toàn tuyến Nguồn 3 trên stack `lake` |
| `docs/` | `docs/STATUS.md` (sửa) | Cập nhật trạng thái S8 & bằng chứng verify |

---

### Task 1: Mở rộng `calendar.py` sang 2027 và dựng `world/mcc.py` (`simulator/`)

**Files:**
- Modify: `simulator/src/tohaku_sim/world/calendar.py:1-44`
- Create: `simulator/src/tohaku_sim/world/mcc.py`
- Test: `simulator/tests/unit/test_mcc.py`

**Interfaces:**
- Produces:
  - `tohaku_sim.world.mcc.MccRow(mcc: str, description: str, mcc_group: str, data_origin: str)`
  - `tohaku_sim.world.mcc.parse_mcc_codes_csv(data: bytes) -> list[MccRow]`
  - `tohaku_sim.world.mcc.load_or_fetch_mcc(cache_dir: Path, fetcher: Callable[[str], bytes] | None = None) -> list[MccRow]`

- [ ] **Step 1: Write the failing test in `simulator/tests/unit/test_mcc.py`**

```python
from tohaku_sim.world.calendar import HOLIDAYS, is_business_day
from tohaku_sim.world.mcc import parse_mcc_codes_csv
from datetime import date


def test_parse_mcc_preserves_leading_zero_and_fallback_description_and_group():
    raw = (
        "mcc,edited_description,combined_description,usda_description,irs_description,irs_reportable\n"
        '0742,"Veterinary Services","Veterinary Services","","",Yes\n'
        '5399,"","Misc General Merchandise","Misc General Merchandise","",Yes\n'
        '9999,"","","","Unknown Custom Code",No\n'
    ).encode("utf-8")
    rows = {r.mcc: r for r in parse_mcc_codes_csv(raw)}
    assert "0742" in rows
    assert rows["0742"].description == "Veterinary Services"
    assert rows["0742"].mcc_group == "other"
    assert rows["5399"].description == "Misc General Merchandise"
    assert rows["5399"].mcc_group == "retail"
    assert rows["9999"].description == "Unknown Custom Code"
    assert rows["9999"].mcc_group == "other"
    assert rows["0742"].data_origin == "real"


def test_calendar_covers_2027_holidays():
    assert date(2027, 1, 1) in HOLIDAYS
    assert not is_business_day(date(2027, 1, 1))
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run --project simulator pytest simulator/tests/unit/test_mcc.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'tohaku_sim.world.mcc'`

- [ ] **Step 3: Implement 2027 holidays in `calendar.py` and `world/mcc.py`**

- Update `simulator/src/tohaku_sim/world/calendar.py` to include 2027 Vietnam statutory holidays (New Year's Day `2027-01-01`, 2027 Lunar New Year Feb `2027-02-05`..`2027-02-09`, Hung Kings `2027-04-16`, Reunification/Labor `2027-04-30`..`2027-05-01`, National Day `2027-09-02`..`2027-09-03`) and update module docstring range `2025-10-01 to 2027-12-31`.
- Create `simulator/src/tohaku_sim/world/mcc.py`:
  - `MccRow` frozen dataclass.
  - `MCC_GROUP_MAP: dict[str, str]` covering all MCCs in `simulator/config/default.yaml` (`5399 -> retail`, `5814 -> food_beverage`, `4511/7011/4722 -> travel`, `5816 -> digital_services`, `5651/5691/5732/5942 -> retail`, `4121 -> travel`, `8299 -> education`, `4900 -> utilities`, plus common ISO 18245 groups), defaulting any unmapped MCC to `"other"`.
  - `parse_mcc_codes_csv(data: bytes) -> list[MccRow]` reading `mcc` strictly as 4-char string (zero-padded if needed, validating `4` digits), choosing `edited_description` -> `usda_description` -> `irs_description`.
  - `load_or_fetch_mcc(cache_dir: Path, fetcher=None)` downloading `https://raw.githubusercontent.com/greggles/mcc-codes/main/mcc_codes.csv` into `cache_dir / "mcc_codes.csv"` when missing.

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run --project simulator pytest simulator/tests/unit/test_mcc.py -v`
Expected: PASS (2 passed)

- [ ] **Step 5: Commit**

```bash
rtk git add simulator/src/tohaku_sim/world/calendar.py simulator/src/tohaku_sim/world/mcc.py simulator/tests/unit/test_mcc.py
rtk git commit -m "feat(sim): extend 2027 calendar and add MCC loader with group mapping"
```

---

### Task 2: Sinh SCD2 `merchant_profile` & `merchant_pricing` (`simulator/src/tohaku_sim/world/merchant_ref.py`)

**Files:**
- Create: `simulator/src/tohaku_sim/world/merchant_ref.py`
- Test: `simulator/tests/unit/test_merchant_ref.py`

**Interfaces:**
- Consumes: `tohaku_sim.config.SimConfig`, `tohaku_sim.world.merchants.build_merchants`
- Produces:
  - `MerchantProfileRow`, `MerchantPricingRow`
  - `build_merchant_profiles(cfg: SimConfig) -> list[MerchantProfileRow]`
  - `build_merchant_pricing(cfg: SimConfig) -> list[MerchantPricingRow]`
  - `validate_pricing_for_transactions(profiles: list[MerchantProfileRow], pricing: list[MerchantPricingRow], samples: Iterable[tuple[str, str, str, str, datetime]]) -> None`

- [ ] **Step 1: Write the failing test in `simulator/tests/unit/test_merchant_ref.py`**

```python
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from tohaku_sim.config import DEFAULT_CONFIG_PATH, load_config
from tohaku_sim.world.merchant_ref import build_merchant_pricing, build_merchant_profiles

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")


def test_merchant_profiles_cover_all_32_merchants_and_2026_06_01_upgrade():
    cfg = load_config(DEFAULT_CONFIG_PATH)
    rows = build_merchant_profiles(cfg)
    by_id = {}
    for r in rows:
        by_id.setdefault(r.merchant_id, []).append(r)

    assert len(by_id) == 32
    assert any(r.is_test for r in rows)
    for m_id, versions in by_id.items():
        versions.sort(key=lambda x: x.effective_from)
        assert versions[0].effective_from == date(2025, 9, 30)
        assert versions[0].effective_from <= cfg.window_start
        assert versions[-1].effective_to is None
        for a, b in zip(versions, versions[1:]):
            assert a.effective_to == b.effective_from

    upgraded = sorted(by_id["merchant_1720000014"], key=lambda x: x.effective_from)
    assert [(v.segment, v.effective_from, v.effective_to) for v in upgraded] == [
        ("small", date(2025, 9, 30), date(2026, 6, 1)),
        ("medium", date(2026, 6, 1), None),
    ]


def test_merchant_pricing_matrix_events_and_napas_constraint():
    cfg = load_config(DEFAULT_CONFIG_PATH)
    rows = build_merchant_pricing(cfg)

    # Napas must only exist for DOMESTIC + VND.
    napas_rows = [r for r in rows if r.card_scheme == "Napas"]
    assert napas_rows
    assert all(r.region_type == "DOMESTIC" and r.currency == "VND" for r in napas_rows)
    assert all(r.card_funding is None for r in rows)

    # D5 (merchant_1720000002) drops to 2.0% domestic / 2.6% international on 2026-01-01.
    d5_visa_vnd_dom = sorted(
        [
            r for r in rows
            if r.merchant_id == "merchant_1720000002"
            and r.card_scheme == "Visa"
            and r.region_type == "DOMESTIC"
            and r.currency == "VND"
        ],
        key=lambda x: x.effective_from,
    )
    assert len(d5_visa_vnd_dom) == 2
    assert d5_visa_vnd_dom[1].effective_from == date(2026, 1, 1)
    assert d5_visa_vnd_dom[1].blended_pct == Decimal("2.0000")

    # 2026-04-01 reduction (-0.15%) on merchant_1720000004..006 stays within [2.2, 3.0] / [3.0, 3.5].
    for mid in ("merchant_1720000004", "merchant_1720000005", "merchant_1720000006"):
        dom_v1 = [
            r for r in rows
            if r.merchant_id == mid and r.region_type == "DOMESTIC" and r.effective_from == date(2025, 9, 30)
        ]
        dom_v2 = [
            r for r in rows
            if r.merchant_id == mid and r.region_type == "DOMESTIC" and r.effective_from == date(2026, 4, 1)
        ]
        assert all(r.blended_pct >= Decimal("2.3500") for r in dom_v1)
        assert all(Decimal("2.2000") <= r.blended_pct <= Decimal("3.0000") for r in dom_v2)

    # VND chargeback_fee_minor uses fixed 25,000 VND/USD (250,000..375,000).
    vnd_rows = [r for r in rows if r.currency == "VND"]
    assert all(250_000 <= r.chargeback_fee_minor <= 375_000 for r in vnd_rows)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run --project simulator pytest simulator/tests/unit/test_merchant_ref.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'tohaku_sim.world.merchant_ref'`

- [ ] **Step 3: Implement `simulator/src/tohaku_sim/world/merchant_ref.py`**

Implement:
- `build_merchant_profiles(cfg: SimConfig)`:
  - Iterates `cfg.merchants` + `cfg.test_merchants` (32 merchants).
  - Deterministic fictional display names, `mcc = m.mcc`, `onboarded_on = m.onboarded_on or cfg.window_start`, `is_test = m.is_test`, `effective_from = date(2025, 9, 30)`, `data_origin = "simulated"`.
  - Splits `merchant_1720000014` at `date(2026, 6, 1)` (`small` -> `medium`).
- `build_merchant_pricing(cfg: SimConfig)`:
  - For all 32 merchants: generates `Napas` (`DOMESTIC`, `VND` only) and `Visa`/`Mastercard`/`JCB` (`DOMESTIC`/`INTERNATIONAL` × `VND`/`USD`), `card_funding = None`, `pricing_model = "BLENDED"`, `refund_mdr_returned = False`, `effective_from = date(2025, 9, 30)`, `data_origin = "reference_pattern"`.
  - Base `blended_pct` by segment: `large` (`2.25%` dom / `3.05%` intl), `medium` (`2.60%` dom / `3.25%` intl), `small` (`2.90%` dom / `3.45%` intl). Note: `medium` initial `2.60% >= 2.35%` and `3.25% >= 3.15%`.
  - `fixed_fee_minor`: e.g. `1500` VND / `30` USD cents; `fx_surcharge_pct = Decimal("1.0000")`; `chargeback_fee_minor = 375000` VND (`15 * 25000`) / `1500` USD cents (`15 USD`).
  - `2026-01-01` event: `merchant_1720000002` drops to `Decimal("2.0000")` (`DOMESTIC`) / `Decimal("2.6000")` (`INTERNATIONAL`).
  - `2026-04-01` event: `merchant_1720000004..006` decrease `blended_pct` by `Decimal("0.1500")`.
  - `merchant_1720000014` pricing intentionally unchanged on `2026-06-01`.
- Add assertion in `simulator/src/tohaku_sim/world/cards.py` (or `merchant_ref.py` test) verifying `Napas` is never produced for `USD` or non-`VN` issuer.

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run --project simulator pytest simulator/tests/unit/test_merchant_ref.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
rtk git add simulator/src/tohaku_sim/world/merchant_ref.py simulator/tests/unit/test_merchant_ref.py
rtk git commit -m "feat(sim): generate SCD2 merchant_profile and merchant_pricing reference data"
```

---

### Task 3: Backfill lịch sử `fx_rate` và CLI `tohaku-sim reference` (`simulator/`)

**Files:**
- Create: `simulator/src/tohaku_sim/world/fx_rate.py`
- Modify: `simulator/src/tohaku_sim/writers/landing.py:1-118`
- Modify: `simulator/src/tohaku_sim/cli.py:37-78`
- Test: `simulator/tests/unit/test_fx_rate.py`

**Interfaces:**
- Produces:
  - `tohaku_sim.world.fx_rate.FxRateRow(rate_date: date, base_currency: str, quote_currency: str, rate: Decimal, source: str, data_origin: str)`
  - `tohaku_sim.world.fx_rate.backfill_vcb_rates(start_date: date, end_exclusive: date, cache_dir: Path, fetch_fn: Callable[[date], bytes] | None = None, sleep_fn: Callable[[float], None] | None = None) -> list[FxRateRow]`
  - `tohaku_sim.writers.landing.export_source3_reference(landing: Path, cfg: SimConfig, as_of: date, fx_rows: list[FxRateRow], mcc_rows: list[MccRow]) -> list[Path]`

- [ ] **Step 1: Write the failing test in `simulator/tests/unit/test_fx_rate.py`**

```python
import json
from datetime import date
from decimal import Decimal
from pathlib import Path

from tohaku_sim.world.fx_rate import backfill_vcb_rates


def test_backfill_vcb_caches_per_day_and_carries_forward_on_missing_or_error(tmp_path: Path):
    calls: list[date] = []

    def fake_fetch(d: date) -> bytes:
        calls.append(d)
        if d == date(2025, 9, 21):
            return json.dumps({
                "Date": "2025-09-21T00:00:00",
                "Data": [{"currencyCode": "USD", "transfer": "26200.00"}],
            }).encode("utf-8")
        if d == date(2025, 9, 22):
            raise RuntimeError("transient network error")
        return json.dumps({
            "Date": "2025-09-23T00:00:00",
            "Data": [{"currencyCode": "USD", "transfer": "26250.00"}],
        }).encode("utf-8")

    rows = backfill_vcb_rates(
        date(2025, 9, 21),
        date(2025, 9, 24),
        tmp_path,
        fetch_fn=fake_fetch,
        sleep_fn=lambda _: None,
    )
    assert [r.rate for r in rows] == [Decimal("26200.0000"), Decimal("26200.0000"), Decimal("26250.0000")]
    assert [r.source for r in rows] == ["vcb_transfer", "carry_forward", "vcb_transfer"]
    assert [r.data_origin for r in rows] == ["real", "carried_forward", "real"]
    assert (tmp_path / "2025-09-21.json").is_file()
    assert not (tmp_path / "2025-09-22.json").exists()

    # Re-running uses cached 2025-09-21.json and 2025-09-23.json without re-fetching them.
    calls.clear()
    backfill_vcb_rates(date(2025, 9, 21), date(2025, 9, 24), tmp_path, fetch_fn=fake_fetch, sleep_fn=lambda _: None)
    assert calls == [date(2025, 9, 22)]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run --project simulator pytest simulator/tests/unit/test_fx_rate.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'tohaku_sim.world.fx_rate'`

- [ ] **Step 3: Implement `world/fx_rate.py`, `export_source3_reference` in `writers/landing.py`, and `tohaku-sim reference` in `cli.py`**

- `world/fx_rate.py`: fetches `https://www.vietcombank.com.vn/api/exchangerates?date=YYYY-MM-DD`, retries transient errors with backoff, caches each successful response immediately to `cache_dir / f"{d.isoformat()}.json"`, extracts `USD` `transfer` rate as `Decimal` quantized to 4 decimal places, carries forward on missing/error, fails loudly if the very first day has no rate.
- `writers/landing.py`: add `export_source3_reference(...)` writing atomic CSVs to `landing/reference/fx_rate/fx_rate_<yyyymmdd>.csv`, `landing/reference/mcc/mcc_<yyyymmdd>.csv`, `landing/reference/merchant_profile/merchant_profile_<yyyymmdd>.csv`, `landing/reference/merchant_pricing/merchant_pricing_<yyyymmdd>.csv`.
- `cli.py`: add `reference` subcommand (`--config`, `--landing-dir`, `--cache-dir`, `--as-of`) independent of `settle`.

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run --project simulator pytest simulator/tests/unit/test_fx_rate.py -v && uv run --project simulator pytest simulator/tests/unit -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
rtk git add simulator/src/tohaku_sim/world/fx_rate.py simulator/src/tohaku_sim/writers/landing.py simulator/src/tohaku_sim/cli.py simulator/tests/unit/test_fx_rate.py
rtk git commit -m "feat(sim): add VCB historical fx_rate backfill and tohaku-sim reference CLI"
```

---

### Task 4: Mở rộng `landing/` (`reference.py`, `store.py`, `ingest.py`, `settings.py`) trong `tohaku_lake`

**Files:**
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/settings.py`
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/landing/reference.py:1-69`
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/landing/store.py:20-72`
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/landing/ingest.py:45-365`
- Modify: `pipelines/orchestration/dagster/tests/unit/test_landing_reference.py`
- Modify: `pipelines/orchestration/dagster/tests/unit/test_landing_ingest.py`

**Interfaces:**
- Produces:
  - `ReferenceKind = Literal["connector_cost", "business_calendar", "fx_rate", "mcc", "merchant_profile", "merchant_pricing"]`
  - `RAW_TABLES` including `"ref_fx_rate"`, `"ref_mcc"`, `"ref_merchant_profile"`, `"ref_merchant_pricing"`
  - `ingest.ingest_file(..., min_rows_by_kind: dict[str, int] | None = None, seen_rows: list[dict[str, Any]] | None = None)`

- [ ] **Step 1: Write failing unit tests in `test_landing_reference.py` and `test_landing_ingest.py`**

Add tests for:
- `parse_reference` for `"fx_rate"`, `"mcc"`, `"merchant_profile"`, `"merchant_pricing"` (valid + bad header).
- `_classify_path` returning `connector = "ref_fx_rate"`, `"ref_mcc"`, etc. (not `"reference"`).
- Truncation guard rejecting `"mcc"` / `"merchant_profile"` / `"merchant_pricing"` below configured `min_rows` with `RejectedFile("bad_structure", ...)`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit/test_landing_reference.py pipelines/orchestration/dagster/tests/unit/test_landing_ingest.py -v`
Expected: FAIL

- [ ] **Step 3: Implement updates in `settings.py`, `reference.py`, `store.py`, `ingest.py`**

- `settings.py`: add `min_mcc_rows: int = 100`, `min_merchant_rows: int = 32`, `fx_http_timeout_seconds: float = 15.0` (overridable via `TOHAKU_MIN_MCC_ROWS`, `TOHAKU_MIN_MERCHANT_ROWS`).
- `reference.py`: extend `ReferenceKind` and `EXPECTED_HEADERS` with exact headers from Spec §5.1–5.4.
- `store.py`: extend `RAW_TABLES` and `RAW_SCHEMAS` with `ref_fx_rate`, `ref_mcc`, `ref_merchant_profile`, `ref_merchant_pricing`.
- `ingest.py`:
  - `_classify_path`: return `f"ref_{parts[1]}"` as `connector` for `reference/<kind>/...`.
  - Enforce configurable truncation guard (`min_rows_by_kind`) for `mcc`, `merchant_profile`, `merchant_pricing`.
  - Accept optional `seen_rows` in `ingest_file` so `landing_ingest` passes pre-loaded `landing_file` rows instead of re-scanning per file ($O(N^2)$).

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit/test_landing_reference.py pipelines/orchestration/dagster/tests/unit/test_landing_ingest.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
rtk git add pipelines/orchestration/dagster/src/tohaku_lake/settings.py pipelines/orchestration/dagster/src/tohaku_lake/landing/reference.py pipelines/orchestration/dagster/src/tohaku_lake/landing/store.py pipelines/orchestration/dagster/src/tohaku_lake/landing/ingest.py pipelines/orchestration/dagster/tests/unit/test_landing_reference.py pipelines/orchestration/dagster/tests/unit/test_landing_ingest.py
rtk git commit -m "feat(lake): support 4 Source 3 reference kinds, per-kind connector, and configurable truncation guard"
```

---

### Task 5: `fx_rate_daily_job`, nối trigger `raw/ref_*` → `lake_dbt`, và `maintenance.py`

**Files:**
- Create: `pipelines/orchestration/dagster/src/tohaku_lake/landing/fx_rate_daily.py`
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/assets_landing.py`
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/assets_dbt.py`
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/definitions.py`
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/maintenance.py`
- Create: `pipelines/orchestration/dagster/tests/unit/test_fx_rate_daily.py`

**Interfaces:**
- Produces:
  - `tohaku_lake.landing.fx_rate_daily.FxFetchResult(rate_date: date, rate: Decimal, source: str, data_origin: str, vcb_date: date | None, stale: bool)`
  - `tohaku_lake.landing.fx_rate_daily.fetch_daily_fx_rate(...) -> FxFetchResult`
  - `tohaku_lake.assets_landing.fx_rate_daily_job`, `fx_rate_daily_schedule` (`30 17 * * *`, `Asia/Ho_Chi_Minh`, default `STOPPED`)

- [ ] **Step 1: Write failing unit tests in `test_fx_rate_daily.py`**

Test cases (all mocked HTTP, no network):
1. VCB returns valid `USD` `transfer` rate with matching `Date` → `source="vcb_transfer"`, `data_origin="real"`, `stale=False`.
2. VCB returns `200 OK` with `Date` older than `target_date` by `>= 2` business days → `stale=True`.
3. VCB fails → `open.er-api.com` returns `time_last_update_unix` matching `target_date` (in `Asia/Ho_Chi_Minh`) → `source="open_er_api_fallback"`, `data_origin="real_midmarket"`.
4. VCB fails → `open.er-api.com` returns `time_last_update_unix` on a *different* date → rejected, falls through to `carry_forward`.
5. `carry_forward` scans `landing/reference/fx_rate/`, skips corrupt/truncated CSV (caught by `parse_reference("fx_rate", ...)`), picks max `rate_date < target_date` with `rate > 0`.
6. Cold start (both APIs fail and no valid CSV exists) → raises explicit `RuntimeError`.

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit/test_fx_rate_daily.py -v`
Expected: FAIL with `ModuleNotFoundError`

- [ ] **Step 3: Implement `fx_rate_daily.py`, wire Dagster assets/jobs/schedule, and update `maintenance.py`**

- `fx_rate_daily.py`: implement `fetch_daily_fx_rate` and atomic CSV writer `landing/reference/fx_rate/fx_rate_<yyyymmdd>.csv`.
- `assets_landing.py` & `definitions.py`: add `fx_rate_daily_job` + `fx_rate_daily_schedule` (`17:30` `Asia/Ho_Chi_Minh`), pass `min_rows_by_kind` and `seen_rows` in `landing_ingest`.
- `assets_dbt.py`: ensure `LakeTranslator` / `lake_dbt` declares upstream dependencies on `AssetKey(["raw", "ref_fx_rate"])`, `AssetKey(["raw", "ref_mcc"])`, `AssetKey(["raw", "ref_merchant_profile"])`, `AssetKey(["raw", "ref_merchant_pricing"])` (via `landing_sources.yml`) so `AutomationCondition.eager()` triggers `lake_dbt` automatically when `landing_ingest` materializes `raw/ref_*`.
- `maintenance.py`: add `LANDING_RAW_TABLES = ("landing_file", "ibis_stl_line", "ref_connector_cost", "ref_business_calendar", "ref_fx_rate", "ref_mcc", "ref_merchant_profile", "ref_merchant_pricing")` to snapshot expiry & orphan cleanup (`expire_sql`).

- [ ] **Step 4: Run unit tests to verify they pass**

Run: `uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
rtk git add pipelines/orchestration/dagster/src/tohaku_lake/landing/fx_rate_daily.py pipelines/orchestration/dagster/src/tohaku_lake/assets_landing.py pipelines/orchestration/dagster/src/tohaku_lake/assets_dbt.py pipelines/orchestration/dagster/src/tohaku_lake/definitions.py pipelines/orchestration/dagster/src/tohaku_lake/maintenance.py pipelines/orchestration/dagster/tests/unit/test_fx_rate_daily.py
rtk git commit -m "feat(lake): add fx_rate_daily_job, wire raw/ref_* eager trigger, and maintain raw.ref_* tables"
```

---

### Task 6: Các model `core.*`, seed `pricing_exceptions.csv` và DQ tests (`dbt/`)

**Files:**
- Modify: `pipelines/transform/dbt/models/landing_sources.yml`
- Modify: `pipelines/transform/dbt/dbt_project.yml`
- Create: `pipelines/transform/dbt/seeds/pricing_exceptions.csv`
- Create: `pipelines/transform/dbt/models/core/fx_rate.sql`
- Create: `pipelines/transform/dbt/models/core/mcc.sql`
- Create: `pipelines/transform/dbt/models/core/merchant_profile.sql`
- Create: `pipelines/transform/dbt/models/core/merchant_pricing.sql`
- Modify: `pipelines/transform/dbt/models/core/schema.yml`
- Create: `pipelines/transform/dbt/tests/assert_scd2_source3_integrity.sql` (singular dbt tests for `scd2_no_overlap`, `scd2_no_gap`, `scd2_single_open_row`, region-split fee bounds with `pricing_exceptions`, and point-in-time joins using `Asia/Ho_Chi_Minh`)

- [ ] **Step 1: Add `landing_sources.yml`, `dbt_project.yml` config, and `seeds/pricing_exceptions.csv`**

- `landing_sources.yml`: add `ref_fx_rate`, `ref_mcc`, `ref_merchant_profile`, `ref_merchant_pricing`.
- `dbt_project.yml`: configure `fx_rate`, `mcc`, `merchant_profile`, `merchant_pricing` under `core` schema (`+schema: core`, no `recon` tag).
- `seeds/pricing_exceptions.csv`:
  ```csv
  merchant_id,region_type,effective_from,reason
  merchant_1720000002,DOMESTIC,2026-01-01,D5 contract MDR discount (docs/05 §8)
  merchant_1720000002,INTERNATIONAL,2026-01-01,D5 contract MDR discount (docs/05 §8)
  ```

- [ ] **Step 2: Implement the 4 `core/*.sql` models**

- `core/fx_rate.sql`: `materialized='table'`, `on_table_exists='replace'`, deduplicates `(rate_date, base_currency, quote_currency)` across loaded files using `latest_ingest` (`MAX(ingested_at)` per `file_hash`) and orders by `(delivered_at DESC, ingested_at DESC, file_hash DESC)`, preserving `delivered_at`.
- `core/mcc.sql`, `core/merchant_profile.sql`, `core/merchant_pricing.sql`: `materialized='table'`, `on_table_exists='replace'`, takes latest `status='loaded'` snapshot by `(delivered_at DESC, ingested_at DESC, file_hash DESC)` with `latest_ingest` CTE, casting `effective_from`/`effective_to` as `date`, `blended_pct`/`fx_surcharge_pct` as `decimal(9, 4)`, `fixed_fee_minor`/`chargeback_fee_minor` as `bigint`.

- [ ] **Step 3: Add `schema.yml` contracts & singular DQ tests**

- `core.fx_rate`: unique `(rate_date, base_currency, quote_currency)`, `rate BETWEEN 15000 AND 35000`, no gap in `[min(rate_date), max(rate_date)]`.
- `core.mcc`: unique `mcc`, regex `^[0-9]{4}$`, non-null `description` and `mcc_group`.
- SCD2 tests (`merchant_profile`, `merchant_pricing` using `COALESCE(card_funding, '__ANY__')`): no overlap, no gap, single open row (`effective_to IS NULL`).
- Fee bounds test: `DOMESTIC` in `[2.2000, 3.0000]`, `INTERNATIONAL` in `[3.0000, 3.5000]`, excluding matches in `ref('pricing_exceptions')`.
- Point-in-time tests using `CAST(created_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date)`:
  - Every `stg_merchant_account` (incl. `is_test`) matches 1 `core.merchant_profile` row at `created_at` (including `20:00 UTC 2025-12-31` -> `2026-01-01` VN test).
  - Every `charged` card attempt (`card_network IS NOT NULL` and `merchant_connector_id NOT LIKE 'mca_sandbox_%'`) matches `>= 1` `core.merchant_pricing` row (`= 1` for `Napas`).

- [ ] **Step 4: Run `dbt parse` to verify syntax and graph**

Run: `DBT_PROFILES_DIR=pipelines/orchestration/dagster/dbt_profiles uv run --project pipelines/orchestration/dagster dbt parse --project-dir pipelines/transform/dbt`
Expected: Exit code 0

- [ ] **Step 5: Commit**

```bash
rtk git add pipelines/transform/dbt/
rtk git commit -m "feat(dbt): add core models, pricing_exceptions seed, and SCD2/point-in-time DQ tests for Source 3"
```

---

### Task 7: Monitoring (`metrics.py`, `alerts.yml`), Integration Test và `docs/STATUS.md`

**Files:**
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/metrics.py`
- Modify: `infra/monitoring/prometheus/alerts.yml`
- Modify: `infra/monitoring/prometheus/alerts.test.yml`
- Create: `pipelines/orchestration/dagster/tests/integration/test_reference_source_3_lake.py`
- Modify: `docs/STATUS.md`

- [ ] **Step 1: Write failing Prometheus alert test & Dagster metrics unit test**

Add test cases in `infra/monitoring/prometheus/alerts.test.yml` for:
- `FxRateCarryForwardStreakHigh`: fires when `tohaku_lake_fx_carry_forward_business_days >= 2`.
- `FxRateFallbackStreakHigh`: fires when `tohaku_lake_fx_fallback_business_days >= 3`.
- `FxRateVcbStale`: fires when `tohaku_lake_fx_vcb_stale_business_days >= 2`.

- [ ] **Step 2: Run `promtool` to verify new alert tests fail before adding rules**

Run: `docker run --rm --entrypoint promtool -v "$PWD/infra/monitoring/prometheus:/rules:ro" prom/prometheus:v3.5.0 test rules /rules/alerts.test.yml`
Expected: FAIL (alerts not defined yet)

- [ ] **Step 3: Implement `metrics.py` (reading `core.business_calendar` with Mon–Fri fallback), `alerts.yml`, and `test_reference_source_3_lake.py`**

- `metrics.py`: compute `carry_forward`, `open_er_api_fallback`, and VCB stale consecutive business-day streaks by querying `core.fx_rate` + `core.business_calendar` (falling back to `weekday < 5` for dates beyond `max(date)` — never importing `simulator/`).
- `alerts.yml`: add the 3 FX alerts.
- `test_reference_source_3_lake.py`: end-to-end integration test on `lake` profile ingesting all 4 reference CSVs, verifying `lake_dbt` builds `core.*`, idempotency, real rate overwriting `carry_forward` for the same `rate_date`, and all dbt DQ tests passing (including `2025-12-31T20:00:00Z` -> `2026-01-01` VN point-in-time test).

- [ ] **Step 4: Run `promtool`, `scripts/init.sh`, and update `docs/STATUS.md`**

Run:
- `docker run --rm --entrypoint promtool -v "$PWD/infra/monitoring/prometheus:/rules:ro" prom/prometheus:v3.5.0 test rules /rules/alerts.test.yml`
- `scripts/init.sh`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
rtk git add pipelines/orchestration/dagster/src/tohaku_lake/metrics.py pipelines/orchestration/dagster/tests/integration/test_reference_source_3_lake.py infra/monitoring/prometheus/ docs/STATUS.md
rtk git commit -m "feat(monitoring,test): add FX alerts, Source 3 lake integration test, and update STATUS.md"
```
