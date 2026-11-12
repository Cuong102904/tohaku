# Đối soát Ibis (chỉ capture) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Simulator sinh biểu phí, lịch ngày làm việc và file settlement Ibis có cài lỗi kèm đáp án; pipeline nạp chúng vào lake và đối soát với capture trong `core.stg_payment_attempt`, đạt A10.

**Architecture:** Simulator thêm lệnh `tohaku-sim settle` đọc OLTP, ghi `landing/` và `.data/answers/`. Dagster thêm sensor nạp landing bằng PyIceberg vào `raw.*` trên cùng Lakekeeper catalog. dbt thêm staging settlement/tham chiếu và hai model đối soát trong `core`.

**Tech Stack:** Python 3.12, numpy (simulator), psycopg; Dagster 1.13.28, PyIceberg (REST catalog), dbt-trino 1.11.0, Trino 484, Lakekeeper.

**Spec:** `docs/superpowers/specs/2026-11-13-recon-ibis-capture-design.md`

## Global Constraints

- Branch thực thi: tạo `feat/recon-ibis-impl` từ `refactor/raw-events-core` (hoặc `main` nếu PR #6 đã merge), cherry-pick commit spec và plan từ `feat/recon-ibis`. Không đụng remote `origin`.
- Simulator và `pipelines/` không import lẫn nhau; chỉ gặp nhau qua OLTP và `landing/` (`decisions/006` §4). Pipeline không bao giờ đọc `.data/answers/`; chỉ test đọc.
- Commit message tiếng Việt, không dòng `Co-Authored-By`. Comment, docstring, tên trong code bằng tiếng Anh.
- OLTP lưu timestamp **naive UTC** (`simulator/src/tohaku_sim/clock.py`); mọi "ngày" nghiệp vụ là giờ VN (UTC+7).
- Ibis: quyết toán T+3 ngày làm việc; tỷ lệ lỗi đối soát 0,5% số capture Ibis; dòng `SB` 21 trường; số tiền minor unit không dấu, chiều ở `CR`/`DR`; không tolerance.
- Phí = `round_half_up(gross × expected_fee_pct / 100) + expected_fixed_fee_minor`, cùng hàm ở simulator và dbt.
- `card_scheme` của biểu phí = nhãn `card_network` OLTP: `Visa`, `Mastercard`, `JCB`, `Napas`.
- Pin mọi dependency mới đúng phiên bản trong `pyproject.toml` và cập nhật `uv.lock`.

## Review Focus

1. File đến **không theo thứ tự** (bản sửa có `mtime` trước bản gốc, file muộn sau file ngày sau): batch hiện hành phải theo `delivered_at` mới nhất, không theo thứ tự nạp. Test ở Task 7 và Task 9.
2. Nạp lại sau crash giữa lúc ghi `raw.ibis_stl_line` và `raw.landing_file`: không dòng trùng. Test ở Task 7.
3. Attempt có nhiều phiên bản `charged` (cập nhật sau khi charged): đúng một sự kiện nội bộ. Test ở Task 10.
4. Capture giờ VN 00:00–06:59 (ngày UTC khác ngày VN): ngày sự kiện và hạn quyết toán theo ngày VN. Test ở Task 3 và Task 10.
5. Đổi biểu phí giữa năm: capture trước và sau ngày hiệu lực dùng đúng dòng SCD2; capture đúng ngày `effective_from` dùng dòng mới. Test ở Task 1 và Task 10.

---

## File Structure

**Simulator** (`simulator/src/tohaku_sim/`)
- `world/calendar.py`: ngày lễ VN, `is_business_day`, `add_business_days`.
- `world/connector_cost.py`: biểu phí Ibis (SCD2), `fee_for`.
- `settle/__init__.py`, `settle/plan.py`: đọc capture Ibis từ OLTP, lập dòng settlement theo ngày (kể cả D3).
- `settle/faults.py`: cài lỗi đối soát và lỗi file, sinh đáp án.
- `writers/ibis_stl.py`: render file STL (header, SB, footer).
- `writers/landing.py`: ghi nguyên tử, đặt `mtime`, xuất CSV tham chiếu.
- `writers/answers.py` (sửa): ghi `recon_breaks.csv`, `file_events.csv`, `settlement_expected.csv.gz`.
- `cli.py` (sửa): lệnh `settle`; `checks/` (sửa): kiểm tra settle.

**Pipeline**
- `pipelines/orchestration/dagster/src/tohaku_lake/landing/ibis.py`: parse + kiểm toàn vẹn file STL (thuần, không I/O mạng).
- `.../landing/reference.py`: parse CSV tham chiếu.
- `.../landing/store.py`: schema và ghi PyIceberg cho `raw.landing_file`, `raw.ibis_stl_line`, `raw.landing_quarantine`, `raw.ref_connector_cost`, `raw.ref_business_calendar`.
- `.../landing/ingest.py`: `ingest_file(path)`: hash, trùng, từ chối, cô lập, ghi.
- `.../assets_landing.py`: sensor, asset, check landing. `definitions.py`, `metrics.py`, `settings.py` (sửa).
- `pipelines/transform/dbt/models/core/`: `stg_ibis_settlement_line.sql`, `settlement_line.sql`, `connector_cost.sql`, `business_calendar.sql`, `recon_capture_event.sql`, `recon_internal.sql`, `recon_file_line.sql`, `schema.yml` (sửa), `sources.yml` (sửa hoặc tạo cho `raw.landing_*`). Macro `macros/fee_minor.sql`.

Vị trí code nạp file trong package Dagster thay vì `pipelines/ingestion/` **[phán đoán]**: cùng project Python với asset dùng nó, tránh thêm một project uv; ghi vào Findings của spec.

---

### Task 1: Lịch ngày làm việc và biểu phí Ibis (simulator)

**Files:**
- Create: `simulator/src/tohaku_sim/world/calendar.py`, `simulator/src/tohaku_sim/world/connector_cost.py`
- Test: `simulator/tests/unit/test_calendar.py`, `simulator/tests/unit/test_connector_cost.py`

**Interfaces:**
- Produces:
  - `HOLIDAYS: dict[date, str]` (ngày lễ VN 2025-10-01 → 2026-12-31, nhãn giả lập theo OQ-05-02)
  - `is_business_day(d: date) -> bool`; `add_business_days(d: date, n: int) -> date` (n ≥ 0; ngày nghỉ được dồn sang ngày làm việc kế tiếp trước khi cộng)
  - `@dataclass(frozen=True) CostRow(connector: str, card_scheme: str, expected_fee_pct: Decimal, expected_fixed_fee_minor: int, currency: str, settlement_delay_days: int, effective_from: date, effective_to: date | None)`
  - `IBIS_COST: tuple[CostRow, ...]`: 4 scheme × 2 phiên bản VND + USD tương ứng, một lần đổi phí `effective_from = 2026-04-01`; `settlement_delay_days = 3`
  - `cost_for(connector: str, card_scheme: str, currency: str, on: date) -> CostRow` (KeyError nếu không có)
  - `fee_minor(gross_minor: int, row: CostRow) -> int` = round half-up của `gross × pct / 100` cộng phí cố định

- [ ] **Step 1: Viết test hỏng**

```python
def test_add_business_days_skips_weekend_and_holiday():
    assert add_business_days(date(2025, 10, 3), 3) == date(2025, 10, 8)    # Fri → Wed
    assert add_business_days(date(2026, 4, 29), 3) == date(2026, 5, 6)    # 30/4, 1/5 nghỉ
def test_weekend_start_rolls_forward_first():
    assert add_business_days(date(2025, 10, 4), 0) == date(2025, 10, 6)
def test_cost_for_switches_on_effective_from():
    assert cost_for("ibis", "Visa", "VND", date(2026, 3, 31)).effective_to == date(2026, 4, 1)
    assert cost_for("ibis", "Visa", "VND", date(2026, 4, 1)).effective_from == date(2026, 4, 1)
def test_scd2_rows_do_not_overlap():  # mỗi (connector, scheme, currency) liên tục, không chồng
def test_every_network_label_has_cost():
    for label in NETWORK_LABELS.values(): cost_for("ibis", label, "VND", date(2025, 10, 1))
def test_fee_minor_rounds_half_up():
    row = replace(IBIS_COST[0], expected_fee_pct=Decimal("2.5"), expected_fixed_fee_minor=0)
    assert fee_minor(1, row) == 0 and fee_minor(20, row) == 1   # 0.025 → 0; 0.5 → 1
```

- [ ] **Step 2:** `uv run --project simulator pytest simulator/tests/unit/test_calendar.py simulator/tests/unit/test_connector_cost.py -v` → FAIL (module not found)
- [ ] **Step 3:** Cài đặt. Tỷ lệ phí trong khoảng `docs/03` §4.3; USD có phí cố định theo cent.
- [ ] **Step 4:** Chạy lại → PASS
- [ ] **Step 5:** `git commit -m "simulator: lịch ngày làm việc VN và biểu phí Ibis (SCD2)"`

### Task 2: Render file STL của Ibis

**Files:**
- Create: `simulator/src/tohaku_sim/writers/ibis_stl.py`
- Test: `simulator/tests/unit/test_ibis_stl.py`

**Interfaces:**
- Consumes: không.
- Produces:
  - `SB_FIELDS: tuple[str, ...]` (21 tên, đúng thứ tự `docs/03` §3.2)
  - `EVENT_CODES = {"payment": "I0001", "payout": "I0400"}` (mã tự đặt, nhãn giả lập; ghi trong README simulator)
  - `@dataclass(frozen=True) StlLine(transaction_id: str, event: str, initiated_at: datetime, completed_at: datetime, direction: Literal["CR","DR"], gross_minor: int, currency: str, fee_minor: int, raw_override: str | None = None)`. `raw_override` là dòng hỏng nguyên văn (Task 4).
  - `render_stl(settlement_date: date, part: int, lines: Sequence[StlLine], *, truncate_after: int | None = None) -> bytes`: CSV UTF-8, mọi trường văn bản trong nháy kép, xuống dòng `\n`; thứ tự `RH FH SH CH SB… SF SC RF RC FF`. `SF`/`RF`: tổng CR, tổng DR, tổng phí; `SC`/`RC`/`FF`: số dòng `SB`. Dòng hỏng tính vào số dòng, không tính vào tổng tiền. `truncate_after` cắt sau N dòng `SB` nhưng giữ footer của file đầy đủ (file cắt cụt).
  - `stl_file_name(settlement_date: date, part: int) -> str` → `STL-<yyyymmdd>.<NN>.002.CSV`

- [ ] **Step 1: Viết test hỏng:** `test_sb_has_21_fields`, `test_record_order`, `test_footer_totals_match_body` (2 CR + 1 DR payout), `test_amounts_are_unsigned_minor`, `test_truncated_file_footer_disagrees_with_body`, `test_malformed_line_counts_but_not_summed`, `test_file_name_part_two` (`STL-20260105.02.002.CSV`), `test_same_input_same_bytes`.
- [ ] **Step 2:** chạy `pytest simulator/tests/unit/test_ibis_stl.py -v` → FAIL
- [ ] **Step 3:** Cài đặt bằng `csv.writer(quoting=QUOTE_NONNUMERIC)`.
- [ ] **Step 4:** → PASS
- [ ] **Step 5:** `git commit -m "simulator: render file settlement STL của Ibis"`

### Task 3: Lập dòng settlement từ OLTP (kể cả D3)

**Files:**
- Create: `simulator/src/tohaku_sim/settle/__init__.py`, `simulator/src/tohaku_sim/settle/plan.py`
- Test: `simulator/tests/unit/test_settle_plan.py`, `simulator/tests/integration/test_settle_read.py`

**Interfaces:**
- Consumes: Task 1 (`add_business_days`, `cost_for`, `fee_minor`).
- Produces:
  - `@dataclass(frozen=True) Capture(attempt_id: str, connector_transaction_id: str, merchant_id: str, amount_minor: int, currency: str, card_network: str, captured_at_utc: datetime)` (naive UTC)
  - `read_ibis_captures(conn) -> list[Capture]`: attempt `connector='ibis' AND status='charged'`, sắp theo `(captured_at_utc, attempt_id)`; `captured_at_utc = modified_at`.
  - `vn_date(ts_utc: datetime) -> date`
  - `@dataclass(frozen=True) Planned(capture: Capture, due_date: date, settlement_date: date, gross_minor: int, fee_minor: int, late: bool)`
  - `plan_settlement(captures: Sequence[Capture], rng: np.random.Generator) -> list[Planned]`: `due_date = add_business_days(vn_date, 3)`; D3: từ capture ngày VN ≥ 2026-03-01, xác suất trễ tăng tuyến tính theo tháng từ ~2% (3/2026) tới 25% (9/2026), dòng trễ có `settlement_date = add_business_days(vn_date, k)`, k đều trong {5,6,7}.

- [ ] **Step 1: Test hỏng (unit):** `test_due_date_uses_vn_day` (capture `2025-10-06 20:30 UTC` → ngày VN 7/10 → due 10/10), `test_no_late_before_march_2026`, `test_late_share_september_between_22_and_28_percent` (10.000 capture giả, seed cố định), `test_late_lines_land_t5_to_t7`, `test_fee_uses_cost_on_vn_day`, `test_same_seed_same_plan`. **Tích hợp** (`TOHAKU_TEST_OLTP_DSN`, tự skip): backfill 1 tuần rồi `read_ibis_captures` chỉ trả attempt Ibis `charged`, mỗi attempt một lần.
- [ ] **Step 2:** chạy → FAIL
- [ ] **Step 3:** Cài đặt.
- [ ] **Step 4:** `uv run --project simulator pytest simulator/tests/unit/test_settle_plan.py simulator/tests/integration/test_settle_read.py -v` → PASS
- [ ] **Step 5:** `git commit -m "simulator: lập dòng settlement Ibis từ OLTP, có câu chuyện D3"`

### Task 4: Cài lỗi và đáp án

**Files:**
- Create: `simulator/src/tohaku_sim/settle/faults.py`
- Modify: `simulator/src/tohaku_sim/writers/answers.py`
- Test: `simulator/tests/unit/test_settle_faults.py`

**Interfaces:**
- Consumes: Task 2 (`StlLine`), Task 3 (`Planned`).
- Produces:
  - `BREAK_SHARES = {"missing_in_file": 25/90, "missing_internal": 10/90, "amount_diff": 15/90, "fee_diff": 15/90, "duplicate_in_file": 15/90, "duplicate_across_files": 10/90}` (bảng `05` §10.1 bỏ lệch tỷ giá, chuẩn hoá)
  - `@dataclass FileSpec(settlement_date: date, part: int, lines: list[StlLine], delivered_at: datetime, truncate_after: int | None = None, kind: str = "normal")`. `kind` ∈ `normal|late|resend|correction|truncated|full_after_truncated`
  - `@dataclass(frozen=True) Break(break_type: str, connector_transaction_id: str, file_name: str | None, settlement_date: date | None, expected_gross_minor: int | None, file_gross_minor: int | None, expected_fee_minor: int | None, file_fee_minor: int | None)`
  - `@dataclass(frozen=True) FileEvent(file_name: str, kind: str, expected_outcome: str, quarantined_rows: int)`
  - `build_files(planned: Sequence[Planned], rng) -> tuple[list[FileSpec], list[Break], list[FileEvent]]`
  - `write_settle_answers(answers_dir: Path, breaks, file_events, planned) -> None` → `recon_breaks.csv`, `file_events.csv`, `settlement_expected.csv.gz` (`connector_transaction_id, vn_event_date, due_date, settlement_date` hoặc rỗng nếu `missing_in_file`)
- Luật (từ spec §3.4): tổng lỗi = round(0,005 × số capture); không cài vào capture đã `late` (D3); file events: 2 `late` (giao trễ 1–2 ngày), 2 `resend` (bytes y hệt, giao sau), 1 `correction` (đủ mọi phần của ngày, ~10 dòng đổi `completed_at`, không chạm dòng có lỗi), 1 `truncated` + `full_after_truncated` hôm sau, ~17 dòng hỏng (`raw_override`), ~4 ngày chia 2 phần (payout chỉ ở phần cuối). `duplicate_across_files`: bản gốc ở ngày không bị sửa. `delivered_at` = 06:00 VN ngày quyết toán, cộng độ trễ.

- [ ] **Step 1: Test hỏng:** `test_break_count_is_half_percent`, `test_break_mix_within_one_of_share`, `test_no_break_on_late_capture`, `test_missing_internal_ids_not_in_oltp_set`, `test_duplicate_in_file_appears_twice_same_file`, `test_correction_changes_no_broken_line`, `test_truncated_followed_by_full_file`, `test_payout_only_in_last_part`, `test_every_capture_has_one_outcome`, `test_answers_roundtrip_csv`.
- [ ] **Step 2:** chạy → FAIL
- [ ] **Step 3:** Cài đặt.
- [ ] **Step 4:** → PASS
- [ ] **Step 5:** `git commit -m "simulator: cài lỗi đối soát và lỗi file Ibis, ghi đáp án"`

### Task 5: Lệnh `tohaku-sim settle`, xuất landing, kiểm tra

**Files:**
- Create: `simulator/src/tohaku_sim/writers/landing.py`
- Modify: `simulator/src/tohaku_sim/cli.py`, `simulator/src/tohaku_sim/checks/report.py`, `simulator/README.md`
- Test: `simulator/tests/unit/test_landing_writer.py`, `simulator/tests/integration/test_cli.py` (thêm)

**Interfaces:**
- Consumes: Task 1–4.
- Produces:
  - `write_atomic(path: Path, data: bytes, delivered_at: datetime) -> None`: ghi `path.with_suffix(".tmp")`, `os.replace`, `os.utime` = `delivered_at`.
  - `export_reference(landing: Path, as_of: date) -> list[Path]`: `reference/connector_cost/connector_cost_<yyyymmdd>.csv` (cột `connector, card_scheme, region_type, card_funding, expected_fee_pct, expected_fixed_fee_minor, currency, settlement_delay_days, effective_from, effective_to, data_origin`), `reference/business_calendar/business_calendar_<yyyymmdd>.csv` (`date, is_business_day, holiday_name, data_origin`, phủ 2025-10-01 → 2026-12-31).
  - CLI: `tohaku-sim settle [--landing-dir .data/landing] [--answers-dir .data/answers] [--seed 42] [--truncate]`. Từ chối nếu `landing/ibis` đã có file mà không có `--truncate`. Seed con cho settle tách khỏi seed backfill.
  - `check` thêm: footer khớp với file `normal`; tỷ lệ lỗi trong ±1 khoản của Task 4; mỗi capture Ibis đúng một kết cục.

- [ ] **Step 1: Test hỏng:** `test_write_atomic_sets_mtime_and_leaves_no_tmp`, `test_reference_csv_columns`, tích hợp `test_settle_twice_same_bytes` (backfill 2 tuần, settle, băm mọi file, `settle --truncate`, so băm), `test_settle_refuses_without_truncate`, `test_check_passes_after_settle`.
- [ ] **Step 2:** chạy → FAIL
- [ ] **Step 3:** Cài đặt; README thêm mục `settle`, bộ mã sự kiện Ibis, hợp đồng landing.
- [ ] **Step 4:** `uv run --project simulator pytest simulator/tests -v` → PASS (tích hợp skip nếu thiếu DSN; chạy với DSN trước khi commit)
- [ ] **Step 5:** `git commit -m "simulator: lệnh settle xuất landing Ibis, biểu phí, lịch và đáp án"`

### Task 6: Bộ đọc file STL và CSV tham chiếu (pipeline, thuần)

**Files:**
- Create: `pipelines/orchestration/dagster/src/tohaku_lake/landing/__init__.py`, `.../landing/ibis.py`, `.../landing/reference.py`
- Test: `pipelines/orchestration/dagster/tests/unit/test_landing_ibis.py`, `.../test_landing_reference.py` (file mẫu viết tay trong `tests/unit/fixtures/landing/`, **không** sinh bằng simulator)

**Interfaces:**
- Produces:
  - `@dataclass(frozen=True) ParsedFile(connector: str, batch_id: str, part: int, sb_rows: list[tuple[int, list[str]]], quarantined: list[tuple[int, str, str]])` (`line_no`, trường / `line_no`, dòng nguyên văn, lỗi)
  - `class RejectedFile(Exception)` có `reason: str`
  - `parse_ibis(name: str, data: bytes) -> ParsedFile`: tên khớp `^STL-(\d{8})\.(\d{2})\.002\.CSV$` (khác thì `RejectedFile("bad_name")`); bỏ BOM, chấp nhận CRLF; kiểm thứ tự loại dòng (`bad_structure`); dòng `SB` khác 21 trường hoặc số tiền không phải số nguyên không âm → cô lập; so `SC/RC/FF` với số dòng `SB` (cả dòng cô lập) và `SF/RF` với tổng dòng hợp lệ → sai thì `RejectedFile("footer_mismatch")`. `batch_id` = `yyyymmdd`.
  - `parse_reference(kind: Literal["connector_cost","business_calendar"], data: bytes) -> list[dict[str, str]]`: kiểm header đúng cột Task 5, khác thì `RejectedFile("bad_header")`.

- [ ] **Step 1: Test hỏng:** `test_valid_file`, `test_footer_count_mismatch_rejected`, `test_footer_total_mismatch_rejected`, `test_missing_ff_rejected`, `test_21_fields_ok_20_quarantined`, `test_non_numeric_amount_quarantined_rest_kept`, `test_empty_file_rejected`, `test_header_only_file_loaded_with_zero_rows`, `test_bom_and_crlf_accepted`, `test_part_two_same_batch`, `test_reference_bad_header_rejected`.
- [ ] **Step 2:** `uv run --project pipelines/orchestration/dagster pytest tests/unit/test_landing_ibis.py tests/unit/test_landing_reference.py -v` (từ thư mục dagster) → FAIL
- [ ] **Step 3:** Cài đặt.
- [ ] **Step 4:** → PASS
- [ ] **Step 5:** `git commit -m "ingestion: đọc và kiểm toàn vẹn file STL Ibis và CSV tham chiếu"`

### Task 7: Ghi `raw.*` bằng PyIceberg, idempotent

**Files:**
- Create: `.../landing/store.py`, `.../landing/ingest.py`
- Modify: `pipelines/orchestration/dagster/pyproject.toml` (thêm `pyiceberg[pyarrow]` pin), `uv.lock`, `.../settings.py` (thêm `landing_dir`, `catalog_uri`, `warehouse`, đọc `TOHAKU_LANDING_DIR`, `TOHAKU_CATALOG_URI`, `TOHAKU_WAREHOUSE`), `docker-compose.yml` (mount landing chỉ đọc vào service Dagster code/daemon; biến môi trường)
- Test: `tests/unit/test_landing_ingest.py` (catalog SQLite tạm của PyIceberg), `tests/integration/test_landing_lake.py` (Lakekeeper thật)

**Interfaces:**
- Consumes: Task 6.
- Produces:
  - `RAW_TABLES = ("landing_file", "ibis_stl_line", "landing_quarantine", "ref_connector_cost", "ref_business_calendar")`, schema theo spec §4.1; cột dữ liệu kiểu `string`, `delivered_at`/`ingested_at` `timestamptz`.
  - `ensure_tables(catalog, namespace: str) -> None`
  - `@dataclass(frozen=True) IngestResult(file_name: str, file_hash: str, status: Literal["loaded","rejected","duplicate"], rows: int, quarantined: int, reason: str | None)`
  - `ingest_file(catalog, namespace: str, root: Path, path: Path, now: datetime) -> IngestResult`: sha256; hash đã có trong `landing_file` → ghi dòng `duplicate` (một lần cho mỗi `(file_hash, file_name, delivered_at)`) và dừng; parse; ghi dòng dữ liệu trước, `landing_file` sau. Trước khi ghi dòng: xoá dòng cũ cùng `file_hash` ở bảng dữ liệu (dọn lần crash trước) **[phán đoán của plan cho §4.2 mục 5]**.
  - `pending_files(root: Path, seen_hashes: set[str]) -> list[Path]`: mọi file dưới `ibis/` và `reference/*/`, sắp theo `(mtime, name)`, bỏ `*.tmp`.

- [ ] **Step 1: Test hỏng:** `test_ingest_twice_no_new_rows`, `test_resend_recorded_duplicate`, `test_rejected_writes_no_rows`, `test_quarantine_rows_written`, `test_crash_between_rows_and_file_record_then_retry_no_duplicates` (giả lập lỗi bằng monkeypatch khi ghi `landing_file`), `test_correction_before_original_mtime_both_loaded`, `test_tmp_files_ignored`. Tích hợp: `test_tables_visible_to_trino` (ghi bằng PyIceberg, đọc bằng Trino qua `trino.py`).
- [ ] **Step 2:** chạy → FAIL
- [ ] **Step 3:** Cài đặt.
- [ ] **Step 4:** unit → PASS; tích hợp trên stack lake (`docker compose -f docker-compose.yml -f infra/services/kafka-connect/lake.compose.yml --profile lake up -d --wait`) → PASS
- [ ] **Step 5:** `git commit -m "ingestion: nạp landing vào raw bằng PyIceberg, chịu file trùng, cắt cụt và crash"`

### Task 8: Dagster sensor, asset, check, metric

**Files:**
- Create: `pipelines/orchestration/dagster/src/tohaku_lake/assets_landing.py`
- Modify: `definitions.py`, `metrics.py`, `infra/monitoring/` (rule alert), `pipelines/orchestration/dagster/README.md`
- Test: `tests/unit/test_assets_landing.py`, `tests/unit/test_metrics.py` (thêm), `tests/integration/test_dagster_lake.py` (thêm)

**Interfaces:**
- Consumes: Task 7.
- Produces:
  - Asset `AssetKey(["raw", "landing"])` materialize mỗi lần nạp một lô; sensor `landing_sensor` (mặc định theo `TOHAKU_DAGSTER_SCHEDULES`, `minimum_interval_seconds=60`), mỗi tick nạp mọi `pending_files` theo thứ tự trong **một** run.
  - Model dbt settlement/đối soát (Task 9, 10) phụ thuộc asset này và dùng `AutomationCondition.eager()` như lát lake.
  - Asset check trên `raw/landing`: `landing_no_rejected_24h` (WARN), `landing_quarantine_rate` (WARN nếu > 1% của một file), `ibis_file_fresh` (ERROR nếu file Ibis mới nhất cũ hơn 2 ngày làm việc theo `raw.ref_business_calendar`).
  - Metric: `tohaku_lake_landing_rejected_files_total{connector}`, `tohaku_lake_landing_newest_file_timestamp_seconds{connector}`; alert `LakeLandingFileRejected`, `LakeLandingStale`. Thêm tên check mới vào `CHECK_NAMES` của exporter.

- [ ] **Step 1: Test hỏng:** `test_sensor_requests_run_when_new_file`, `test_sensor_skips_when_nothing_new`, `test_checks_registered`, `test_metrics_render_landing_samples`, promtool test cho 2 alert mới. Tích hợp: thả 3 file vào landing tạm, materialize, `raw.landing_file` có 3 dòng.
- [ ] **Step 2:** chạy → FAIL
- [ ] **Step 3:** Cài đặt.
- [ ] **Step 4:** unit + promtool + tích hợp → PASS
- [ ] **Step 5:** `git commit -m "orchestration: sensor nạp landing, check và alert cho file settlement"`

### Task 9: dbt: settlement chung và bảng tham chiếu

**Files:**
- Create: `pipelines/transform/dbt/models/core/stg_ibis_settlement_line.sql`, `settlement_line.sql`, `connector_cost.sql`, `business_calendar.sql`, `macros/fee_minor.sql`, `models/raw/sources.yml` (nếu chưa có source cho `raw`)
- Modify: `models/core/schema.yml`
- Test: dbt tests trong `schema.yml`; `tests/integration/test_dbt_settlement.py`

**Interfaces:**
- Consumes: bảng Task 7.
- Produces:
  - `core.settlement_line`: cột `connector, settlement_date, batch_id, event_type ('settled'|'payout'), external_ref, gross_minor (bigint, có dấu), currency, fee_total_minor, net_minor, file_name, line_no, delivered_at`, chỉ batch hiện hành: với mỗi `(connector, batch_id)`, bộ file `loaded` có `max(delivered_at)` của **bản giao mới nhất** (nhóm file của cùng ngày giao trong cùng tick theo `delivered_at` của phần cuối) **[phán đoán của plan]**.
  - `core.connector_cost`, `core.business_calendar`: từ ảnh chụp có `delivered_at` mới nhất; kiểu đúng (`decimal(9,4)`, `date`, `boolean`).
  - Macro `fee_minor(gross, pct, fixed)` = `CAST(floor(gross * pct / 100 + 0.5) AS bigint) + fixed`.
  - dbt test: `unique(file_name, line_no)`, `not_null(external_ref)` cho `settled`, SCD2 không chồng lấn, mọi `card_network` Ibis trong `core.stg_payment_attempt` có biểu phí.

- [ ] **Step 1: Test hỏng (tích hợp):** `test_correction_replaces_whole_batch`, `test_correction_with_earlier_mtime_still_wins_by_delivered_at` (thứ tự nạp đảo, `delivered_at` quyết định), `test_rejected_file_never_current`, `test_parts_of_same_day_both_current`, `test_cr_dr_sign`, `test_fee_macro_matches_simulator` (bảng giá trị cố định giống `test_fee_minor_rounds_half_up`).
- [ ] **Step 2:** chạy → FAIL
- [ ] **Step 3:** Cài đặt.
- [ ] **Step 4:** `dbt build --select +settlement_line connector_cost business_calendar` và test tích hợp → PASS
- [ ] **Step 5:** `git commit -m "transform: settlement chung từ file Ibis, biểu phí và lịch ngày làm việc"`

### Task 10: dbt: đối soát

**Files:**
- Create: `models/core/recon_capture_event.sql`, `recon_internal.sql`, `recon_file_line.sql`
- Modify: `models/core/schema.yml`, `dbt_project.yml` (var `as_of`)
- Test: `tests/integration/test_dbt_recon.py`

**Interfaces:**
- Consumes: Task 9; `core.stg_payment_attempt` (lịch sử, có `source_lsn`).
- Produces:
  - `core.recon_capture_event`: một dòng mỗi attempt Ibis đã từng `charged`: phiên bản `charged` có `source_lsn` nhỏ nhất; `event_date_vn = date(modified_at + 7h)`; `due_date` qua `core.business_calendar` + `settlement_delay_days`; `expected_fee_minor` theo `connector_cost` hiệu lực ngày `event_date_vn`.
  - `core.recon_internal`: `connector, connector_transaction_id, event_date_vn, due_date, gross_minor, expected_fee_minor, file_gross_minor, file_fee_minor, status ('matched'|'matched_with_diff'|'pending'|'missing_in_file'), diff_type ('amount'|'fee'|null), as_of`.
  - `core.recon_file_line`: `file_name, line_no, external_ref, status ('matched'|'missing_internal'|'duplicate'), as_of`. Bản gốc của dòng trùng = nhỏ nhất theo `(delivered_at, file_name, line_no)`. Dòng `payout` không có trong model này.
  - Var `as_of` (date), mặc định `current_date`; model `table`, full rebuild.
  - dbt test: mỗi sự kiện nội bộ đúng một dòng; `status` thuộc tập cho phép; test WARN tổng net các phần = payout.

- [ ] **Step 1: Test hỏng (tích hợp, dữ liệu viết tay vào bảng `raw` + `events` qua fixture):** `test_matched`, `test_amount_diff`, `test_fee_diff`, `test_pending_before_due`, `test_missing_after_due`, `test_missing_internal`, `test_duplicate_in_file_and_across_files`, `test_attempt_updated_after_charged_counts_once`, `test_capture_at_vn_early_morning_uses_vn_date`, `test_fee_change_day_uses_new_row`, `test_late_file_changes_old_result` (chạy với cùng `as_of` trước và sau khi nạp file muộn).
- [ ] **Step 2:** chạy → FAIL
- [ ] **Step 3:** Cài đặt.
- [ ] **Step 4:** → PASS
- [ ] **Step 5:** `git commit -m "transform: đối soát capture Ibis với file settlement"`

### Task 11: Test toàn tuyến A10, tài liệu

**Files:**
- Create: `pipelines/orchestration/dagster/tests/integration/test_recon_ibis_e2e.py`
- Modify: `.github/workflows/lake-integration.yml` (thêm file test), `docs/03-data-sources.md` (§3.2 "22 trường" → "21 trường"), `README.md` (bảng trạng thái), spec (mục "Findings khi xây")

**Interfaces:**
- Consumes: mọi task trước.

- [ ] **Step 1: Viết test:** OLTP test → `backfill --from 2026-02-02 --to 2026-05-04` (gồm đổi phí 1/4 và D3), `settle`, CDC chạy, sensor nạp, dbt build với `as_of = 2026-05-20` và với `as_of = 2026-04-15`. Khẳng định: với `as_of` cuối, mọi khoản trong `recon_breaks.csv` có mặt đúng loại và **không có** khoản lệch nào ngoài đáp án (ghi số liệu recall/báo nhầm vào output test; ngưỡng cứng 0,99/0,01); kết cục từng file khớp `file_events.csv`; `pending`/`missing_in_file`/`matched` khớp `settlement_expected.csv.gz` ở cả hai `as_of`.
- [ ] **Step 2:** chạy trên stack (`TOHAKU_TEST_OLTP_DSN`, profile lake) → sửa tới khi PASS; mọi lệch có giải thích phải thành quy tắc ghi trong spec, không nới ngưỡng.
- [ ] **Step 3:** Chạy toàn bộ: `uv run --project simulator pytest simulator/tests`, unit + tích hợp Dagster, `dbt build`, `ruff check`, promtool → xanh.
- [ ] **Step 4:** Ghi Findings vào spec, sửa `docs/03`, README.
- [ ] **Step 5:** `git commit -m "tests: đối soát Ibis toàn tuyến đạt A10; docs: findings"`
