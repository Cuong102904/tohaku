# Đối soát Ibis (chỉ capture) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Simulator sinh biểu phí, lịch ngày làm việc và file settlement Ibis có cài lỗi kèm đáp án; pipeline nạp chúng vào lake và đối soát với capture trong `core.stg_payment_attempt` theo ngày báo cáo `as_of`, chạy incremental theo khoá và lưu lịch sử trạng thái, đạt A10.

**Architecture:** Simulator thêm lệnh `tohaku-sim settle` đọc OLTP, ghi `landing/` và `.data/answers/`. Dagster thêm sensor nạp landing bằng PyIceberg vào `raw.*` (cùng Lakekeeper, warehouse `tohaku`). dbt thêm các model tag `recon` trong `core` (đối soát là incremental `merge` theo khoá), chạy bằng asset Dagster riêng `recon_dbt` tách khỏi `lake_dbt`, kích hoạt khi có file mới và theo lịch ngày, không theo CDC commit.

**Tech Stack:** Python 3.12, numpy (simulator), psycopg; Dagster 1.13.28 + dagster-dbt, PyIceberg (REST catalog), dbt-trino 1.11.0, Trino 484, Lakekeeper.

**Spec:** `docs/superpowers/specs/2026-11-13-recon-ibis-capture-design.md` (đã đối chiếu với `customer/main` ở `3f28f85`); **Quyết định:** `docs/decisions/010-recon-incremental-and-status-history.md` (đã áp vào spec §4.3, §5.5, §6, §8).

## Global Constraints

- Branch thực thi: `feat/recon-ibis-impl` cắt từ `customer/main` (lát lake đã ở đó), cherry-pick commit spec và plan từ `feat/recon-ibis`. Không đụng remote `origin`.
- Simulator và `pipelines/` không import lẫn nhau; chỉ gặp nhau qua OLTP và `landing/` (`decisions/006` §4). Pipeline không bao giờ đọc `.data/answers/`; chỉ test đọc. Test toàn tuyến gọi simulator qua subprocess, không import.
- Commit message tiếng Việt, không dòng `Co-Authored-By`. Comment, docstring, tên trong code bằng tiếng Anh.
- OLTP lưu timestamp **naive UTC** (`simulator/src/tohaku_sim/clock.py`); `events.payment_attempt.modified_at` là `timestamp(6)` không múi giờ, giá trị UTC. Mọi "ngày" nghiệp vụ là giờ VN (UTC+7). Mọi `delivered_at` / `mtime` là datetime **có múi giờ UTC**; hàm nhận datetime không múi giờ phải `ValueError`.
- Ibis: quyết toán T+3 ngày làm việc; tỷ lệ lỗi đối soát 0,5% số capture Ibis; dòng `SB` 21 trường; số tiền minor unit không dấu, chiều ở `CR`/`DR`; không tolerance. Không có câu chuyện D3 trong lát này.
- Phí = `round_half_up(gross × expected_fee_pct / 100) + expected_fixed_fee_minor`, cùng hàm ở simulator và dbt.
- `card_scheme` của biểu phí = nhãn `card_network` OLTP: `Visa`, `Mastercard`, `JCB`, `Napas`.
- `raw` chỉ ghi thêm, **không bao giờ `DELETE`** (`decisions/009`). Bảng landing không nằm trong `SOURCE_TABLES` (đó là bảng CDC); `maintenance`, `schema_contract`, `raw_observe` của CDC không đụng tới chúng.
- Model dbt của lát này mang tag `recon`; `lake_dbt` đổi thành `select="events core"` + `exclude="tag:recon"`; `recon_dbt` là asset dbt riêng chọn `tag:recon`, có tag run và pool riêng giới hạn 1. Test độ duy nhất quét toàn bảng chỉ chạy ở CI (`var ci_guards`), như `core/schema.yml` hiện có.
- Đối soát (`010`): `recon_capture_event`, `recon_internal`, `recon_file_line` là incremental `merge` theo khoá; `settlement_line`, `connector_cost`, `business_calendar` là `table` dựng lại toàn bộ. `as_of` là var **bắt buộc, không mặc định**, và không giảm giữa các run vào bảng chính (muốn giảm thì `--full-refresh` vào schema riêng). `recon_dbt` không chạy theo thay đổi của `core.stg_payment_attempt`. `core.recon_status_history` chỉ ghi thêm, không `DELETE`.
- Pin mọi dependency mới đúng phiên bản trong `pyproject.toml` và cập nhật `uv.lock`.

## Review Focus

1. File **giao sau `as_of`** vô hình: ở `as_of` giữa cửa sổ, file giao sau đó (kể cả bản sửa) không được làm đổi kết cục. Test ở Task 9, 10 và 13.
2. File đến **không theo thứ tự** và bản sửa ít phần hơn bản gốc: phần hiện hành theo `delivered_at` mới nhất và loại `part > 01` cũ hơn `part = 01` hiện hành (hoặc sau phần có `payout`), không theo thứ tự nạp; `landing_sensor` dùng cursor để bỏ qua tick khi đĩa không đổi mà vẫn bắt đúng file mới/đổi. Test ở Task 7, 8 và 9.
3. Nạp **lặp**: crash giữa lúc ghi dòng và `landing_file`, file gửi lại, hai run chồng nhau: không dòng trùng ở `core`, file gửi lại được ghi `duplicate` đúng một lần. Test ở Task 7, 8, 9.
4. **File lạ** (nhị phân, sai mã hoá, rỗng) chỉ làm chính nó `rejected`; file sau vẫn được nạp. Test ở Task 6 và 7.
5. **Incremental = full-refresh**: tập khoá bị ảnh hưởng không sót (file mới, bản sửa thay batch với khoá chỉ có ở bản cũ, sự kiện CDC mới, `pending` quá hạn, `as_of` tăng làm lộ file, đổi biểu phí hoặc lịch). Watermark lấy lúc bắt đầu run. Có cả test lẫn job kiểm tra định kỳ. Test ở Task 10, 11, 12 và 13.
6. Attempt có nhiều phiên bản; capture giờ VN 00:00–06:59; đổi biểu phí đúng ngày `effective_from`; lệch cả gross lẫn fee (`diff_type = 'both'`): đúng một sự kiện, ngày VN đúng, dòng SCD2 đúng. Test ở Task 1, 3 và 10.

---

## File Structure

**Simulator** (`simulator/src/tohaku_sim/`)
- `world/calendar.py`: ngày lễ VN, `is_business_day`, `add_business_days`.
- `world/connector_cost.py`: biểu phí Ibis (SCD2), `cost_for`, `fee_minor`.
- `settle/__init__.py`, `settle/plan.py`: đọc capture Ibis từ OLTP, lập dòng settlement theo ngày đến hạn.
- `settle/faults.py`: cài lỗi đối soát và lỗi file, sinh đáp án.
- `writers/ibis_stl.py`: render file STL (header, SB, footer).
- `writers/landing.py`: ghi nguyên tử, đặt `mtime`, xuất CSV tham chiếu.
- `writers/answers.py` (sửa): ghi `recon_breaks.csv`, `file_events.csv`, `settlement_expected.csv.gz`.
- `cli.py` (sửa): lệnh `settle`.

**Pipeline** (`pipelines/orchestration/dagster/src/tohaku_lake/`, quyết định trong spec §4)
- `landing/ibis.py`, `landing/reference.py`: parse và kiểm toàn vẹn (thuần, không I/O mạng).
- `landing/store.py`, `landing/ingest.py`: schema và ghi PyIceberg; `ingest_file`, `pending_files`.
- `assets_landing.py`: multi-asset nạp, sensor (kèm cursor `(rel_path, mtime_ns, size_bytes) -> file_hash`), check. `recon_verify.py`: job/schedule và check đối chiếu incremental với full-refresh. `assets_dbt.py`, `definitions.py`, `metrics.py`, `settings.py`, `resources.py`, `checks.py` (sửa); `dagster.yaml` (thêm tag limit).
- `pipelines/transform/dbt/models/core/`: `stg_ibis_settlement_line.sql`, `settlement_line.sql`, `connector_cost.sql`, `business_calendar.sql`, `recon_affected_keys.sql` (ephemeral), `recon_capture_event.sql`, `recon_internal.sql`, `recon_file_line.sql`, `recon_run_input.sql`, `recon_run.sql`, `recon_status_history.sql`, `schema.yml` (sửa); `models/landing_sources.yml` (source `raw.landing_file`, `raw.ibis_stl_line`, `raw.ref_*`); macro `macros/fee_minor.sql`, `macros/record_recon_run.sql` (hook `on-run-end`).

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
- Produces:
  - `SB_FIELDS: tuple[str, ...]` (21 tên, đúng thứ tự `docs/03` §3.2)
  - `EVENT_CODES = {"payment": "I0001", "payout": "I0400"}` (mã tự đặt, nhãn giả lập; ghi trong README simulator)
  - `@dataclass(frozen=True) StlLine(transaction_id: str, event: str, initiated_at: datetime, completed_at: datetime, direction: Literal["CR","DR"], gross_minor: int, currency: str, fee_minor: int, raw_override: str | None = None)`. `raw_override` là dòng hỏng nguyên văn: **dòng thêm**, không thay dòng của capture nào (Task 4).
  - `render_stl(settlement_date: date, part: int, lines: Sequence[StlLine], *, truncate_after: int | None = None) -> bytes`: CSV UTF-8, mọi trường văn bản trong nháy kép, xuống dòng `\n`; thứ tự `RH FH SH CH SB… SF SC RF RC FF`. `SF`/`RF`: tổng CR, tổng DR, tổng phí; `SC`/`RC`/`FF`: số dòng `SB`. Dòng hỏng tính vào số dòng, không tính vào tổng tiền. `truncate_after` cắt sau N dòng `SB` nhưng giữ footer của file đầy đủ (file cắt cụt).
  - `stl_file_name(settlement_date: date, part: int) -> str` → `STL-<yyyymmdd>.<NN>.002.CSV`

- [ ] **Step 1: Viết test hỏng:** `test_sb_has_21_fields`, `test_record_order`, `test_footer_totals_match_body` (2 CR + 1 DR payout), `test_amounts_are_unsigned_minor`, `test_truncated_file_footer_disagrees_with_body`, `test_malformed_line_counts_but_not_summed`, `test_file_name_part_two` (`STL-20260105.02.002.CSV`), `test_same_input_same_bytes`.
- [ ] **Step 2:** chạy `pytest simulator/tests/unit/test_ibis_stl.py -v` → FAIL
- [ ] **Step 3:** Cài đặt bằng `csv.writer(quoting=QUOTE_NONNUMERIC)`.
- [ ] **Step 4:** → PASS
- [ ] **Step 5:** `git commit -m "simulator: render file settlement STL của Ibis"`

### Task 3: Lập dòng settlement từ OLTP

**Files:**
- Create: `simulator/src/tohaku_sim/settle/__init__.py`, `simulator/src/tohaku_sim/settle/plan.py`
- Test: `simulator/tests/unit/test_settle_plan.py`, `simulator/tests/integration/test_settle_read.py`

**Interfaces:**
- Consumes: Task 1 (`add_business_days`, `cost_for`, `fee_minor`).
- Produces:
  - `@dataclass(frozen=True) Capture(attempt_id: str, connector_transaction_id: str, merchant_id: str, amount_minor: int, currency: str, card_network: str, captured_at_utc: datetime)` (naive UTC, như OLTP)
  - `read_ibis_captures(conn) -> list[Capture]`: attempt `connector='ibis' AND status='charged'`, sắp theo `(captured_at_utc, attempt_id)`; `captured_at_utc = modified_at`.
  - `vn_date(ts_utc: datetime) -> date`
  - `@dataclass(frozen=True) Planned(capture: Capture, due_date: date, gross_minor: int, fee_minor: int)`: ngày quyết toán = `due_date = add_business_days(vn_date, 3)`; phí theo `cost_for` ở `vn_date`.
  - `plan_settlement(captures: Sequence[Capture]) -> list[Planned]` (không dùng RNG).

- [ ] **Step 1: Test hỏng (unit):** `test_due_date_uses_vn_day` (capture `2025-10-06 20:30 UTC` → ngày VN 7/10 → due 10/10), `test_fee_uses_cost_on_vn_day` (capture `2026-03-31 17:30 UTC` = 1/4 giờ VN dùng biểu mới), `test_no_attempt_update_after_charged` (mô phỏng N đơn bằng `simulate_order`; sau sự kiện `charged` của một attempt không còn sự kiện nào cho attempt đó, nên `modified_at` hiện tại = thời điểm `charged` đầu tiên, khớp cách dbt lấy ở Task 10). **Tích hợp** (`TOHAKU_TEST_OLTP_DSN`, tự skip): backfill 1 tuần rồi `read_ibis_captures` chỉ trả attempt Ibis `charged`, mỗi attempt một lần.
- [ ] **Step 2:** chạy → FAIL
- [ ] **Step 3:** Cài đặt.
- [ ] **Step 4:** `uv run --project simulator pytest simulator/tests/unit/test_settle_plan.py simulator/tests/integration/test_settle_read.py -v` → PASS
- [ ] **Step 5:** `git commit -m "simulator: lập dòng settlement Ibis từ OLTP"`

### Task 4: Cài lỗi và đáp án

**Files:**
- Create: `simulator/src/tohaku_sim/settle/faults.py`
- Modify: `simulator/src/tohaku_sim/writers/answers.py`
- Test: `simulator/tests/unit/test_settle_faults.py`

**Interfaces:**
- Consumes: Task 2 (`StlLine`), Task 3 (`Planned`).
- Produces:
  - `BREAK_SHARES = {"missing_in_file": 25/90, "missing_internal": 10/90, "amount_diff": 15/90, "fee_diff": 15/90, "duplicate_in_file": 15/90, "duplicate_across_files": 10/90}` (bảng `05` §10.1 bỏ lệch tỷ giá, chuẩn hoá)
  - `@dataclass FileSpec(settlement_date: date, part: int, lines: list[StlLine], delivered_at: datetime, truncate_after: int | None = None, kind: str = "normal")`. `delivered_at` UTC có múi giờ. `kind` ∈ `normal|late|resend|correction|truncated|full_after_truncated`
  - `@dataclass(frozen=True) Break(break_type: str, connector_transaction_id: str, file_name: str | None, settlement_date: date | None, expected_gross_minor: int | None, file_gross_minor: int | None, expected_fee_minor: int | None, file_fee_minor: int | None)`
  - `@dataclass(frozen=True) FileEvent(file_name: str, kind: str, expected_outcome: str, quarantined_rows: int)`
  - `build_files(planned: Sequence[Planned], rng) -> tuple[list[FileSpec], list[Break], list[FileEvent]]`
  - `write_settle_answers(answers_dir: Path, breaks, file_events, specs, planned) -> None` → `recon_breaks.csv`, `file_events.csv`, `settlement_expected.csv.gz` (`connector_transaction_id, vn_event_date, due_date, file_name, delivered_at_utc`; hai cột cuối rỗng nếu `missing_in_file`)
- Luật (từ spec §3.4): tổng lỗi = round(0,005 × số capture); file events (mỗi loại ít nhất một ca): 2 `late` (giao trễ 1–2 ngày, nên `delivered_at` sau `due_date`), 2 `resend` (bytes y hệt, giao sau), 1 `correction` (đủ mọi phần của ngày, ~10 dòng đổi `completed_at`, không chạm dòng có lỗi), 1 `truncated` + `full_after_truncated` hôm sau, ~17 dòng hỏng thêm bằng `raw_override` (dòng **thêm**, không thay capture nào), ~4 ngày chia 2 phần (payout chỉ ở phần cuối). `duplicate_across_files`: bản gốc ở ngày không bị sửa. `delivered_at` = 06:00 VN ngày quyết toán, cộng độ trễ; các phần của cùng một ngày có `delivered_at` khác nhau vài phút.

- [ ] **Step 1: Test hỏng:** `test_break_count_is_half_percent`, `test_break_mix_within_one_of_share`, `test_missing_internal_ids_not_in_oltp_set`, `test_duplicate_in_file_appears_twice_same_file`, `test_correction_changes_no_broken_line`, `test_truncated_followed_by_full_file`, `test_payout_only_in_last_part`, `test_malformed_lines_are_extra_not_replacing` (số dòng `SB` hợp lệ của capture không đổi), `test_every_capture_has_one_outcome`, `test_late_file_delivered_after_due_date`, `test_answers_roundtrip_csv`, `test_naive_delivered_at_rejected`.
- [ ] **Step 2:** chạy → FAIL
- [ ] **Step 3:** Cài đặt.
- [ ] **Step 4:** → PASS
- [ ] **Step 5:** `git commit -m "simulator: cài lỗi đối soát và lỗi file Ibis, ghi đáp án"`

### Task 5: Lệnh `tohaku-sim settle` và xuất landing

**Files:**
- Create: `simulator/src/tohaku_sim/writers/landing.py`
- Modify: `simulator/src/tohaku_sim/cli.py`, `simulator/README.md`
- Test: `simulator/tests/unit/test_landing_writer.py`, `simulator/tests/integration/test_cli.py` (thêm)

**Interfaces:**
- Consumes: Task 1–4.
- Produces:
  - `write_atomic(path: Path, data: bytes, delivered_at: datetime) -> None`: ghi `path.with_suffix(".tmp")`, `os.replace`, `os.utime` = `delivered_at` (UTC có múi giờ; naive thì `ValueError`).
  - `export_reference(landing: Path, as_of: date) -> list[Path]`: `reference/connector_cost/connector_cost_<yyyymmdd>.csv` (cột `connector, card_scheme, region_type, card_funding, expected_fee_pct, expected_fixed_fee_minor, currency, settlement_delay_days, effective_from, effective_to, data_origin`), `reference/business_calendar/business_calendar_<yyyymmdd>.csv` (`date, is_business_day, holiday_name, data_origin`, phủ 2025-10-01 → 2026-12-31).
  - CLI: `tohaku-sim settle [--landing-dir .data/landing] [--answers-dir .data/answers] [--seed 42] [--truncate]`. Từ chối nếu `landing/ibis` đã có file mà không có `--truncate`. Seed con cho settle tách khỏi seed backfill.

- [ ] **Step 1: Test hỏng:** `test_write_atomic_sets_mtime_and_leaves_no_tmp`, `test_reference_csv_columns`, tích hợp `test_settle_twice_same_bytes` (backfill 2 tuần, settle, băm mọi file, `settle --truncate`, so băm), `test_settle_refuses_without_truncate`, `test_settled_footers_match_bodies` (chạy `render` lại mọi file `normal` và so footer với thân).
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
  - `@dataclass(frozen=True) SbRow(line_no: int, raw_line: str, fields: tuple[str, ...])`
  - `@dataclass(frozen=True) ParsedFile(connector: str, batch_id: str, part: int, sb_rows: tuple[SbRow, ...], bad_row_count: int)`
  - `class RejectedFile(Exception)` có `reason: str`
  - `parse_ibis(name: str, data: bytes) -> ParsedFile`: tên khớp `^STL-(\d{8})\.(\d{2})\.002\.CSV$` (khác thì `RejectedFile("bad_name")`); không giải mã được UTF-8 thì `RejectedFile("bad_encoding")`; bỏ BOM, chấp nhận CRLF; kiểm thứ tự loại dòng (`bad_structure`). **Mọi** dòng `SB` được trả về, kể cả dòng hỏng (khác 21 trường hoặc số tiền không phải số nguyên không âm), `bad_row_count` đếm chúng. `SC/RC/FF` so với số dòng `SB` (cả dòng hỏng); `SF/RF` so với tổng các dòng hợp lệ; sai thì `RejectedFile("footer_mismatch")`. `batch_id` = `yyyymmdd`.
  - `parse_reference(kind: Literal["connector_cost","business_calendar"], data: bytes) -> list[dict[str, str]]`: kiểm header đúng cột Task 5, khác thì `RejectedFile("bad_header")`; cũng `bad_encoding`.

- [ ] **Step 1: Test hỏng:** `test_valid_file`, `test_footer_count_mismatch_rejected`, `test_footer_total_mismatch_rejected`, `test_missing_ff_rejected`, `test_21_fields_ok_20_kept_as_bad_row`, `test_non_numeric_amount_kept_as_bad_row_rest_loaded`, `test_bad_row_kept_verbatim`, `test_empty_file_rejected`, `test_binary_garbage_rejected_bad_encoding`, `test_header_only_file_loaded_with_zero_rows`, `test_bom_and_crlf_accepted`, `test_part_two_same_batch`, `test_reference_bad_header_rejected`.
- [ ] **Step 2:** `uv run --project pipelines/orchestration/dagster pytest tests/unit/test_landing_ibis.py tests/unit/test_landing_reference.py -v` (từ thư mục dagster) → FAIL
- [ ] **Step 3:** Cài đặt.
- [ ] **Step 4:** → PASS
- [ ] **Step 5:** `git commit -m "ingestion: đọc và kiểm toàn vẹn file STL Ibis và CSV tham chiếu"`

### Task 7: Ghi `raw.*` bằng PyIceberg, chỉ ghi thêm

**Files:**
- Create: `.../landing/store.py`, `.../landing/ingest.py`
- Modify: `pipelines/orchestration/dagster/pyproject.toml` (thêm `pyiceberg[pyarrow]` pin), `uv.lock`, `.../settings.py` (thêm `landing_dir` từ `TOHAKU_LANDING_DIR` và `warehouse` từ `TOHAKU_WAREHOUSE`, mặc định `tohaku`), `.../resources.py` (`LakeResource` thêm `landing_dir`, `lakekeeper_url`, `warehouse`), `docker-compose.yml` (mount landing chỉ đọc vào service Dagster code/daemon; biến môi trường)
- Test: `tests/unit/test_landing_ingest.py` (catalog SQLite tạm của PyIceberg), `tests/integration/test_landing_lake.py` (Lakekeeper thật, prefix `test_<run_id>_` qua `LakeFixture`)

**Interfaces:**
- Consumes: Task 6.
- Produces:
  - `RAW_TABLES = ("landing_file", "ibis_stl_line", "ref_connector_cost", "ref_business_calendar")`, schema theo spec §4.1; cột dữ liệu kiểu `string` (`fields` là `list<string>`), `delivered_at`/`ingested_at` `timestamptz`.
  - `ensure_tables(catalog, namespace: str) -> None` (gọi lúc code location khởi động và đầu mỗi lần nạp).
  - `@dataclass(frozen=True) IngestResult(file_name: str, file_hash: str, status: Literal["loaded","rejected","duplicate"], rows: int, bad_rows: int, reason: str | None)`
  - `ingest_file(catalog, namespace: str, root: Path, path: Path, now: datetime) -> IngestResult`: sha256; bộ ba `(file_hash, file_name, delivered_at)` đã có trong `landing_file` thì không làm gì; hash đã có với bộ ba khác → ghi một dòng `duplicate` và dừng; parse (mọi lỗi ở bước này thành `rejected` với `reason` là `RejectedFile.reason` hoặc `unreadable`); ghi dòng dữ liệu trước, `landing_file` **sau cùng**. Không `DELETE`. Lỗi ghi vào catalog không bị bắt.
  - `pending_files(root: Path, seen: set[tuple[str, str, datetime]], known_hashes: dict[tuple[str, int, int], str] | None = None) -> list[tuple[Path, str]]`: mọi file dưới `ibis/` và `reference/*/` (bỏ `*.tmp`) mà bộ ba `(hash, name, delivered_at)` chưa có trong `seen`, sắp theo `(mtime, name)`. Nếu `known_hashes` có `(relative_path, mtime_ns, size_bytes)` khớp thì tái dùng hash không đọc lại đĩa; file mới hoặc đổi `mtime_ns`/`size_bytes` mới băm sha256; trả cả hash.
  - `load_seen_files(catalog, namespace: str) -> tuple[set[tuple[str, str, datetime]], dict[str, str]]`: đọc `raw.landing_file` khi cần kiểm tra file mới/đổi.

- [ ] **Step 1: Test hỏng:** `test_ingest_twice_no_new_rows`, `test_resend_recorded_duplicate_once` (nạp ba lần, đúng một dòng `duplicate`), `test_rejected_writes_no_rows`, `test_bad_rows_written_verbatim`, `test_crash_before_file_record_then_retry` (monkeypatch lỗi khi ghi `landing_file`; sau nạp lại có đúng một dòng `landing_file`, số `(file_hash, line_no)` khác nhau bằng số dòng `SB`, dòng trùng vật lý được phép), `test_poison_file_does_not_block_next` (file nhị phân rồi file hợp lệ: file đầu `rejected`/`unreadable`, file sau `loaded`), `test_correction_before_original_mtime_both_loaded`, `test_tmp_files_ignored`, `test_naive_delivered_at_rejected`, `test_pending_files_reuses_known_hashes_without_reading_disk`. Tích hợp: `test_tables_visible_to_trino` (ghi bằng PyIceberg, đọc bằng Trino qua `trino.py`).
- [ ] **Step 2:** chạy → FAIL
- [ ] **Step 3:** Cài đặt.
- [ ] **Step 4:** unit → PASS; tích hợp trên stack lake (`docker compose -f docker-compose.yml -f infra/services/kafka-connect/lake.compose.yml --profile lake up -d --wait`) → PASS
- [ ] **Step 5:** `git commit -m "ingestion: nạp landing vào raw bằng PyIceberg, chịu file trùng, cắt cụt và crash"`

### Task 8: Dagster: nạp, tách `recon_dbt`, check, metric

**Files:**
- Create: `pipelines/orchestration/dagster/src/tohaku_lake/assets_landing.py`
- Modify: `assets_dbt.py` (`lake_dbt` thêm `exclude="tag:recon"`; thêm `recon_dbt` và `recon_dbt_job`), `definitions.py`, `checks.py` (`ALL_CHECKS`), `metrics.py` (`CHECK_NAMES` và metric mới), `pipelines/orchestration/dagster/dagster.yaml` (tag limit `tohaku/landing` = 1; `recon_dbt` tag và pool giới hạn 1), `infra/monitoring/prometheus/alerts.yml` và `alerts.test.yml`, `pipelines/orchestration/dagster/README.md`
- Test: `tests/unit/test_assets_landing.py`, `tests/unit/test_metrics.py` (thêm), `tests/unit/test_instance_config.py` (thêm), `tests/integration/test_dagster_lake.py` (thêm)

**Interfaces:**
- Consumes: Task 7.
- Produces:
  - Multi-asset `landing_ingest` với `AssetSpec` cho khoá `raw/landing_file`, `raw/ibis_stl_line`, `raw/ref_connector_cost`, `raw/ref_business_calendar` (trùng khoá `source` của dbt, để `recon_dbt` phụ thuộc chúng). Sensor `landing_sensor` (mặc định theo `TOHAKU_DAGSTER_SCHEDULES`, `minimum_interval_seconds=60`): lưu cursor JSON trong Dagster ánh xạ `(relative_path, mtime_ns, size_bytes) -> file_hash` chỉ cho các file **đã xác nhận có trong `raw.landing_file`**. Mỗi tick `stat` đĩa: nếu mọi file khớp cursor thì `SkipReason` ngay (`< 1 ms`, không đọc file băm sha256 và không gọi Iceberg catalog); nếu có file mới hoặc đổi `mtime_ns`/`size_bytes` mới đối chiếu `raw.landing_file`, nạp mọi `pending_files` theo thứ tự trong **một** run (`run_key` = băm của tập bộ ba, tag run `tohaku/landing: "1"`). Cursor chỉ cập nhật cho file đã có trong `raw.landing_file` (đồng bộ lại từ `raw.landing_file` khi cursor trống/reset).
  - `recon_dbt`: `@dbt_assets(select="tag:recon", name="recon_dbt", pool=...)` cùng translator; `lake_dbt` và `recon_dbt` có tập node rời nhau. Điều kiện tự động hoá: `AutomationCondition.eager()` **bỏ tín hiệu của `core.stg_payment_attempt`** (`.ignore(...)` hoặc tương đương; xác nhận API ở Dagster 1.13.28), cộng schedule hằng ngày sau 06:00 giờ VN (`recon_dbt_daily`, theo `TOHAKU_DAGSTER_SCHEDULES`). Run truyền `--vars` với `as_of` = ngày VN hiện tại. Chạy `dbt build --select tag:recon`.
  - Asset check (thêm vào `ALL_CHECKS`): `landing_no_rejected_24h` (WARN), `ibis_file_fresh` (ERROR nếu file Ibis mới nhất cũ hơn 2 ngày làm việc tính từ ảnh chụp lịch có `delivered_at` mới nhất; hàm tính `ibis_file_age_business_days(now, newest_file, calendar_rows) -> int` nhận `now`).
  - Metric: `tohaku_lake_landing_rejected_files_total{connector}`, `tohaku_lake_landing_newest_file_timestamp_seconds{connector}`; alert `LakeLandingFileRejected`, `LakeLandingStale`. README ghi: ở local alert `LakeLandingStale` và check `ibis_file_fresh` đỏ vì dữ liệu giả lập dừng ở quá khứ.

- [ ] **Step 1: Test hỏng:** `test_sensor_requests_run_when_new_file`, `test_sensor_skips_when_nothing_new`, `test_sensor_skips_via_cursor_without_hashing_or_catalog`, `test_sensor_rehashes_when_mtime_or_size_changes`, `test_sensor_cursor_not_updated_for_failed_ingest`, `test_sensor_run_key_stable_for_same_files`, `test_landing_run_tag_limit_in_dagster_yaml`, `test_lake_dbt_and_recon_dbt_disjoint` (không node nào thuộc cả hai), `test_lake_dbt_runs_without_landing_tables` (`lake_dbt` không chọn model `recon`), `test_recon_dbt_not_triggered_by_cdc_asset` (điều kiện không phụ thuộc `stg_payment_attempt`), `test_recon_dbt_triggered_by_landing_ingest`, `test_recon_daily_schedule_registered`, `test_recon_run_passes_as_of_vn_date` (23:30 UTC → ngày VN kế tiếp), `test_checks_registered`, `test_ibis_file_age_uses_given_now_and_latest_calendar`, `test_metrics_render_landing_samples`, promtool test cho 2 alert mới. Tích hợp: thả 3 file vào landing tạm, materialize `landing_ingest`, `raw.landing_file` có 3 dòng.
- [ ] **Step 2:** chạy → FAIL
- [ ] **Step 3:** Cài đặt.
- [ ] **Step 4:** unit + promtool + tích hợp → PASS; `dbt parse` không lỗi
- [ ] **Step 5:** `git commit -m "orchestration: sensor nạp landing, recon_dbt tách khỏi lake_dbt, check và alert"`

### Task 9: dbt: settlement chung và bảng tham chiếu

**Files:**
- Create: `pipelines/transform/dbt/models/core/stg_ibis_settlement_line.sql`, `settlement_line.sql`, `connector_cost.sql`, `business_calendar.sql`, `macros/fee_minor.sql`, `models/landing_sources.yml`
- Modify: `models/core/schema.yml`, `dbt_project.yml` (var `as_of` bắt buộc, không mặc định; tag `recon` cho các model này; `settlement_line`, `connector_cost`, `business_calendar` là `table`)
- Test: dbt tests trong `schema.yml`; `tests/integration/test_dbt_settlement.py`

**Interfaces:**
- Consumes: bảng Task 7.
- Produces:
  - `core.settlement_line`: cột `connector, settlement_date, batch_id, part, event_type ('settled'|'payout'), external_ref, gross_minor (bigint, có dấu), currency, fee_total_minor, net_minor, file_name, line_no, delivered_at`. Thứ tự: (1) chỉ xét file `loaded` có `delivered_at` ≤ hết ngày `as_of` giờ VN; (2) với mỗi `(connector, batch_id, part)`, chọn file có `delivered_at` mới nhất; (3) loại mọi `part > 01` có `delivered_at < delivered_at(part = 01 hiện hành)` và mọi `part > K` nếu `part = K` đã chứa dòng `payout` (bản sửa ít phần hơn bản gốc sẽ xoá sạch phần dư cũ); (4) khử trùng vật lý `(file_hash, line_no)`; (5) bỏ dòng không hợp lệ (số trường ≠ 21 hoặc số tiền không phải số nguyên không âm).
  - `core.connector_cost`, `core.business_calendar`: từ ảnh chụp có `delivered_at` mới nhất (và ≤ `as_of`); kiểu đúng (`decimal(9,4)`, `date`, `boolean`).
  - Macro `fee_minor(gross, pct, fixed)` = `CAST(floor(gross * pct / 100 + 0.5) AS bigint) + fixed` (`pct` kiểu `decimal`, không `double`).
  - dbt test: `unique(file_name, line_no)` (CI), `not_null(external_ref)` cho `settled`, SCD2 không chồng lấn, mọi `card_network` Ibis trong `core.stg_payment_attempt` có biểu phí (CI).

- [ ] **Step 1: Test hỏng (tích hợp):** `test_correction_replaces_whole_batch`, `test_single_part_correction_drops_old_second_part`, `test_correction_with_earlier_mtime_still_wins_by_delivered_at` (thứ tự nạp đảo, `delivered_at` quyết định), `test_file_delivered_after_as_of_is_invisible` (cùng dữ liệu, hai `as_of`), `test_rejected_file_never_current`, `test_parts_of_same_day_both_current` (phần 02 giao sau phần 01 vài phút, cả hai còn), `test_physical_duplicates_collapsed`, `test_bad_rows_excluded`, `test_cr_dr_sign`, `test_fee_macro_matches_simulator` (bảng giá trị cố định giống `test_fee_minor_rounds_half_up`).
- [ ] **Step 2:** chạy → FAIL
- [ ] **Step 3:** Cài đặt.
- [ ] **Step 4:** `dbt build --select +settlement_line connector_cost business_calendar --vars '{as_of: 2026-05-15}'` và test tích hợp → PASS
- [ ] **Step 5:** `git commit -m "transform: settlement chung từ file Ibis, biểu phí và lịch ngày làm việc"`

### Task 10: dbt: đối soát incremental theo khoá

**Files:**
- Create: `models/core/recon_affected_keys.sql` (ephemeral), `recon_capture_event.sql`, `recon_internal.sql`, `recon_file_line.sql`
- Modify: `models/core/schema.yml`
- Test: `tests/integration/test_dbt_recon.py`

**Interfaces:**
- Consumes: Task 9; `core.stg_payment_attempt` (lịch sử, có `source_lsn`; `modified_at` là `timestamp(6)` UTC không múi giờ); `core.recon_run_input` (Task 11: `as_of`, `as_of_prev`, watermark mới và cũ). Task 10 dùng một bản stub của `recon_run_input` trong test; Task 11 thay bằng model thật.
- Produces:
  - `core.recon_affected_keys` (ephemeral): tập khoá theo spec §5.5: (1) khoá mọi dòng của mọi file thuộc `(connector, batch_id)` có file mới nạp; (2) khoá sự kiện nội bộ có `source_lsn` > watermark; (3) khoá `pending` có `due_date` < `as_of`; (4) khoá dòng của file có `delivered_at` trong (`as_of_prev`, `as_of`]; (5) khoá bị ảnh hưởng khi ảnh chụp `connector_cost`/`business_calendar` mới khác ảnh trước. Run đầu: mọi khoá.
  - `core.recon_capture_event` (incremental `merge`, `unique_key = (connector, connector_transaction_id)`): một dòng mỗi attempt Ibis đã từng `charged`: phiên bản `charged` có `source_lsn` nhỏ nhất; `event_date_vn = date(modified_at + interval '7' hour)`; `due_date` qua `core.business_calendar` + `settlement_delay_days`; `expected_fee_minor` theo `connector_cost` hiệu lực ngày `event_date_vn`.
  - `core.recon_internal` (incremental `merge`, cùng khoá): `connector, connector_transaction_id, event_date_vn, due_date, gross_minor, expected_fee_minor, file_gross_minor, file_fee_minor, status ('matched'|'matched_with_diff'|'pending'|'missing_in_file'), diff_type ('amount'|'fee'|'both'|null), as_of`. Partition theo tháng của `due_date`.
  - `core.recon_file_line` (incremental `merge`, `unique_key = (file_name, line_no)`): `file_name, line_no, external_ref, status ('matched'|'missing_internal'|'duplicate'), as_of`. Bản gốc của dòng trùng = nhỏ nhất theo `(delivered_at, file_name, line_no)`. Dòng `payout` không có trong model này. Partition theo tháng của `settlement_date`.
  - Var `as_of` (date, dùng chung với Task 9) **bắt buộc**, không có giá trị mặc định; tag `recon`.
  - dbt test: mỗi sự kiện nội bộ đúng một dòng (CI); `status` thuộc tập cho phép; `diff_type` trong `('amount','fee','both')`; test WARN tổng net các phần = payout.

- [ ] **Step 1: Test hỏng (tích hợp, dữ liệu viết tay vào bảng `raw` + `events` qua fixture có kiểu cột đúng như `type_maps`):** `test_matched`, `test_amount_diff`, `test_fee_diff`, `test_amount_and_fee_both_diff`, `test_pending_before_due`, `test_missing_after_due`, `test_missing_internal`, `test_duplicate_in_file_and_across_files`, `test_attempt_updated_after_charged_counts_once`, `test_capture_at_vn_early_morning_uses_vn_date` (`2026-01-05 18:30 UTC`), `test_fee_change_day_uses_new_row`, `test_late_file_changes_old_result` (cùng `as_of` sau ngày file muộn giao, kết quả đổi `missing_in_file` → `matched` khi `as_of` tăng qua `delivered_at`), `test_file_delivered_after_as_of_is_invisible` (`pending` thay vì `matched`).
  Incremental (mỗi ca chạy incremental nối tiếp rồi `--full-refresh` vào schema riêng và so từng dòng): `test_incremental_equals_full_refresh_late_file`, `..._out_of_order_correction`, `test_correction_recomputes_keys_only_in_old_batch` (khoá chỉ có ở bản bị thay chuyển `matched` → `pending`/`missing_in_file`), `..._new_capture_between_runs`, `..._pending_turns_missing_when_as_of_advances`, `..._as_of_advance_reveals_ingested_file` (nguồn 4 của tập khoá), `..._connector_cost_change_recomputes_keys` (nguồn 5), `test_second_run_without_new_input_merges_zero_rows` (tập khoá rỗng, không đổi snapshot dữ liệu của bảng).
- [ ] **Step 2:** chạy → FAIL
- [ ] **Step 3:** Cài đặt. Trước khi chốt `merge`, chạy lại phép thử `dbt-trino` merge trên Iceberg của `010` nếu phiên bản thay đổi.
- [ ] **Step 4:** → PASS
- [ ] **Step 5:** `git commit -m "transform: đối soát capture Ibis incremental theo khoá"`

### Task 11: Watermark, `as_of` không giảm, lịch sử trạng thái

**Files:**
- Create: `models/core/recon_run_input.sql`, `recon_run.sql`, `recon_status_history.sql`, `macros/record_recon_run.sql`
- Modify: `dbt_project.yml` (`on-run-end` cho tag `recon`), `models/core/schema.yml`
- Test: `tests/integration/test_dbt_recon_history.py`

**Interfaces:**
- Consumes: Task 10.
- Produces:
  - `core.recon_run_input` (table, một dòng, dựng đầu run): `run_id, as_of, as_of_prev, ingested_at_max, source_lsn_max` (quan sát lúc bắt đầu run), `ingested_at_prev, source_lsn_prev` (từ dòng mới nhất của `core.recon_run`, rỗng ở run đầu). Lỗi (dbt `exception`) nếu `as_of` < `as_of_prev`.
  - `core.recon_run` (incremental `append`): dòng của `recon_run_input` thêm vào bởi hook `on-run-end` **chỉ khi toàn run thành công**; thêm `computed_at`. Watermark không tính lại ở cuối run.
  - `core.recon_status_history` (incremental `append`, không `DELETE`): `subject ('capture_event'|'file_line'), subject_key, status, diff_type, as_of, run_id, computed_at`; mỗi run thêm một dòng cho mỗi khoá bị ảnh hưởng có `status` hoặc `diff_type` khác dòng lịch sử gần nhất của khoá (hoặc chưa có dòng). Partition theo tháng của `computed_at`.

- [ ] **Step 1: Test hỏng:** `test_as_of_decrease_fails_and_writes_nothing`, `test_full_refresh_other_schema_allows_smaller_as_of`, `test_run_row_written_only_on_success` (run lỗi giữa chừng thì watermark không tiến, run sau nhặt lại), `test_watermark_is_value_at_run_start` (dòng nạp sau khi `recon_run_input` dựng xong được nhặt ở run kế tiếp, không bị mất), `test_history_appends_only_on_status_change`, `test_history_answers_status_at_past_as_of` (khoản `pending` ở 04-10, `matched` ở 05-15 → hai dòng; hỏi ngày 04-20 trả `pending`), `test_history_not_deleted_by_full_refresh_of_main_tables`.
- [ ] **Step 2:** chạy → FAIL
- [ ] **Step 3:** Cài đặt.
- [ ] **Step 4:** → PASS
- [ ] **Step 5:** `git commit -m "transform: watermark, as_of không giảm và lịch sử trạng thái đối soát"`

### Task 12: Job lưới an toàn đối chiếu full-refresh định kỳ (Dagster)

**Files:**
- Create: `pipelines/orchestration/dagster/src/tohaku_lake/recon_verify.py`
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/checks.py` (`ALL_CHECKS`), `definitions.py` (job + schedule), `metrics.py` (`CHECK_NAMES` + metric sai khác), `infra/monitoring/prometheus/alerts.yml` và `alerts.test.yml`
- Test: `pipelines/orchestration/dagster/tests/unit/test_recon_verify.py`, `pipelines/orchestration/dagster/tests/integration/test_recon_verify_lake.py`

**Interfaces:**
- Consumes: Task 8, 10, 11 (`core.recon_run`, các model `tag:recon`).
- Produces:
  - Hàm `diff_recon_tables(trino_url, main_core_ns, verify_core_ns) -> list[TableDiff]`: so `recon_capture_event`, `recon_internal`, `recon_file_line` giữa hai schema bằng `EXCEPT` hai chiều trên Trino, trả số dòng thừa/thiếu ở mỗi bảng.
  - Job `recon_verify_job` + lịch `recon_verify_schedule` (hằng tuần, mặc định theo `TOHAKU_DAGSTER_SCHEDULES`): đọc `as_of` mới nhất từ `core.recon_run` (nếu chưa có run thì skip); chạy `dbt build --select tag:recon --full-refresh --target-schema <prefix>core_verify --vars '{as_of: ...}'` (dùng pool riêng hoặc không chạy trùng `recon_dbt` trên `core` chính vì ghi vào schema tạm, kèm tag `tohaku/recon-verify: "1"` giới hạn 1); chạy `diff_recon_tables`; luôn dọn schema tạm trong `finally` (trừ khi giữ để debug qua cờ cấu hình); ghi kết quả `AssetCheckResult` cho `recon_incremental_matches_full_refresh` (`ERROR` nếu có sai khác).
  - Metric `tohaku_lake_recon_verify_diff_rows_total{table}` và alert `LakeReconIncrementalDrift` (`promtool test` xanh).

- [ ] **Step 1: Test hỏng:** unit `test_diff_sql_uses_both_directions`, `test_verify_skips_when_no_recon_run`, `test_verify_schedule_registered`, `test_verify_cleans_temp_schema_on_failure`, promtool test cho `LakeReconIncrementalDrift`. Tích hợp: tạo sai khác cố ý giữa `core` và full-refresh → check `recon_incremental_matches_full_refresh` đỏ và schema tạm được dọn; khi khớp → check xanh.
- [ ] **Step 2:** chạy → FAIL
- [ ] **Step 3:** Cài đặt.
- [ ] **Step 4:** unit + promtool + tích hợp → PASS
- [ ] **Step 5:** `git commit -m "orchestration: job lưới an toàn đối chiếu recon incremental với full-refresh"`

### Task 13: Test toàn tuyến A10, tài liệu

**Files:**
- Create: `pipelines/orchestration/dagster/tests/integration/test_recon_ibis_e2e.py`
- Modify: `.github/workflows/lake-integration.yml` (thêm service Postgres cùng phiên bản với `infra/services/versions.lock.json` và biến `TOHAKU_TEST_OLTP_DSN`), `docs/03-data-sources.md` (§3.2 "22 trường" → "21 trường"), `README.md` (bảng trạng thái), spec (mục "Findings khi xây")
- Interfaces: Consumes mọi task trước.

- [ ] **Step 1: Viết test:** OLTP test → `backfill --from 2026-03-16 --to 2026-04-30` (gồm đổi phí 1/4), `settle` qua subprocess; đưa dòng `payment_attempt`/`payment_intent` vào Kafka bằng `DebeziumFixtureProducer` (một event `r` mỗi dòng, `lsn` tăng dần), sink thật nạp `raw`, sensor nạp landing, chạy `lake_dbt` rồi `recon_dbt` **incremental nối tiếp** với `as_of = 2026-04-10` rồi `as_of = 2026-05-15`. Khẳng định: với `as_of` cuối, mọi khoản trong `recon_breaks.csv` có mặt đúng loại và **không có** khoản lệch nào ngoài đáp án (ghi recall/báo nhầm vào output test; ngưỡng cứng 0,99/0,01); kết cục từng file khớp `file_events.csv`; `pending`/`missing_in_file`/`matched` khớp `settlement_expected.csv.gz` suy theo `as_of` ở cả hai ngày (ở 2026-04-10 file giao sau đó phải vô hình). Khẳng định thêm: (a) sau mỗi `as_of`, `recon_capture_event`, `recon_internal`, `recon_file_line` bằng từng dòng kết quả `--full-refresh` vào schema riêng (spec §6 mục 6); (b) `core.recon_status_history` có khoản `pending` ở 2026-04-10 rồi `matched` ở 2026-05-15 theo đúng thứ tự. Debezium thật không nằm trong test (spec §6).
- [ ] **Step 2:** chạy trên stack (`TOHAKU_TEST_OLTP_DSN`, profile lake) → sửa tới khi PASS; mọi lệch có giải thích phải thành quy tắc ghi trong spec, không nới ngưỡng.
- [ ] **Step 3:** Chạy toàn bộ: `uv run --project simulator pytest simulator/tests`, unit + tích hợp Dagster, `dbt build`, `ruff check`, promtool → xanh.
- [ ] **Step 4:** Ghi Findings vào spec, sửa `docs/03`, README.
- [ ] **Step 5:** `git commit -m "tests: đối soát Ibis toàn tuyến đạt A10; docs: findings"`
