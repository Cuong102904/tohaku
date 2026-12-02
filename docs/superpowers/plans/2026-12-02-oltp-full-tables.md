# Kế hoạch triển khai: Đưa trọn bộ 11 bảng OLTP còn lại vào lake (`raw → events → core`)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Đưa toàn bộ 11 bảng OLTP Hyperswitch v1 còn lại (`merchant_account`, `business_profile`, `merchant_connector_account`, `gateway_status_map`, `captures`, `refund`, `dispute`, `customers`, `address`, `blocklist`, `fraud_check`) đi trọn tuyến từ `simulator → Postgres OLTP → Debezium CDC → Kafka/Apicurio → Iceberg raw → dbt events → core`, có kiểm thử đầy đủ và đối soát CDC `missing = 0, extra = 0, mismatched = 0` trên cả 13 bảng.

**Architecture:** Giữ nguyên kiến trúc 1 Debezium connector + 1 Iceberg Sink connector + tầng Lake `raw → events → core` (`cdc_flatten` / `cdc_dedup`), mở rộng cấu hình động từ `column-policy.yaml` và `type_maps/*.yml`. Đặc tả khóa `public.blocklist` qua `message_keys` (`merchant_id, fingerprint_id, profile_id`) để bù việc bảng không có `PRIMARY KEY` trong PostgreSQL, thêm nhánh `cdc_empty_events` khi `raw.<table>` chưa tồn tại (ví dụ `fraud_check` 0 dòng), và mở rộng simulator sinh thực thể nền + vòng đời sau capture với mô hình transaction theo giờ và `world_initialized()` tách khỏi `resume_point()`.

**Tech Stack:** Python (`tohaku_cdc`, `tohaku_lake`, `tohaku_sim`, `psycopg`, `pytest`, `ruff`), PostgreSQL 17.11 (Hyperswitch v1 schema `1592793`), Debezium Server/Connect + Apicurio Registry + Kafka, Apache Iceberg Connect Sink, Trino + dbt (`dbt-trino`), Dagster.

**Spec:** [docs/superpowers/specs/2026-12-01-oltp-full-tables-design.md](../specs/2026-12-01-oltp-full-tables-design.md)

## Global Constraints

- Mọi schema nguồn bám sát Hyperswitch v1 commit `1592793d526a62dc08e70f4480ea16eed1728301`; **không** sửa migration nguồn và **không** copy code Hyperswitch (`docs/decisions/001`).
- Tổng 13 bảng OLTP = 487 cột (179 cột của 2 bảng cũ + 308 cột của 11 bảng mới: 195 giữ, 113 loại). Cấm tuyệt đối mọi cột `BYTEA`, `JSON`, `JSONB`, `JSON[]`, `JSONB[]`, `TEXT[]`, khóa bí mật hoặc PII vào Kafka / Lake.
- `simulator/` và `pipelines/` **không bao giờ import lẫn nhau**; dùng tên connector/acquirer hư cấu (`kestrel`, `heron`, `ibis`) và 100% dữ liệu giả lập.
- Mọi lệnh shell (`ls`, `cat`, `grep`, `find`, `git`, `docker`, `pytest`, `ruff`...) chạy qua tiền tố `rtk` (trừ trường hợp debug cụ thể dùng `rtk proxy`).
- Code, tên hàm/biến, docstring và comment inline viết bằng **tiếng Anh** (comment ngắn gọn, chỉ giải thích "vì sao", không kể lại code); tài liệu trong `docs/` viết bằng **tiếng Việt**.
- Trên local container Trino bị giới hạn `2g` RAM: luôn giữ `TOHAKU_DBT_THREADS=1` khi chạy `dbt` nhiều model để tránh OOM (`Exit 137`).
- Mọi thay đổi đều kiểm tra `ruff check` và `ruff format --check` sạch trên toàn bộ code đụng tới.
- Theo `AGENTS.md`: **không** tự ý `git commit` hay `git push` khi chưa có yêu cầu trực tiếp từ người dùng.

## Execution Graph (Song song hóa)

Vì `pipelines/` và `simulator/` hoàn toàn độc lập về code (không import lẫn nhau), có thể chạy song song 2 nhánh bằng subagent:
- **Nhánh A (Pipeline):** `Task 1 → Task 2 → Task 3 → Task 4 → Task 5 → Task 6`
- **Nhánh B (Simulator):** `Task 7 → Task 8 → Task 9 → Task 10 → Task 11`
- **Hợp nhất:** `Task 12` (chỉ chạy sau khi cả Nhánh A và Nhánh B hoàn tất).
- *Lưu ý tài nguyên dùng chung:* Unit test của 2 nhánh chạy song song hoàn toàn an toàn; riêng các bài integration test dùng chung DB `oltp_test` hoặc Docker stack local (Task 2/3/4/6/7/11) cần chạy tuần tự hoặc dùng DB tách biệt để tránh tranh chấp `TRUNCATE`.

## Review Focus

1. **`profile_id` nullable trên `public.blocklist` ở mọi điểm ghép khóa:** `cdc_dedup` nhóm đúng các giá trị `NULL`, `reconcile.py` so khớp `effective_keys` gồm `None`, và đối chiếu 1-1 từ `core.stg_blocklist` sang `public.blocklist` dùng `IS NOT DISTINCT FROM` thay vì `=`. Được khóa test ở **Task 2**, **Task 5**, **Task 6**.
2. **Crash ngay giữa `Hour 0` khi `initial_blocklist_count = 0`:** tách kiểm tra `world_initialized(conn)` (`EXISTS (SELECT 1 FROM merchant_account)`) khỏi `resume_point()`, ghi thực thể init với timestamp `window_start - 1 giây` trong 1 transaction nguyên tử + `ON CONFLICT DO NOTHING` để vừa không init lặp vừa không bỏ sót `Hour 0`. Được khóa test ở **Task 7**, **Task 11**.
3. **Hai dispute gian lận cùng `(merchant_id, fingerprint_id, profile_id)` rơi vào cửa sổ trễ 1–3 ngày:** theo dõi tập `known_or_scheduled` ngay khi lên lịch, kiểm tra lại lúc emit trong `engine.py`, kèm `ON CONFLICT DO NOTHING` khi ghi `blocklist`. Được khóa test ở **Task 10**.
4. **Bảng `raw.fraud_check` chưa tồn tại (0 dòng) rồi về sau mới có dòng đầu tiên:** `events_load.sql` tạo bảng rỗng đúng schema contract qua `cdc_empty_events(type_map)`, sau đó lần chạy incremental kế tiếp thấy `loaded` rỗng sẽ nạp trọn bộ dữ liệu mới mà không cần `--full-refresh`. Được khóa test ở **Task 5**, **Task 6**.
5. **Bài test hiện có (`test_recon_ibis_e2e.py`) chỉ chạy 2 bảng `payment_intent` + `payment_attempt`:** toàn bộ `lake_dbt` và `recon_capture_event.sql` (JOIN dạng `LEFT JOIN` sang `stg_merchant_connector_account` có thể rỗng) vẫn chạy xanh 100%, không hồi quy. Được khóa test ở **Task 5**, **Task 6**.

---

## File Structure

### 1. Debezium CDC (`pipelines/ingestion/debezium/`)
- Modify: `connectors/column-policy.yaml` — khai báo đầy đủ 13 bảng + `cdc.heartbeat` (đủ 487 cột), `keys["public.blocklist"]: []`, `message_keys["public.blocklist"]: ["merchant_id", "fingerprint_id", "profile_id"]`.
- Modify: `src/tohaku_cdc/policy.py` — thêm `message_keys` vào `ColumnPolicy`, `effective_keys()`, `message_key_columns_param()`.
- Modify: `src/tohaku_cdc/connector.py` — dẫn xuất `output_topics(prefix, policy)`, `table.include.list`, `message.key.columns` từ `policy`.
- Modify: `src/tohaku_cdc/source.py` — phân loại 4 trạng thái publication (`missing`, `exact`, `upgradeable`, `incompatible`).
- Modify: `src/tohaku_cdc/bootstrap.py` — hỗ trợ nâng cấp publication `upgradeable` bằng `ALTER PUBLICATION ... ADD TABLE` kèm `GRANT SELECT` và `REPLICA IDENTITY FULL`.
- Modify: `src/tohaku_cdc/reconcile.py` & `src/tohaku_cdc/reset.py` — dùng `effective_keys(policy, table)`, sort key an toàn với `None` trong `compare()`, và danh sách bảng/topic động từ `policy`.
- Modify: `src/tohaku_cdc/{cli.py,benchmark.py}` & `infra/services/kafka/init-topics.sh` — thêm `--policy` cho `tohaku-cdc reset`, cập nhật toàn bộ caller của `output_topics()`, và bổ sung 11 topic mới vào `init-topics.sh`.
- Modify: `README.md` — bổ sung runbook deploy/rollback 2 → 13 bảng, quy trình re-snapshot sạch và ghi chú trade-off `REPLICA IDENTITY FULL` (tăng WAL, lock `ACCESS EXCLUSIVE` khi `ALTER TABLE`).
- Modify: `tests/unit/{test_policy.py,test_connector.py,test_source.py,test_reconcile.py,test_reset.py}`, `tests/support.py` và `tests/integration/{conftest.py,test_privacy.py,test_streaming.py,test_source_bootstrap.py,test_avro_contract.py,test_registry_durability.py}`.

### 2. Iceberg Sink, Dagster & dbt (`pipelines/ingestion/iceberg-sink/`, `pipelines/orchestration/dagster/`, `pipelines/transform/dbt/`)
- Modify: `pipelines/ingestion/iceberg-sink/connectors/cdc-oltp.json` — liệt kê đủ 13 topic, 13 bảng `raw.*` và 13 `route-regex`.
- Modify: `pipelines/orchestration/dagster/scripts/export-avro-fixtures.sh` — xuất đủ 13 bộ `.avsc` (3 file/bảng) từ Apicurio Registry thật.
- Create: 33 file `.avsc` mới trong `pipelines/orchestration/dagster/tests/fixtures/avro/` (`<table>.Value.avsc`, `<table>-value.avsc`, `<table>-key.avsc` cho 11 bảng mới).
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/{sources.py,maintenance.py,checks.py,assets_dbt.py}` — xử lý 5 bảng `events` không phân vùng trong `optimize_sql()`, loại cột khóa nullable (`blocklist.profile_id`) khỏi `delete_has_payload`, và thêm `stg_merchant_connector_account` vào `.ignore(...)` của `ReconTranslator` (giữ Decision 010).
- Modify: `pipelines/orchestration/dagster/tests/support/producer.py` — mở rộng `TABLES` động cho đủ 13 bảng.
- Modify: `pipelines/transform/dbt/type_maps/column_handling.yml` & Create: 11 file `pipelines/transform/dbt/type_maps/<table>.yml`.
- Modify: `pipelines/transform/dbt/macros/{cdc_flatten.sql,events_load.sql}`.
- Create: 11 file `pipelines/transform/dbt/models/events/<table>.sql` (6 phân vùng `day(source_ts)`, 5 không phân vùng).
- Create: 11 file `pipelines/transform/dbt/models/core/stg_<table>.sql`.
- Modify: `pipelines/transform/dbt/models/events/schema.yml`, `pipelines/transform/dbt/models/core/schema.yml`, `pipelines/transform/dbt/models/core/recon_capture_event.sql`.
- Modify: `pipelines/orchestration/dagster/tests/unit/{test_sources.py,test_type_map.py,test_sink_template.py,test_maintenance_sql.py,test_checks_sql.py,test_cdc_flatten_render.py}`.
- Create: `pipelines/orchestration/dagster/tests/integration/{test_oltp_13_tables_lake.py,test_oltp_13_tables_e2e.py}`.

### 3. Simulator (`simulator/`)
- Modify: `config/default.yaml` & `src/tohaku_sim/config.py` — 2 `is_test` merchant, 3 sandbox MCA, `initial_blocklist_count: 300`, cấu hình `captures`/`refund`/`dispute` và tỷ lệ bất thường theo đơn/attempt.
- Create: `tests/fixtures/e2e_fast.yaml` — cấu hình test nhanh với `seed` cố định và độ trễ nén.
- Modify: `src/tohaku_sim/writers/postgres.py` — 13 `TABLES`, `ENUM_CASTS`, `JSON_COLUMNS`, safe `_adapt`, `world_initialized()`, atomic `write_world_init()`, 8-table `resume_point()`.
- Create: `src/tohaku_sim/world/{gsm.py,blocklist.py,customers.py,init_events.py,dispute_reasons.py}` & Modify: `src/tohaku_sim/world/merchants.py`.
- Create: `src/tohaku_sim/behavior/post_capture.py` & Modify: `src/tohaku_sim/behavior/lifecycle.py`, `src/tohaku_sim/engine.py`, `src/tohaku_sim/ledger/events.py`.
- Modify: `src/tohaku_sim/settle/plan.py`, `src/tohaku_sim/writers/answers.py`, `src/tohaku_sim/checks/report.py`, `src/tohaku_sim/cli.py`.
- Create / Modify tests in `simulator/tests/unit/` and `simulator/tests/integration/test_resume_equivalence.py`.

---

## Tasks

### Task 1: Mở rộng `column-policy.yaml` và `policy.py` cho đủ 13 bảng OLTP + `message_keys`

**Files:**
- Modify: `pipelines/ingestion/debezium/connectors/column-policy.yaml`
- Modify: `pipelines/ingestion/debezium/src/tohaku_cdc/policy.py`
- Modify: `pipelines/ingestion/debezium/tests/unit/test_policy.py`
- Modify: `pipelines/ingestion/debezium/tests/conftest.py` (cập nhật fixture đọc `policy` nếu có hardcode bảng)

**Interfaces:**
- Consumes: PostgreSQL 17.11 schema (Hyperswitch v1 `1592793`) & `docs/superpowers/specs/2026-12-01-oltp-full-tables-design.md` §3–§4.
- Produces:
  - `ColumnPolicy(tables: dict[str, tuple[ColumnRule, ...]], keys: dict[str, tuple[str, ...]], message_keys: dict[str, tuple[str, ...]] = field(default_factory=dict))`
  - `effective_keys(policy: ColumnPolicy, table: str) -> tuple[str, ...]`
  - `message_key_columns_param(policy: ColumnPolicy) -> str`

- [ ] **Step 1: Write the failing unit tests in `pipelines/ingestion/debezium/tests/unit/test_policy.py`**

```python
def test_policy_covers_all_13_oltp_tables_and_487_columns(policy):
    expected_counts = {
        "public.address": (20, 7),
        "public.blocklist": (8, 6),
        "public.business_profile": (68, 42),
        "public.captures": (19, 15),
        "public.customers": (21, 9),
        "public.dispute": (27, 23),
        "public.fraud_check": (20, 15),
        "public.gateway_status_map": (20, 17),
        "public.merchant_account": (37, 19),
        "public.merchant_connector_account": (29, 15),
        "public.payment_attempt": (97, 69),
        "public.payment_intent": (82, 57),
        "public.refund": (39, 27),
    }
    oltp = {t: cols for t, cols in policy.tables.items() if t != "cdc.heartbeat"}
    assert set(oltp) == set(expected_counts)
    assert sum(len(cols) for cols in oltp.values()) == 487
    for table, (total, included) in expected_counts.items():
        cols = oltp[table]
        assert len(cols) == total
        assert sum(c.include for c in cols) == included

def test_blocklist_message_keys_and_effective_keys(policy):
    assert policy.keys["public.blocklist"] == ()
    assert policy.message_keys["public.blocklist"] == ("merchant_id", "fingerprint_id", "profile_id")
    assert effective_keys(policy, "public.blocklist") == ("merchant_id", "fingerprint_id", "profile_id")
    assert effective_keys(policy, "public.refund") == ("merchant_id", "refund_id")
    assert message_key_columns_param(policy) == "public.blocklist:merchant_id,fingerprint_id,profile_id"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `rtk uv run --project pipelines/ingestion/debezium pytest pipelines/ingestion/debezium/tests/unit/test_policy.py -v`
Expected: FAIL (`effective_keys` / `message_key_columns_param` not defined and `policy.tables` has only 2 OLTP tables).

- [ ] **Step 3: Update `ColumnPolicy`, `load_policy`, and helpers in `pipelines/ingestion/debezium/src/tohaku_cdc/policy.py`**

Implement:
- Add `message_keys: dict[str, tuple[str, ...]] = field(default_factory=dict)` to `ColumnPolicy`.
- In `load_policy(path)`: allow `keys[table]` to be empty `()` ONLY when `table` is declared in `message_keys` with a non-empty key tuple; validate every table in `message_keys` exists in `tables`, every key column exists in `tables[table]` and has `include: true`. Keep existing forbidden-type guard (`bytea`, `json`, `jsonb`, `json[]`, `jsonb[]` + add `text[]` cannot be `include: true`).
- Add `effective_keys(policy: ColumnPolicy, table: str) -> tuple[str, ...]` returning `policy.message_keys.get(table) or policy.keys[table]`.
- Add `message_key_columns_param(policy: ColumnPolicy) -> str` joining `f"{t}:{','.join(cols)}"` sorted by table name.

- [ ] **Step 4: Populate all 11 remaining OLTP tables + `message_keys` in `pipelines/ingestion/debezium/connectors/column-policy.yaml`**

Extract exact `ordinal_position`, `pg_type`, and `nullable` directly from local PostgreSQL `oltp` `information_schema.columns` so spelling/types/nullability match 100%, applying the exact allowlist/exclusions in Spec §4.1 (`"keys": {..., "public.blocklist": []}`, `"message_keys": {"public.blocklist": ["merchant_id", "fingerprint_id", "profile_id"]}`).

- [ ] **Step 5: Run `test_policy.py` and verify real Postgres schema-drift check against `oltp`**

Add an integration test (in `pipelines/ingestion/debezium/tests/integration/test_source_bootstrap.py` or `test_policy_catalog.py`) calling `inspect_connection(..., phase="prepare")` / `validate_schema(...)` against real PostgreSQL `oltp_test` so `ordinal_position`, `format_type` (`pg_type`), and `NOT attnotnull` (`nullable`) of all 13 tables in `column-policy.yaml` are verified 1-to-1 against `pg_attribute` (not only column counts).

Run:
```bash
rtk uv run --project pipelines/ingestion/debezium pytest pipelines/ingestion/debezium/tests/unit/test_policy.py -v
rtk uv run --project pipelines/ingestion/debezium pytest pipelines/ingestion/debezium/tests/integration/test_source_bootstrap.py -k "catalog or schema" -v
```
Expected: PASS with 0 schema drift across all 13 tables (487 columns).

---

### Task 2: Loại bỏ hardcode 2 bảng trong Debezium (`connector.py`, `source.py`, `bootstrap.py`, `reconcile.py`, `reset.py`)

**Files:**
- Modify: `pipelines/ingestion/debezium/src/tohaku_cdc/connector.py`
- Modify: `pipelines/ingestion/debezium/src/tohaku_cdc/source.py`
- Modify: `pipelines/ingestion/debezium/src/tohaku_cdc/bootstrap.py`
- Modify: `pipelines/ingestion/debezium/src/tohaku_cdc/reconcile.py`
- Modify: `pipelines/ingestion/debezium/src/tohaku_cdc/reset.py`
- Modify: `pipelines/ingestion/debezium/src/tohaku_cdc/{cli.py,benchmark.py,status.py,report.py}` (add `--policy` to `reset` and pass `policy` to every `output_topics()` caller)
- Modify: `infra/services/kafka/init-topics.sh` (add the 11 new OLTP topics so `test_output_topics_match_runtime_topic_bootstrap` passes and local Kafka creates all 13 topics)
- Modify: `pipelines/ingestion/debezium/tests/unit/{test_connector.py,test_source.py,test_reconcile.py,test_reset.py}`
- Modify: `pipelines/ingestion/debezium/tests/integration/{test_source_bootstrap.py,test_avro_contract.py,test_registry_durability.py}`

**Interfaces:**
- Consumes: `ColumnPolicy`, `effective_keys`, `message_key_columns_param` from Task 1.
- Produces:
  - `output_topics(prefix: str, policy: ColumnPolicy | None = None) -> list[str]` (or required `policy`, updating all repo callers cleanly; check `grep output_topics`)
  - `publication_detail(cur, name: str, policy: ColumnPolicy) -> tuple[Literal["missing", "exact", "upgradeable", "incompatible"], set[str]]` (plus preserving `publication_state(cur, name, policy) -> tuple[bool, bool]` compatibility or updating its callers cleanly)
  - `bootstrap_source(...)` adding missing tables via `ALTER PUBLICATION ... ADD TABLE ...` when `upgradeable`.

- [ ] **Step 1: Write failing unit tests across `test_connector.py`, `test_source.py`, `test_reconcile.py`, `test_reset.py`**

Key assertions:
1. `test_connector.py`: `output_topics(prefix, policy)` yields all 13 `<prefix>.public.<table>` + 3 system topics; `render_connector(settings, policy)` sets `table.include.list` for all 13 tables + `cdc\.heartbeat` and `message.key.columns == "public.blocklist:merchant_id,fingerprint_id,profile_id"`; assert `"unavailable.value.placeholder"` is NOT overridden in `connectors/payments.json`.
2. `test_source.py`: `evaluate_source()` accepts `keys["public.blocklist"] == ()` when `policy.keys["public.blocklist"] == ()` and rejects `identities["public.blocklist"] != "f"`; `publication_detail()` classifies missing, exact, subset-without-filters (`upgradeable` with missing tables set), and filtered/all-tables (`incompatible`).
3. `test_reconcile.py`: `TopicState(policy, "public.blocklist")` handles `r`/`c`/`d` with both `profile_id="pro_1"` and `profile_id=None`, removing deleted keys cleanly; `compare()` sorts mixed `None`/`str` key tuples without raising `TypeError`.
4. `test_reset.py`: `reset_source` dynamically builds topic deletion list and `TRUNCATE` list for all 13 tables in `policy.tables` (excluding `cdc.heartbeat`).

- [ ] **Step 2: Run Debezium unit tests to verify failures**

Run: `rtk uv run --project pipelines/ingestion/debezium pytest pipelines/ingestion/debezium/tests/unit/ -v`
Expected: FAIL on newly added 13-table / `blocklist` / `upgradeable` tests.

- [ ] **Step 3: Update `connector.py`, `source.py`, `bootstrap.py`, `reconcile.py`, `reset.py`, `cli.py`, `init-topics.sh` and callers**

- `connector.py`: derive `output_topics` and `table.include.list` dynamically from `sorted(set(policy.tables) | {"cdc.heartbeat"})` (deduplicating `"cdc.heartbeat"` which is already present in `column-policy.yaml`, and removing the hardcoded `,cdc\.heartbeat\.id,cdc\.heartbeat\.updated_at` suffix in `column.include.list` when `cdc.heartbeat` is already included via `policy.tables`); inject `"message.key.columns": message_key_columns_param(policy)` in `render_connector` when non-empty. Update `infra/services/kafka/init-topics.sh` with all 13 data topics and update every `output_topics()` caller (`cli.py`, `benchmark.py`, `conftest.py`, `test_avro_contract.py`, `test_privacy.py`, `test_registry_durability.py`).
- `source.py`: compute `publication_detail(cur, name, policy)` returning `("missing"|"exact"|"upgradeable"|"incompatible", missing_tables)`; in `evaluate_source` (`phase == "prepare"` without `cdc.heartbeat`), preserve `policy.message_keys` when constructing the filtered `ColumnPolicy`; in `inspect_connection`, consider `publication_compatible` True when `"exact"` (during `ready`) or in `prepare`, allow `"upgradeable"` while rejecting `"incompatible"`.
- `bootstrap.py`: when `"upgradeable"`, run `ALTER PUBLICATION <pub> ADD TABLE <missing_tables>` in the same transaction after `GRANT SELECT` and `ALTER TABLE ... REPLICA IDENTITY FULL`. If `"incompatible"`, still raise `CdcError("OWNERSHIP", ...)`.
- `reconcile.py`: use `effective_keys(policy, table)` in `TopicState.__init__` and `_read_table`; in `compare()`, sort sampled diff keys with a `None`-safe sort key (`key=lambda k: tuple((0, "") if v is None else (1, str(v)) for v in k)`) so mixed `None`/`str` tuples on `blocklist` never raise `TypeError`.
- `cli.py` & `reset.py`: add `--policy` flag to `tohaku-cdc reset` in `cli.py` and pass `load_policy(args.policy)` into `reset_source` (instead of `None`); iterate `[t for t in policy.tables if t != "cdc.heartbeat"]` for `TRUNCATE` and pass `policy` to `output_topics`.

- [ ] **Step 4: Add integration test `test_bootstrap_upgrades_2_table_publication_to_13_tables` in `pipelines/ingestion/debezium/tests/integration/test_source_bootstrap.py`**

1. Using an existing 2-table `ColumnPolicy` subset (`payment_intent`, `payment_attempt`, `cdc.heartbeat`), run `bootstrap_source(settings, policy_2)`, assert publication has only 3 tables; then run `bootstrap_source(settings, policy_13)`, assert publication now has all 14 tables (`13 + cdc.heartbeat`), `relreplident = 'f'`, and `SELECT` grant on every table.
2. **Pre-existing data upgrade + clean re-snapshot verification** (can live in `test_streaming.py` alongside the streaming fixture): seed rows into both the 2 original tables and the 11 new tables while the publication only covers 2 tables → upgrade publication via `bootstrap_source(settings, policy_13)` → perform the documented clean re-snapshot procedure (re-register connector with fresh snapshot / reset offsets) → assert `tohaku-cdc reconcile` reports `missing = 0, extra = 0, mismatched = 0` on all 13 tables (proving pre-existing rows in the 11 new tables land in Kafka/Iceberg and duplicate `op='r'` events on the 2 old tables are handled cleanly).

- [ ] **Step 5: Run Debezium unit tests and `test_source_bootstrap.py`**

Run: `rtk uv run --project pipelines/ingestion/debezium pytest pipelines/ingestion/debezium/tests/unit/ pipelines/ingestion/debezium/tests/integration/test_source_bootstrap.py -v`
Expected: PASS.

---

### Task 3: Debezium integration tests — Privacy canary động 13 bảng (`INSERT → UPDATE → DELETE`), `blocklist` `DELETE`, `refund` TOAST Ca 1 & `fraud_check` smoke

**Files:**
- Modify: `pipelines/ingestion/debezium/tests/integration/conftest.py`
- Modify: `pipelines/ingestion/debezium/tests/support.py`
- Modify: `pipelines/ingestion/debezium/tests/integration/test_privacy.py`
- Modify: `pipelines/ingestion/debezium/tests/integration/test_streaming.py`

**Interfaces:**
- Consumes: `output_topics(prefix, policy)` and 13-table `ColumnPolicy` from Tasks 1–2.
- Produces: Verified real Debezium + Postgres + Kafka + Apicurio CDC behavior across all 13 tables in isolated `streaming` fixture.

- [ ] **Step 1: Update `conftest.py` and `support.py` to support all 13 tables**

- `conftest.py`: pass `policy` into `output_topics(settings.topic_prefix, policy)` so topic creation and Kafka `Consumer.subscribe` cover all 13 data tables + `cdc.heartbeat` + `transaction`; check mandatory NOT NULL columns against `policy` cleanly.
- `support.py`: add typed fixture helpers (`insert_row`, `update_row`, `delete_row`, plus canary value builder dispatched by `pg_type`) for all 13 tables; include cleanup of all 13 tables in teardown.

- [ ] **Step 2: Write dynamic 13-table `INSERT → UPDATE → DELETE` privacy tests + TOAST Ca 1 + `blocklist` DELETE + `fraud_check` smoke tests**

- In `test_privacy.py::test_excluded_canaries_all_13_tables`:
  - Loop over **all 13 OLTP tables** in `policy.tables` (including `payment_intent` and `payment_attempt`).
  - For each column where `not rule.include`, dispatch canary value by `pg_type`:
    - `BYTEA`: `canary_bytes`
    - `JSON`/`JSONB`: `Jsonb({"canary": canary})`
    - `JSON[]`/`JSONB[]`/`TEXT[]`: list payload matching array type
    - `VARCHAR`/`TEXT`: if `character_maximum_length is None or character_maximum_length >= 16`, use unique `canary`; if `character_maximum_length < 16`, do **not** slice/truncate the canary (avoids false positives) — populate a valid dummy value and assert the column is absent from Apicurio Registry schema & decoded payload.
    - Non-string types (timestamps/booleans/integers/enums): populate valid dummy value and assert absence in Apicurio Registry schema & decoded payload.
  - Perform `INSERT → UPDATE → DELETE` on each canary row so both `after` and `before` (`REPLICA IDENTITY FULL`) images are emitted.
  - Scan raw Kafka wire bytes, JSON serialized envelopes, hex encoding (`canary.encode().hex()`), and **all 3 base64 alignment offsets** (`b"\x00"*k + canary.encode()` for `k in (0, 1, 2)`), decoded payload, Registry `.Value` schema fields, and `caplog.text` — assert zero leaks.
- In `test_privacy.py::test_refund_toast_replica_identity_full_preserved` (TOAST Ca 1):
  - Generate an **incompressible** high-entropy payload (`os.urandom(8000).hex()`, 16,000 chars) so Postgres `pglz` compression cannot inline it; record `pg_relation_size(reltoastrelid)` of `public.refund` before insert, insert the `refund` row, and **assert `pg_relation_size(reltoastrelid)` increased `> 0`** (proving out-of-line TOAST storage) and `relreplident = 'f'`.
  - Update `refund_status = 'success'` without touching `refund_error_code`, then assert the Kafka event carries the exact full 16,000-char string and never `'__debezium_unavailable_value'`.
- In `test_streaming.py`: add `test_blocklist_delete_carries_before_keys_with_null_and_non_null_profile`, `test_fraud_check_insert_streams_to_kafka`, and verify all 13 tables appear in Kafka snapshots/streams.

- [ ] **Step 3: Run Debezium integration tests against local compose stack**

Run in `source` integration mode (note: `test-stack.sh` defaults to `unit` if invoked with no arguments; pass `source` with the required handoff/compose env vars):
```bash
rtk env COMPOSE_PROJECT_NAME=tohaku-cdc-test-local TOHAKU_SOURCE_HANDOFF_FILE=<handoff_json> pipelines/ingestion/debezium/scripts/test-stack.sh source
```
(Or run `pytest pipelines/ingestion/debezium/tests/integration/test_privacy.py pipelines/ingestion/debezium/tests/integration/test_streaming.py -v` against the running isolated test stack.)
Expected: PASS on all unit and integration tests for Debezium CDC.

---

### Task 4: Mở rộng Iceberg Sink (`cdc-oltp.json`), xuất 13 bộ Avro fixture thật (33 file mới), `column_handling.yml`, 11 `type_maps/*.yml`, `maintenance.py`, `checks.py` & `producer.py`

**Files:**
- Modify: `pipelines/ingestion/iceberg-sink/connectors/cdc-oltp.json`
- Modify: `pipelines/orchestration/dagster/scripts/export-avro-fixtures.sh`
- Create: 33 files `pipelines/orchestration/dagster/tests/fixtures/avro/{merchant_account,business_profile,merchant_connector_account,gateway_status_map,captures,refund,dispute,customers,address,blocklist,fraud_check}{.Value.avsc,-value.avsc,-key.avsc}`
- Modify: `pipelines/transform/dbt/type_maps/column_handling.yml`
- Create: 11 files `pipelines/transform/dbt/type_maps/{merchant_account,business_profile,merchant_connector_account,gateway_status_map,captures,refund,dispute,customers,address,blocklist,fraud_check}.yml`
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/{sources.py,maintenance.py,checks.py}`
- Modify: `pipelines/orchestration/dagster/tests/support/producer.py`
- Modify: `pipelines/orchestration/dagster/tests/unit/{test_sources.py,test_type_map.py,test_sink_template.py,test_maintenance_sql.py,test_checks_sql.py}`

**Interfaces:**
- Consumes: Real Debezium + Apicurio Registry output from Tasks 1–3.
- Produces: `SOURCE_TABLES` (13 tables with exact PKs, unpartitioned `events` metadata, and non-nullable key columns) in `tohaku_lake.sources`, 13 `type_maps/*.yml`, updated `cdc-oltp.json`, Trino-484-safe `maintenance.py`, nullable-key-safe `checks.py`, and 13-table `DebeziumFixtureProducer`.

- [ ] **Step 1: Update unit tests (`test_sources.py`, `test_type_map.py`, `test_sink_template.py`, `test_maintenance_sql.py`, `test_checks_sql.py`) to expect all 13 tables**

Include explicit assertions:
- `SOURCE_TABLES["blocklist"] == ("merchant_id", "fingerprint_id", "profile_id")`.
- `test_type_map.py`: generates all 13 tables without missing TOAST errors; verifies `refund.refund_error_code` has `toast: fail` and all temporal types map to `timestamp(6)`.
- `test_sink_template.py`: `render.sh` produces all 13 comma-separated `topics`, 13 `iceberg.tables`, and 13 `route-regex` entries without unrendered `{{...}}`.
- `test_maintenance_sql.py`: `optimize_sql("events", table, ...)` omits `WHERE source_ts < ...` for the 5 unpartitioned config tables (`merchant_account`, `business_profile`, `merchant_connector_account`, `gateway_status_map`, `blocklist`) so Trino 484 does not fail with `"Unexpected FilterNode found in plan"`, while preserving `WHERE` for the 8 partitioned tables.
- `test_checks_sql.py`: `delete_has_payload_sql("blocklist")` checks `IS NULL` ONLY on non-nullable key columns (`merchant_id`, `fingerprint_id` — NOT nullable `profile_id`); update `test_unknown_table_is_rejected` to use a truly non-existent table name (instead of `"refund"`).

- [ ] **Step 2: Run Dagster unit tests to confirm expected failures before updating configs**

Run: `rtk uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit/test_sources.py pipelines/orchestration/dagster/tests/unit/test_type_map.py pipelines/orchestration/dagster/tests/unit/test_sink_template.py pipelines/orchestration/dagster/tests/unit/test_maintenance_sql.py pipelines/orchestration/dagster/tests/unit/test_checks_sql.py -v`
Expected: FAIL (`SOURCE_TABLES` and `cdc-oltp.json` still list 2 tables; 33 `.avsc` / 11 `.yml` files missing; `maintenance.py`/`checks.py` not updated).

- [ ] **Step 3: Update `cdc-oltp.json`, `export-avro-fixtures.sh`, and `tests/support/producer.py`, then export real `.avsc` fixtures**

- Update `pipelines/ingestion/iceberg-sink/connectors/cdc-oltp.json` with all 13 topics, 13 `{{NAMESPACE}}.<table>` entries, and 13 `route-regex` properties in alphabetical or canonical order.
- Update `export-avro-fixtures.sh` to seed at least 1 row into each of the 13 tables in `oltp_test` (or use `tests/fixtures/` SQL), run `tohaku-cdc` snapshot, and fetch all **3 files per table** (`<table>.Value.avsc`, `<table>-value.avsc`, `<table>-key.avsc` — 33 new files for 11 tables) from Apicurio (`http://localhost:18081`). Never hand-write `.avsc` files.
- Update `pipelines/orchestration/dagster/tests/support/producer.py` so `TABLES` is derived dynamically from `SOURCE_TABLES` (all 13 tables) instead of hardcoding `("payment_intent", "payment_attempt")`.

- [ ] **Step 4: Update `column_handling.yml`, generate 11 `type_maps/*.yml`, and update `sources.py`, `maintenance.py`, `checks.py`**

- Declare `primary_key`, `ignored_columns: []`, and `toast` (`refund: {refund_error_code: fail}`, empty `{}` for remaining 10 tables; `blocklist.primary_key: [merchant_id, fingerprint_id, profile_id]`).
- Run `gen-type-map.py` against all 11 newly exported `.Value.avsc` files to emit `pipelines/transform/dbt/type_maps/<table>.yml`.
- Update `sources.py` to expose unpartitioned `events` tables (`UNPARTITIONED_EVENTS_TABLES`) and non-nullable key columns (or nullable key metadata) per table; update `maintenance.py:optimize_sql("events", ...)` to emit `ALTER TABLE {target} EXECUTE optimize` (without `WHERE`) for unpartitioned tables; update `checks.py:delete_has_payload_sql` to check `IS NULL` only on non-nullable key columns (excluding `blocklist.profile_id`).

- [ ] **Step 5: Run Dagster unit tests and `gen-type-map.py` checks**

Run: `rtk uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit/ -v`
Expected: PASS.

---

### Task 5: Fallback `events_load.sql` khi `raw.<table>` chưa tồn tại, 11 model `events` + 11 model `core.stg_`, `schema.yml` & lọc `test_mode` trong `recon_capture_event.sql`

**Files:**
- Modify: `pipelines/transform/dbt/macros/cdc_flatten.sql`
- Modify: `pipelines/transform/dbt/macros/events_load.sql`
- Create: 11 files `pipelines/transform/dbt/models/events/{merchant_account,business_profile,merchant_connector_account,gateway_status_map,captures,refund,dispute,customers,address,blocklist,fraud_check}.sql`
- Create: 11 files `pipelines/transform/dbt/models/core/stg_{merchant_account,business_profile,merchant_connector_account,gateway_status_map,captures,refund,dispute,customers,address,blocklist,fraud_check}.sql`
- Modify: `pipelines/transform/dbt/models/events/schema.yml`
- Modify: `pipelines/transform/dbt/models/core/schema.yml`
- Modify: `pipelines/transform/dbt/models/core/recon_capture_event.sql`
- Modify: `pipelines/orchestration/dagster/src/tohaku_lake/assets_dbt.py`
- Modify: `pipelines/orchestration/dagster/tests/unit/test_cdc_flatten_render.py`

**Interfaces:**
- Consumes: 13 `type_maps/*.yml` from Task 4 (`cdc_type_map`, `cdc_primary_key`).
- Produces:
  - `cdc_empty_events(type_map)` macro in `cdc_flatten.sql`
  - Tolerance for missing `raw.<table>` in `events_load.sql` via `adapter.get_relation(...)`
  - All 13 `events.<table>` models and 13 `core.stg_<table>` views, with `recon_capture_event.sql` conditionally excluding `test_mode = true` via `load_relation(ref('stg_merchant_connector_account'))` and `ReconTranslator` preserving Decision 010.

- [ ] **Step 1: Add `cdc_empty_events(type_map)` in `macros/cdc_flatten.sql`, update `macros/events_load.sql`, and update `test_cdc_flatten_render.py`**

- `cdc_empty_events(type_map)`: emits `SELECT CAST(NULL AS {{ col.target_type }}) AS "{{ col.name }}", ...` for every column in `type_map` plus all 11 CDC metadata columns with their exact Trino types (`op VARCHAR`, `is_deleted BOOLEAN`, `source_lsn BIGINT`, `source_ts TIMESTAMP(6)`, `source_txid BIGINT`, `source_snapshot VARCHAR`, `kafka_offset BIGINT`, `kafka_ts TIMESTAMP(6) WITH TIME ZONE`, `raw_snapshot_id BIGINT`, `raw_committed_at TIMESTAMP(6) WITH TIME ZONE`, `events_loaded_at TIMESTAMP(6) WITH TIME ZONE`) and `WHERE false`.
- `events_load.sql`: when `execute`, call `adapter.get_relation(database=raw_relation.database, schema=raw_relation.schema, identifier=raw_relation.identifier)`. If `none`, emit `{{ cdc_empty_events(type_map) }}` directly before querying `$snapshots`. (When `not execute`, preserve `{{ cdc_flatten(raw_relation, type_map) }}`.)
- `test_cdc_flatten_render.py`: inject a fake `adapter` into Jinja2 `globals` in `_render()` (preventing `UndefinedError: 'adapter' is undefined`) and add a unit test verifying `events_load.sql` renders `cdc_empty_events(type_map)` when `adapter.get_relation(...)` returns `None`.

- [ ] **Step 2: Create 11 `models/events/<table>.sql` and 11 `models/core/stg_<table>.sql` files**

- Partitioned (`partitioning: ARRAY['day(source_ts)']`, Parquet, ZSTD, `256MB`): `captures`, `refund`, `dispute`, `customers`, `address`, `fraud_check`.
- Unpartitioned (Parquet, ZSTD, `256MB`, NO `partitioning`): `merchant_account`, `business_profile`, `merchant_connector_account`, `gateway_status_map`, `blocklist`.
- Core (`stg_<table>.sql` for all 11): `{{ cdc_dedup(ref('<table>'), cdc_primary_key('raw', '<table>')) }}`.

- [ ] **Step 3: Update `events/schema.yml`, `core/schema.yml`, and `core/recon_capture_event.sql`**

- Add `events` contract tests (`not_null` on non-nullable PKs, `source_lsn`, `raw_snapshot_id`; note `blocklist` checks `merchant_id`, `fingerprint_id`, NOT `profile_id` which is nullable).
- Add `core` contract tests (`not_null` + CI uniqueness guard enabled by `var('ci_guards', false)`; for `stg_blocklist` use `"merchant_id || '|' || fingerprint_id || '|' || coalesce(profile_id, '__NULL__') || '|' || case when profile_id is null then '1' else '0' end || '|' || cast(source_lsn as varchar)"` so `NULL` and `''` are never conflated).
- Update `core/recon_capture_event.sql`: add `-- depends_on: {{ ref('stg_merchant_connector_account') }}` and guard its usage with `{% set stg_mca_rel = load_relation(ref('stg_merchant_connector_account')) if execute else none %}` (matching the existing `stg_payment_attempt` guard). Only when `stg_mca_rel is not none`, add the CTE extracting latest non-deleted row per `merchant_connector_id` ordered by `source_lsn DESC, kafka_offset DESC` and `LEFT JOIN` it in `target_captures` (and `affected_capture_keys`) filtering `AND COALESCE(mca.test_mode, false) = false`. When `stg_merchant_connector_account` is absent (e.g., `test_dbt_recon.py`) or empty (0 rows via `cdc_empty_events` in `test_recon_ibis_e2e.py`), existing tests continue matching identically.
- Update `pipelines/orchestration/dagster/src/tohaku_lake/assets_dbt.py`: add `AssetKey(["core", "stg_merchant_connector_account"])` to `ReconTranslator`'s `.ignore(...)` selection (alongside `stg_payment_attempt`) so `lake_dbt` never eagerly triggers `recon_dbt` (preserving Decision 010).

- [ ] **Step 4: Run `dbt parse` and Dagster unit tests (including `test_cdc_flatten_render.py`) to verify clean DAG & SQL compilation**

Run:
```bash
rtk uv run --project pipelines/orchestration/dagster dbt parse --project-dir pipelines/transform/dbt --profiles-dir pipelines/orchestration/dagster/dbt_profiles
rtk uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit/test_cdc_flatten_render.py -v
```
Expected: PASS with 0 errors and all 26 `events`+`core` models registered.

---

### Task 6: Lake integration tests — `fraud_check` 0-row → first row, TOAST Ca 2 trên namespace cô lập, `blocklist` `DELETE` & hồi quy `test_recon_ibis_e2e.py`

**Files:**
- Create: `pipelines/orchestration/dagster/tests/integration/test_oltp_13_tables_lake.py`
- Verify: `pipelines/orchestration/dagster/tests/integration/test_recon_ibis_e2e.py`

**Interfaces:**
- Consumes: Task 5 dbt macros/models, Iceberg Sink fixtures, Trino helper, `LakeFixture` isolated `test_<run_id>_*` namespaces.
- Produces: Integration proof of missing `raw` fallback + incremental transition, TOAST Ca 2 failure in isolated namespace, `blocklist` current-state reconstruction (`IS NOT DISTINCT FROM`), and 0 regressions on existing Lake tests.

- [ ] **Step 1: Write `test_oltp_13_tables_lake.py` covering 3 scenarios in isolated `test_<run_id>_*` namespaces (dropped on teardown)**

1. `test_missing_raw_table_builds_empty_events_then_loads_first_row_incrementally`: run `dbt build --select +events.fraud_check +core.stg_fraud_check --vars '{"schema_prefix": "<prefix>", "ci_guards": true}'` with NO `raw.fraud_check` table → assert `events.fraud_check` & `core.stg_fraud_check` exist with exact expected columns and 0 rows; then produce 1 `fraud_check` Avro row via DebeziumFixtureProducer + Iceberg Sink commit and re-run incremental `dbt build` (WITHOUT `--full-refresh`) → assert 1 row lands in `events.fraud_check` and `core.stg_fraud_check`.
2. `test_refund_toast_placeholder_fails_events_load`: in isolated `test_<run_id>_raw` create/seed a `refund` row where `after.refund_error_code = '__debezium_unavailable_value'` and run `dbt run --select +events.refund --vars '{"schema_prefix": "<prefix>"}'`, asserting command exits non-zero and output contains `refund.refund_error_code: unavailable TOAST value`. Confirm `test_<run_id>_*` namespaces are dropped in teardown.
3. `test_blocklist_delete_reconstructs_current_state_including_null_profile`: stream `r`/`c`/`d` events for `blocklist` (including one row with `profile_id=None`, a **duplicate delivery** of that exact `(merchant_id, fingerprint_id, profile_id=None, source_lsn)` at a higher `kafka_offset` to verify `cdc_dedup` collapses NULL-key duplicates, and one row with `profile_id='pro_1'` followed by its `DELETE`), run `dbt build --vars '{"schema_prefix": "<prefix>", "ci_guards": true}'`, assert:
   - `core.stg_blocklist` deduplicated the `(profile_id=None, source_lsn)` pair down to **exactly 1 row** (direct proof that `cdc_dedup` handles `NULL` keys cleanly);
   - reconstructing current state via `row_number() OVER (PARTITION BY merchant_id, fingerprint_id, profile_id ORDER BY source_lsn DESC, kafka_offset DESC)` filtering `WHERE rn = 1 AND NOT is_deleted` matches expected live rows 1-to-1 using `IS NOT DISTINCT FROM` on `profile_id`.

- [ ] **Step 2: Run the new Lake integration tests and existing regression tests (including `test_dbt_recon.py`)**

Run: `rtk env TOHAKU_DBT_THREADS=1 uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_oltp_13_tables_lake.py pipelines/orchestration/dagster/tests/integration/test_dbt_recon.py pipelines/orchestration/dagster/tests/integration/test_recon_ibis_e2e.py -v`
Expected: PASS.

---

### Task 7: Mở rộng Simulator Config (`default.yaml`, `config.py`) & `writers/postgres.py` (13 `TABLES`, `ENUM_CASTS`, `JSON_COLUMNS`, safe `_adapt`, atomic init & 8-table `resume_point`)

**Files:**
- Modify: `simulator/config/default.yaml`
- Modify: `simulator/src/tohaku_sim/config.py`
- Modify: `simulator/src/tohaku_sim/writers/postgres.py`
- Modify: `simulator/tests/unit/test_config.py`
- Create/Modify: `simulator/tests/integration/test_postgres_sink.py`

**Interfaces:**
- Consumes: Postgres OLTP catalog (`information_schema.columns`).
- Produces:
  - `SimConfig` with `test_merchants`, `sandbox_accounts`, `initial_blocklist_count`, `refunds`, `disputes`, `manual_multiple_share`, `anomalies` (`integrity_failure_rate`, `double_charge_rate`, `heron_rollback_rate`)
  - `writers.postgres`: `TABLES` (13 tables), `ENUM_CASTS`, `JSON_COLUMNS`, `_adapt(table: str, column: str, value: object) -> object`, `world_initialized(conn) -> bool`, `write_world_init(conn, events: Sequence[Event]) -> None`, `resume_point(conn) -> datetime | None`.

- [ ] **Step 1: Write failing tests in `simulator/tests/unit/test_config.py` and `simulator/tests/integration/test_postgres_sink.py`**

Key assertions:
1. `test_config.py`: `default.yaml` loads 30 real merchants + 2 `is_test` merchants (and raises `ValidationError` if any `is_test` merchant configures `ibis`), 3 sandbox accounts, `initial_blocklist_count == 300`, `0 < double_charge_rate < 0.01`, etc.
2. `test_postgres_sink.py`:
   - `TABLES` contains all 13 OLTP tables.
   - Catalog check against real Postgres `oltp_test`: every `(table_name, column_name)` in the 13 tables with `data_type = 'USER-DEFINED'` is mapped in `ENUM_CASTS` with exact `udt_name` (also assert no enum array columns are missed, and `"fraud_check", "last_step"` is NOT in `ENUM_CASTS`); every `(table_name, column_name)` with `data_type IN ('json', 'jsonb')` used by simulator is in `JSON_COLUMNS` / `Jsonb` wrapped.
   - `_adapt("payment_intent", "some_array_col", [1, 2])` leaves Python `list` unwrapped (does NOT convert to `Jsonb`), while `_adapt("merchant_account", "primary_business_details", [...])` (in `JSON_COLUMNS`) wraps it in `Jsonb`.
   - `world_initialized(conn)` returns `False` on empty DB and `True` once `merchant_account` has a row, even if `blocklist` has 0 rows (`initial_blocklist_count = 0`).
   - `write_world_init` executes all events in a single atomic transaction (`ON CONFLICT DO NOTHING`) and rolls back completely if interrupted before flush.

- [ ] **Step 2: Run failing tests**

Run: `rtk uv run --project simulator pytest simulator/tests/unit/test_config.py simulator/tests/integration/test_postgres_sink.py -v`
Expected: FAIL.

- [ ] **Step 3: Update `simulator/config/default.yaml` & `config.py`**

Add pydantic models & defaults per Spec §7.1 & §7.3:
- `test_merchants`: 2 merchants (`is_test: true`, small segment behavior, `{kestrel: 0.55, heron: 0.45}` — model validator asserts `'ibis' not in m.connectors` when `is_test`).
- `sandbox_accounts`: 3 accounts on the first 3 real merchants (`kestrel`, `heron`, `ibis`), ~30 attempts/day each.
- `initial_blocklist_count: 300`.
- `manual_multiple_share` (0.02 total / slice of manual captures), `refund` config (base 0.03, MCC multipliers, delays, partial/2nd refund, failure rate), `dispute` config (0.003, delays, `pre_dispute`, outcomes), and per-order/per-attempt anomaly probabilities (`integrity_failure_rate`, `double_charge_rate`, `heron_rollback_rate`).

- [ ] **Step 4: Update `simulator/src/tohaku_sim/writers/postgres.py`**

- Expand `TABLES` to all 13 OLTP tables (`truncate()` truncates all 13).
- Complete `ENUM_CASTS` for all 13 tables and define `JSON_COLUMNS` (`json`/`jsonb` columns in `payment_intent`, `payment_attempt`, `merchant_account`, `business_profile`).
- Change `_adapt(table: str, column: str, value: object) -> object` (updating both call sites in `build_statement`): convert `datetime` via `to_db_timestamp`; if `(table, column) in JSON_COLUMNS` and `value is not None` and not already `Jsonb`, wrap in `Jsonb(value)`; otherwise leave `bytes` and raw `list` (Postgres `ARRAY`) untouched.
- Implement `world_initialized(conn) -> bool` (`SELECT EXISTS (SELECT 1 FROM merchant_account)`).
- Implement `write_world_init(conn, events: Sequence[Event]) -> None` with `ON CONFLICT DO NOTHING` and single `conn.commit()`.
- Update `resume_point(conn)` to `SELECT greatest((SELECT max(modified_at) FROM payment_intent), ..., (SELECT max(created_at) FROM blocklist))` across all 8 time-written tables, rounding down to hour start + `timedelta(hours=1)`. **Hour-boundary invariant:** `engine.py` already pushes all future events (including post-capture events and events crossing into `H+1`) into `EventQueue` and only drains `queue.pop_before(hour_start + timedelta(hours=1))` before calling `sink.flush()`, so hour `H`'s transaction strictly contains only events in `[H:00, H+1:00)` — never add non-Hyperswitch checkpoint tables to OLTP.

- [ ] **Step 5: Run tests to verify pass**

Run: `rtk uv run --project simulator pytest simulator/tests/unit/test_config.py simulator/tests/integration/test_postgres_sink.py -v`
Expected: PASS.

---

### Task 8: Thực thể khởi tạo tĩnh (`world/merchants.py`, `world/gsm.py`, `world/blocklist.py`, `world/init_events.py`) tại `window_start - 1 giây`

**Files:**
- Modify: `simulator/src/tohaku_sim/world/merchants.py`
- Create: `simulator/src/tohaku_sim/world/gsm.py`
- Create: `simulator/src/tohaku_sim/world/blocklist.py`
- Create: `simulator/src/tohaku_sim/world/init_events.py`
- Modify: `simulator/tests/unit/test_merchants.py`
- Create: `simulator/tests/unit/test_world_init.py`

**Interfaces:**
- Consumes: `SimConfig`, `DeclineCode` / `UNIFIED` (`world/decline_codes.py`), `CardWorld` (`world/cards.py`), `Event`.
- Produces:
  - `SandboxAccount(merchant: Merchant, connector: str, merchant_connector_id: str, daily_attempts: float)`
  - `build_init_events(cfg: SimConfig, world: World) -> list[Event]` (all stamped `at = vn_datetime(cfg.window_start, 0) - timedelta(seconds=1)`)
  - `initial_blocked_keys(cfg: SimConfig, world: World) -> set[tuple[str, str, str | None]]`

- [ ] **Step 1: Write failing unit tests in `simulator/tests/unit/test_world_init.py`**

Assert exact deterministic counts from `build_init_events(cfg, world)`:
- `32` `merchant_account` rows (`primary_business_details` wrapped in `Jsonb`, `merchant_name` synthetic `bytes`)
- `32` `business_profile` rows (`is_auto_retries_enabled=True`, `max_auto_retries_enabled=2`, `routing_algorithm` `Jsonb`)
- `sum(len(m.connectors) for m in world.merchants) + len(world.sandbox_accounts)` `merchant_connector_account` rows (3 with `test_mode=True`, synthetic `bytes` on `connector_account_details`)
- `39` `gateway_status_map` rows (`13 * 3`, zero `unmapped` codes)
- `300` (`cfg.initial_blocklist_count`) `blocklist` rows
- Every event timestamp == `vn_datetime(cfg.window_start, 0) - timedelta(seconds=1)`.

- [ ] **Step 2: Run test to verify failure**

Run: `rtk uv run --project simulator pytest simulator/tests/unit/test_world_init.py -v`
Expected: FAIL (module not found).

- [ ] **Step 3: Implement `gsm.py`, `blocklist.py`, `init_events.py` and extend `merchants.py`**

- `merchants.py`: build both real + `is_test` merchants (deterministic `profile_id`, `mca_ids`), plus deterministic `sandbox_accounts` (`mca` IDs with `test_mode=True`).
- `gsm.py`: map every `DeclineCode` in `decline_codes.ALL_CODES` where `c.group != "unmapped"` into a `gateway_status_map` `Event` using `UNIFIED[c.reason]`.
- `blocklist.py`: deterministically sample `cfg.initial_blocklist_count` blocked `fingerprint_id`s across real merchants with `profile_id = merchant.profile_id` and `data_kind = "payment_method"`.
- `init_events.py`: assemble all static entity `INSERT` events stamped at `init_at = vn_datetime(cfg.window_start, 0) - timedelta(seconds=1)`.

- [ ] **Step 4: Run tests to verify pass**

Run: `rtk uv run --project simulator pytest simulator/tests/unit/test_merchants.py simulator/tests/unit/test_world_init.py -v`
Expected: PASS.

---

### Task 9: `customers`, `address`, chặn `blocklist` (`router_declined`) và lưu lượng test/sandbox

**Files:**
- Create: `simulator/src/tohaku_sim/world/customers.py`
- Modify: `simulator/src/tohaku_sim/behavior/lifecycle.py`
- Modify: `simulator/src/tohaku_sim/behavior/arrivals.py`
- Modify: `simulator/src/tohaku_sim/engine.py`
- Create: `simulator/tests/unit/test_customers_blocklist.py`

**Interfaces:**
- Consumes: `initial_blocked_keys`, `SandboxAccount` from Task 8, `CardWorld`.
- Produces:
  - `CustomerBook` (in-memory per-merchant state, zero DB queries, deterministic under `rng` stream): picks returning vs new vs guest (`20%` guest, `~60%` returning with `80%` card reuse), emits `address` (`country`: `95%` `VN` domestic / higher foreign on cross-border) & `customers` `INSERT` events when created, populates `customer_id`, `billing_address_id`, `shipping_address_id` on `payment_intent`.
  - In-memory `blocked_keys: set[tuple[str, str, str | None]]` passed into `simulate_order(...)` so blocked cards become `router_declined` immediately without connector call or retry.

- [ ] **Step 1: Write failing unit tests in `simulator/tests/unit/test_customers_blocklist.py`**

Verify:
1. Guest (~20%) produces an `address` `insert` with `customer_id=None`, `payment_intent.customer_id=None`, and `payment_intent.billing_address_id != None`.
2. New registered customer emits both `address` and `customers` `insert` at `arrival.created_at` before `payment_intent`; returning customer reuses `customer_id` (~80% reuses same `fingerprint_id`).
3. Every emitted `customers` / `address` / `payment_intent` / `payment_attempt` carries `modified_at == event.at`.
4. Attempt matching `(merchant_id, fingerprint_id, profile_id)` in `blocked_keys` transitions `started → router_declined` with zero connector attempts and updates `payment_intent.status = 'failed'`.
5. `is_test` merchant and sandbox `test_mode=True` arrivals generate sandbox attempts flagged appropriately.

- [ ] **Step 2: Run tests to verify failure**

Run: `rtk uv run --project simulator pytest simulator/tests/unit/test_customers_blocklist.py -v`
Expected: FAIL.

- [ ] **Step 3: Implement `world/customers.py` and integrate into `lifecycle.py`, `arrivals.py`, and `engine.py`**

Keep all RNG draws deterministic by order/sandbox arrival; rebuild `CustomerBook` and `blocked_keys` strictly in memory during replay in `engine.py` without ever querying Postgres during simulation. Keep `customer_book: CustomerBook | None = None` and `blocked_keys: set[tuple[str, str, str | None]] | None = None` as optional default parameters on `simulate_order(...)` so `simulator/src/tohaku_sim/trace.py` (`tohaku-sim trace`) keeps working cleanly for single-order inspection.

- [ ] **Step 4: Run tests to verify pass**

Run: `rtk uv run --project simulator pytest simulator/tests/unit/test_customers_blocklist.py simulator/tests/unit/test_lifecycle.py simulator/tests/unit/test_engine.py -v`
Expected: PASS.

---

### Task 10: Vòng đời sau capture (`captures`, `refund`, `dispute` + phản hồi `blocklist` không race condition) & bất thường OLTP (`integrity_failure`, double charge 2-intent, Heron rollback)

**Files:**
- Create: `simulator/src/tohaku_sim/world/dispute_reasons.py`
- Create: `simulator/src/tohaku_sim/behavior/post_capture.py`
- Modify: `simulator/src/tohaku_sim/behavior/lifecycle.py`
- Modify: `simulator/src/tohaku_sim/behavior/paths.py`
- Modify: `simulator/src/tohaku_sim/engine.py`
- Create: `simulator/tests/unit/test_post_capture.py`

**Interfaces:**
- Consumes: `CustomerBook`, `blocked_keys`, `SimConfig`, `EventQueue` from Tasks 7–9.
- Produces:
  - `manual_multiple` partial-capture event emitter (`captures` `started → charged`, summing to `100%` of `amount`, no `partial_charged*` status)
  - `refund` lifecycle (`pending → success | failure`)
  - `dispute` lifecycle (`UPDATE` on single `dispute_id`, `pre_dispute → dispute` transitions, challenge/won/lost/expired, and race-free fraud `blocklist` scheduling)
  - Anomaly emitters: `integrity_failure`, 2-intent double charge (`refund`/`dispute`/undetected mutually exclusive on 2nd intent), Heron status rollback (`charged → authorized`, `requires_capture`, `amount_captured` intact, no refund/dispute scheduled on rolled-back attempt).

- [ ] **Step 1: Write failing unit tests in `simulator/tests/unit/test_post_capture.py`**

Verify:
1. `manual_multiple`: emits 2–3 `captures` rows (`capture_sequence = 1..k`), final `sum(captures.amount) == order.amount`, `payment_intent.amount_captured == order.amount`, attempt reaches `charged` (never `partial_charged*`).
2. `refund`: respects full/partial + 10% 2nd partial refund capped at `amount_captured`, `pending → success (98%) | failure (2%)` (`failure` carries `refund_error_code`).
3. `dispute`: `pre_dispute → dispute` emits an `update` with the exact same `dispute_id`; outcomes stay valid (`dispute_accepted`, `dispute_challenged → won/lost`, `dispute_expired`, `dispute_cancelled`).
4. **Race-condition test for `blocklist` feedback:** force two fraud disputes on the same `(merchant_id, fingerprint_id, profile_id)` to schedule within 1–3 days before either emits → `engine.py` + `known_or_scheduled` emits **at most 1 `blocklist` `insert` event**.
5. Double charge: spawns 2 separate `payment_intent`s (`charged`, same merchant/customer/card/amount, 2–60s apart) and applies mutually exclusive 60% refund / 15% dispute / 25% undetected on the 2nd order.
6. Heron status rollback: attempt emits `charged → authorized`, intent emits `requires_capture` with unchanged `amount_captured`, `modified_at == event.at`, and zero refund/dispute events for that attempt.
7. Same `seed` yields byte-for-byte identical `Event` sequence across repeated runs.

- [ ] **Step 2: Run tests to verify failure**

Run: `rtk uv run --project simulator pytest simulator/tests/unit/test_post_capture.py -v`
Expected: FAIL.

- [ ] **Step 3: Implement `dispute_reasons.py`, `post_capture.py`, and integrate into `lifecycle.py`, `paths.py`, `engine.py`**

- Track `known_or_scheduled: set[tuple[str, str, str | None]]` in `engine.py` (initialized from `initial_blocked_keys` when replay starts); check + add at fraud-dispute scheduling time AND verify at `blocklist` `insert` emit time before updating `blocked_keys` (ensuring `blocked_keys` only activates after the scheduled `at` timestamp so attempts before `at` are not prematurely blocked).
- Enforce `event.values["modified_at"] == event.at` (or `created_at == event.at` for `blocklist`) on every generated `Event`.

- [ ] **Step 4: Run all simulator unit tests**

Run: `rtk uv run --project simulator pytest simulator/tests/unit/ -v`
Expected: PASS.

---

### Task 11: `settle/plan.py` lọc sandbox, `answers.py`, `checks/report.py` 2 lớp, `cli.py` & test tương đương `resume` (Ca a, b, c)

**Files:**
- Modify: `simulator/src/tohaku_sim/settle/plan.py`
- Modify: `simulator/src/tohaku_sim/writers/answers.py`
- Modify: `simulator/src/tohaku_sim/checks/report.py`
- Modify: `simulator/src/tohaku_sim/cli.py`
- Modify: `simulator/tests/unit/{test_settle_plan.py,test_answers.py}`
- Create: `simulator/tests/integration/test_resume_equivalence.py`

**Interfaces:**
- Consumes: `world_initialized`, `write_world_init`, `build_init_events`, `EventCounter`, `RunStats`.
- Produces:
  - `read_ibis_captures(conn)` excluding `merchant_connector_account.test_mode = true` and asserting zero captures from `is_test` merchants if `cfg` is supplied / via `test_config.py`.
  - Two-layer `run_checks(conn, cfg, answers_dir)`:
    - **Layer 1 (exact write integrity, `tolerance = 0`):** DB counters vs `expected_stats.json` counters (`captures`, `refunds`, `disputes`, `double_charges`, `blocklist_added`).
    - **Layer 2 (distribution accuracy vs `cfg`):** compute pure-order `refund` rate (`COUNT(DISTINCT payment_id)` on non-double-charge captured orders, excluding 2nd partial refunds & double-charge refunds) against the **MCC-weighted expected refund rate** derived from `cfg` (and similarly pure-order `dispute` rate against `cfg.disputes.rate`), using Poisson tolerance `max(abs_floor, 4 * sqrt(expected))` for rare events (`dispute`, `double_charge`).

- [ ] **Step 1: Write failing unit tests (`test_settle_plan.py`, `test_answers.py`, `test_report.py`) and integration test `test_resume_equivalence.py`**

`test_resume_equivalence.py` must run 3 explicit cases against `oltp_test` (using an isolated DB or truncating between subtests) and compare full 12-table row dumps:
- **Ca (a):** init commits (`window_start - 1s`) → crash mid-`Hour 0` before `Hour 0` commits → `resume` to `end` — run both with `initial_blocklist_count = 300` AND `initial_blocklist_count = 0` → identical 12 tables as uninterrupted run.
- **Ca (b):** crash mid-arbitrary hour (`Hour 5`) between same-timestamp `payment_intent`/`payment_attempt`/`customers` writes (rollback unfinished hour), **explicitly verifying** an order arriving near the end of `Hour 4` (`04:59:5x`) whose follow-up event crosses into `Hour 5` (`05:00:xx`) stayed queued in `EventQueue` rather than leaking into `Hour 4`'s commit → `resume` → identical 12 tables (including future refunds/disputes/blocklist feedback).
- **Ca (c):** exception mid-`write_world_init` before commit → rollback leaves `world_initialized(conn) == False` and 0 rows in DB → next run completes init + window cleanly matching uninterrupted run.

- [ ] **Step 2: Run tests to confirm failures**

Run: `rtk uv run --project simulator pytest simulator/tests/unit/test_settle_plan.py simulator/tests/unit/test_answers.py simulator/tests/integration/test_resume_equivalence.py -v`
Expected: FAIL.

- [ ] **Step 3: Implement `settle/plan.py`, `answers.py`, `checks/report.py`, and `cli.py`**

- `settle/plan.py`: `LEFT JOIN merchant_connector_account mca ON a.merchant_connector_id = mca.merchant_connector_id` in `read_ibis_captures` filtering `COALESCE(mca.test_mode, false) = false` (using `LEFT JOIN`, matching `recon_capture_event.sql`, so tests seeding only `payment_attempt` still return rows); add `assert_no_test_merchant_ibis(cfg)` called from `_settle`.
- `answers.py`: exclude `is_test` and `test_mode` orders from production metrics in `RunStats`; add `captures`, `refunds`, `disputes`, `double_charges`, `blocklist_added` to `expected_stats.json`.
- `checks/report.py`: exclude `is_test` / `test_mode` from production ratio queries (`LEFT JOIN merchant_connector_account` + config test merchant IDs); when checking `orders` vs `expected_orders`, subtract `double_charges` (2nd `payment_intent` of double-charge pairs) so elevated `double_charge_rate` in `e2e_fast.yaml` does not cause false failures; check Layer 1 (`tol = 0` vs `expected_stats.json`), Layer 2 (pure-order `COUNT(DISTINCT payment_id)` refund rate vs MCC-weighted expected rate from `cfg`, pure-order dispute rate + Poisson threshold `max(abs_floor, 4 * sqrt(expected))` for `dispute` and `double_charge`), and assert test/sandbox rows `> 0`.
- `cli.py`:
  - Before entering `conn.pipeline()` backfill loop, check `if not world_initialized(conn): init_events = build_init_events(cfg, world); write_world_init(conn, init_events)` inside its own atomic transaction and record `init_events` into `EventCounter` so `event_counts.csv` accurately counts all written tables; log if world init ran.
  - Fix `--resume` deadlock for Ca (a) (`initial_blocklist_count = 0`) and `--from D > cfg.window_start`: when `args.resume` is set, only fail with `"OLTP is empty"` if `not world_initialized(conn)`. If `world_initialized(conn)` is `True` and `write_from is None` (or `write_from < vn_datetime(run_from)` when no transactional rows exist inside the run window), set `write_from = vn_datetime(run_from)` so `Hour 0` of `run_from` replays cleanly.

- [ ] **Step 4: Run simulator unit + integration tests**

Run: `rtk uv run --project simulator pytest simulator/tests/unit/ simulator/tests/integration/ -v`
Expected: PASS.

---

### Task 12: Fast E2E config (`seed` cố định), Runbook deploy/rollback & Nghiệm thu toàn tuyến 13 bảng (`simulator → OLTP → Debezium → Iceberg raw → dbt events & core → reconcile → ruff`)

**Files:**
- Create: `simulator/tests/fixtures/e2e_fast.yaml`
- Create: `pipelines/orchestration/dagster/tests/integration/test_oltp_13_tables_e2e.py`
- Modify: `pipelines/ingestion/debezium/README.md`

**Interfaces:**
- Consumes: All deliverables from Tasks 1–11.
- Produces: Automated full-stack E2E proof across all 13 OLTP tables, lifecycle transitions, schema/privacy invariants, `tohaku-cdc reconcile`, `checks/report.py`, updated operational deploy/rollback runbook, and clean `ruff`.

- [ ] **Step 1: Create `simulator/tests/fixtures/e2e_fast.yaml`**

Clone baseline rules from `config/default.yaml` with compressed delays (refund 0–1d, dispute open 1–2d, `pre_dispute` 1d, challenge 1–2d, blocklist feedback 0–1d) and elevated anomaly/lifecycle probabilities + pinned fixed `seed` (`4242`) so a 10-day window deterministically produces `> 0` rows for all 12 populated OLTP tables and every anomaly state.

- [ ] **Step 2: Write `pipelines/orchestration/dagster/tests/integration/test_oltp_13_tables_e2e.py`**

Execute inside isolated run namespace / `oltp_test` (with full teardown). **Strict ordering constraint:** Step 2 (`tohaku-sim check` Layer 1 `tol=0` + Layer 2) MUST run **before** Step 3 (synthetic `blocklist` `DELETE` & synthetic TOAST `refund` update), and the TOAST update MUST use a **dedicated synthetic `refund` row** (never mutating simulator-generated `refund` rows).

1. Reset `oltp_test`, run `tohaku-cdc bootstrap` + register Debezium & Iceberg Sink connectors for isolated E2E prefix/namespace.
2. Run simulator 10-day backfill with `e2e_fast.yaml` + fixed seed, then immediately run `tohaku-sim check` (both Layer 1 `tol=0` & Layer 2 passing).
3. After `tohaku-sim check` passes: insert 1 traceable smoke row into `fraud_check`, perform 1 `DELETE` on `public.blocklist`, and insert + update a **dedicated synthetic `refund` row** with an incompressible 16,000-char `refund_error_code` (TOAST).
4. Wait for Iceberg Sink to commit all 13 `raw.*` tables; assert zero `include: false` columns exist in any `iceberg.<prefix>raw.*` schema.
5. Run `TOHAKU_DBT_THREADS=1 dbt build --vars '{"schema_prefix": "<prefix>", "ci_guards": true}'`.
6. Assert:
   - All 13 `events.*` and `core.stg_*` tables exist with `ci_guards` unique tests passing.
   - All 12 simulator tables have `count > 0` and cover `captures` (`manual_multiple`), `refund` (`success` + `failure`), `dispute` (`pre_dispute`, `dispute_won`/`dispute_lost`/`dispute_cancelled`/`dispute_expired`/`dispute_accepted`), dynamic `blocklist`, `router_declined`, `integrity_failure`, `double_charge`, `status_rollback`.
   - Reconstructed `core.stg_blocklist` current state (`ORDER BY source_lsn DESC, kafka_offset DESC`, `WHERE NOT is_deleted`, `IS NOT DISTINCT FROM` on `profile_id`) matches `public.blocklist` 1-to-1.
   - `tohaku-cdc reconcile` reports `missing = 0, extra = 0, mismatched = 0` on all 13 tables.

- [ ] **Step 3: Update operational runbook in `pipelines/ingestion/debezium/README.md`**

Document the 2 → 13 table upgrade runbook (matching Spec §5.1):
- Deploy order (`bootstrap` → create 11 Kafka topics → update Debezium connector / clean re-snapshot when pre-existing rows exist in the 11 new tables → update Iceberg Sink → deploy dbt & Dagster).
- Rollback order (dbt/Dagster → Iceberg Sink → Debezium connector, keeping publication and Kafka topics intact).
- Production trade-offs of `REPLICA IDENTITY FULL` across all 13 tables: increased WAL volume on high-write tables (`payment_attempt`, `payment_intent`) and `ACCESS EXCLUSIVE` lock during `ALTER TABLE ... REPLICA IDENTITY FULL` (run during low-traffic window / with `lock_timeout`).

- [ ] **Step 4: Run full E2E, `ruff check`, and `ruff format --check`**

Run:
```bash
rtk env TOHAKU_DBT_THREADS=1 uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/integration/test_oltp_13_tables_e2e.py -v
rtk uv run --project pipelines/orchestration/dagster ruff check pipelines/ simulator/
rtk uv run --project pipelines/orchestration/dagster ruff format --check --diff pipelines/orchestration/dagster pipelines/ingestion/debezium simulator/
```
Expected: All E2E assertions PASS, `tohaku-cdc reconcile` passed with zero diffs across 13 tables, and `ruff` reports zero lint or format issues.

---

## Self-Review Check (completed against spec `2026-12-01-oltp-full-tables-design.md`)
- Spec §3 (`blocklist` without PG PK, `message_keys`, `reconcile`, `IS NOT DISTINCT FROM`): Tasks 1, 2, 5, 6, 12.
- Spec §4 (487 cols, pure allowlist, zero PII/BYTEA/JSON/secret, `refund.refund_error_code` TOAST): Tasks 1, 3, 4, 6.
- Spec §5 (Debezium dynamic config, `upgradeable` publication without `cdc.signal`, clean re-snapshot upgrade test, Iceberg Sink 13 routes, deploy/rollback runbook & `REPLICA IDENTITY FULL` trade-offs): Tasks 2, 3, 4, 12.
- Spec §6 (`export-avro-fixtures.sh`, `type_maps`, missing `raw` fallback `cdc_empty_events`, 6 partitioned + 5 unpartitioned `events`, 11 `core.stg_`, `recon_capture_event.sql` `test_mode` filter, Trino `2g` `THREADS=1`): Tasks 4, 5, 6.
- Spec §7 (`world init` atomic at `window_start - 1s`, `world_initialized()`, 8-table `resume_point`, in-memory state, race-free `blocklist`, `captures`/`refund`/`dispute`/anomalies, 2-layer `checks/report.py`, `settle/plan.py` sandbox + assert): Tasks 7, 8, 9, 10, 11.
- Spec §8 (unit + integration + 3-case resume + TOAST Ca 1 & Ca 2 + isolated 13-table privacy + fast E2E + `reconcile` + `ruff`): Tasks 1–12.
