# CDC trên nguồn simulator — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

> **Cập nhật 2026-10-21:** CDC đã chuyển sang Avro với Schema Registry (decision 008, plan `2026-10-21-cdc-avro-registry.md`). Task 7–8 chạy **sau** lát đó, trên định dạng Avro: số liệu kích thước và dung lượng ổ đĩa lấy theo `.data/cdc/avro-slice/size-report.md`; một tuần dữ liệu đo trước rồi mới quyết định một tháng. Task 1–6 giữ nguyên.

**Goal:** Gắn CDC lát 2 vào `oltp_test` do simulator sinh, chứng minh bằng đối soát rằng CDC đúng qua snapshot, stream và các kịch bản crash, rồi viết báo cáo nghiệm thu.

**Architecture:** Simulator được thêm chế độ resume, commit theo ranh giới giờ mô phỏng, nên dữ liệu có thể đổ thành nhiều đoạn và luôn bằng một lần chạy liền. `tohaku_cdc` được thêm lệnh `reconcile`: dựng trạng thái cuối từ Kafka và so từng dòng với Postgres. Lệnh `reset` có chốt an toàn. Script `campaign.sh` điều phối các pha, gây lỗi bằng Docker và ghi timeline. Phần chạy thật (Task 6–8) dùng chính các công cụ đó.

**Tech Stack:** Python 3.12, uv, psycopg 3, confluent-kafka, pytest. Postgres 17.11, Kafka 4.1.1, Debezium 3.3.2, Prometheus v3.5.0, Grafana 12.2.0, Docker Compose.

**Spec:** `docs/superpowers/specs/2026-10-20-cdc-real-source-design.md`

## Global Constraints

- Comment, docstring, identifier viết tiếng Anh; tài liệu và báo cáo viết tiếng Việt. Commit **không** có dòng `Co-Authored-By` hay bất kỳ attribution AI nào.
- Không dữ liệu thẻ/cá nhân thật. Mọi dữ liệu do simulator sinh.
- Nguồn CDC duy nhất: DB `oltp_test` trong container `tohaku-psp-oltp-1` (project `tohaku-psp`, network `tohaku-psp_default`). Không viết cứng `oltp_test` trong code ngoài chốt reset (`reset` chỉ chạy khi DB tên đúng `oltp_test`).
- Sau khi slot chính tồn tại, không TRUNCATE `oltp_test`, trừ lệnh `reset` (Task 5).
- Test tích hợp của simulator chỉ chạy với `TOHAKU_TEST_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/sim_test`.
- Secrets nằm trong `.secrets/` (gitignored), mỗi file quyền `600`. Không push. Stack test dùng project `tohaku-cdc-test-*` và cổng host `TOHAKU_KAFKA_PORT=29092 TOHAKU_CONNECT_PORT=28083 TOHAKU_PROMETHEUS_PORT=29090 TOHAKU_GRAFANA_PORT=23000`. Main stack (`tohaku-cdc`) giữ 19092/18083/19090/13000.
- Không đổi column policy, `connectors/payments.json` hay ngưỡng alert. Cần đổi thì ghi phát hiện trong báo cáo.
- Topic chính giữ 7 ngày. Từ lúc register ở Task 7 tới đối soát cuối ở Task 7 phải xong trong 7 ngày.
- Bằng chứng thô ở `.data/cdc/campaign/<run>/` (gitignored).

## Review Focus

1. **Crash giữa transaction của một giờ mô phỏng** (backfill chết vì Postgres restart): resume phải không INSERT trùng PK và cho ra DB giống chạy liền. Test: `test_resume_after_crash_mid_hour` (Task 2).
2. **Giờ mô phỏng không có event nào** ngay trước điểm crash: điểm nối suy từ `max(modified_at)` vẫn đúng. Test: `test_resume_point_skips_empty_hours` (Task 2).
3. **Event `op=d` và tombstone** (dòng fixture do test CDC xóa khi dọn): đối soát không coi là thiếu hay thừa. Test: `test_delete_and_tombstone_remove_key` (Task 4).
4. **Event lặp cùng `(khóa, LSN)`** sau crash: đếm vào `duplicates`, không làm hỏng trạng thái cuối. Test: `test_duplicate_lsn_counted_not_applied_twice` (Task 4).
5. **Reset bị trỏ nhầm vào `oltp`, hoặc còn slot lạ trên nguồn:** từ chối trước mọi thao tác xóa. Test: `test_reset_refuses_non_oltp_test` và `test_reset_refuses_foreign_slots` (Task 5).

---

### Task 1: Engine simulator commit theo giờ, ghi tiếp từ một mốc và đếm event

**Files:**
- Modify: `simulator/src/tohaku_sim/engine.py` (`run_backfill`)
- Test: `simulator/tests/unit/test_engine.py`

**Interfaces:**
- Produces: `run_backfill(cfg, seed, start: date, end_exclusive: date, sink: Sink, on_day_done=None, on_order=None, write_from: datetime | None = None, on_event: Callable[[Event], None] | None = None) -> RunStats`
  - Cuối mỗi giờ mô phỏng: ghi `queue.pop_before(<đầu giờ kế>)` rồi `sink.flush()`. Mỗi lần flush là ranh giới commit.
  - Event có `at < write_from` không được `sink.write`. `on_event` vẫn được gọi cho **mọi** event có `at < end_exclusive`, kể cả event bị bỏ qua.
  - `on_order` và `RunStats` vẫn phủ mọi đơn trong `[start, end_exclusive)`.

- [ ] **Step 1: Viết test thất bại** trong `test_engine.py`. Dùng `ListSink` có sẵn, mở rộng để ghi lại các lần flush:

```python
def test_flush_only_at_hour_boundaries(cfg):
    sink = MarkSink()                       # records ("event", e) and ("flush", None) in order
    run_backfill(cfg, SEED, date(2025, 10, 13), date(2025, 10, 14), sink)
    batches = sink.batches()                # list of event lists between flushes
    assert len(batches) == 24
    for i, batch in enumerate(batches):
        lo, hi = vn_datetime(date(2025, 10, 13), i), vn_datetime(date(2025, 10, 13), i) + timedelta(hours=1)
        assert all(lo <= e.at < hi for e in batch)

def test_resume_equals_continuous(cfg):
    start, mid, end = date(2025, 10, 13), date(2025, 10, 15), date(2025, 10, 17)
    full, _ = _run(cfg, start, end)
    first, _ = _run(cfg, start, mid)
    second, _ = _run(cfg, start, end, write_from=vn_datetime(mid))
    assert first.events + second.events == full.events

def test_resume_mid_day_equals_continuous(cfg):
    start, end = date(2025, 10, 13), date(2025, 10, 15)
    cut = vn_datetime(date(2025, 10, 14), 9)
    full, _ = _run(cfg, start, end)
    second, _ = _run(cfg, start, end, write_from=cut)
    assert [e for e in full.events if e.at < cut] + second.events == full.events

def test_on_event_sees_skipped_events(cfg):
    seen = []
    sink, _ = _run(cfg, date(2025, 10, 13), date(2025, 10, 14),
                   write_from=vn_datetime(date(2025, 10, 13), 12), on_event=seen.append)
    full, _ = _run(cfg, date(2025, 10, 13), date(2025, 10, 14))
    assert seen == full.events and len(sink.events) < len(seen)
```

- [ ] **Step 2: Chạy và xác nhận fail**

Run: `uv run --project simulator pytest simulator/tests/unit/test_engine.py -q`
Expected: FAIL. `test_flush_only_at_hour_boundaries` ra 1 batch thay vì 24; các test còn lại báo `TypeError: unexpected keyword argument 'write_from'`.

- [ ] **Step 3: Sửa `run_backfill`.** Thêm vòng ghi theo giờ, `write_from`, `on_event`. Gom mọi lần ghi qua một hàm nội bộ `emit(event)` để gọi `on_event` rồi mới lọc theo `write_from`. Thứ tự event phải giữ nguyên như cũ: `pop_before(hour_end)` chỉ ghi sớm hơn những event vốn sẽ được ghi ngay sau đó.

- [ ] **Step 4: Chạy toàn bộ unit test simulator**

Run: `uv run --project simulator pytest simulator/tests/unit -q`
Expected: PASS hết, gồm các test engine cũ.

- [ ] **Step 5: Commit**

```bash
git add simulator/src/tohaku_sim/engine.py simulator/tests/unit/test_engine.py
git commit -m "feat(simulator): commit theo ranh giới giờ mô phỏng và ghi tiếp từ một mốc"
```

### Task 2: CLI `backfill --resume`, `event_counts.csv` và lệnh `count`

**Files:**
- Modify: `simulator/src/tohaku_sim/cli.py`, `simulator/src/tohaku_sim/writers/answers.py`, `simulator/src/tohaku_sim/writers/postgres.py`, `simulator/README.md`
- Test: `simulator/tests/unit/test_answers.py`, `simulator/tests/integration/test_cli.py`

**Interfaces:**
- Consumes: `run_backfill(..., write_from=, on_event=)` từ Task 1.
- Produces:
  - `writers/postgres.py`: `resume_point(conn) -> datetime | None`. Lấy `max(modified_at)` trên cả hai bảng (cột lưu UTC naive theo `to_db_timestamp`), đổi sang datetime aware UTC, làm tròn xuống đầu giờ rồi cộng 1 giờ. DB rỗng thì trả `None`.
  - `writers/answers.py`:
    - `write_run_identity(answers_dir, seed, config_hash, run_from)`: ghi `run_identity.json`.
    - `read_run_identity(answers_dir) -> dict | None`.
    - `EventCounter` có `add(event)` và `write(answers_dir)`. Nó ghi `event_counts.csv` với các cột `day,table,op,count`; `day` là ngày giờ VN của `event.at`, `table` là `public.<table>`, `op` thuộc `insert|update`.
    - `count_events(answers_dir, day_from: date, day_to_exclusive: date) -> dict[str, dict[str, int]]`, ví dụ `{"public.payment_attempt": {"c": n, "u": n}, ...}`.
  - CLI:
    - `tohaku-sim backfill --resume [--from D0] --to D`. `--from` phải bằng `run_from` trong `run_identity.json`; `--resume` và `--truncate` loại trừ nhau.
    - `tohaku-sim count --from D1 --to D2` in JSON của `count_events`.
  - Backfill mới (không resume) ghi `run_identity.json` **trước** khi ghi DB. `run_identity.json` không nằm trong `_STALE_ANSWER_FILES`.
  - Resume:
    - Từ chối (exit 2) khi DB rỗng, thiếu hoặc lệch `run_identity` (seed, `config_hash`, `run_from`), hoặc khi `resume_point < run_from`.
    - Khi `resume_point >= vn_datetime(--to)`: in `nothing to resume` và exit 0.
    - Ngược lại gọi `run_backfill(cfg, seed, run_from, run_to, sink, write_from=resume_point, on_event=counter.add, ...)`, rồi ghi lại toàn bộ answers với `run_from` gốc và `run_to` mới.

- [ ] **Step 1: Viết unit test thất bại** trong `test_answers.py`:

```python
def test_event_counts_roundtrip(tmp_path):
    c = EventCounter()
    c.add(Event(vn_datetime(date(2025, 11, 1), 1), "insert", "payment_attempt", {}, {}))
    c.add(Event(vn_datetime(date(2025, 11, 1), 2), "update", "payment_attempt", {}, {}))
    c.add(Event(vn_datetime(date(2025, 10, 31), 23), "insert", "payment_intent", {}, {}))
    c.write(tmp_path)
    assert count_events(tmp_path, date(2025, 11, 1), date(2025, 11, 2)) == {
        "public.payment_attempt": {"c": 1, "u": 1}, "public.payment_intent": {"c": 0, "u": 0}}
```

- [ ] **Step 2: Viết integration test thất bại** trong `test_cli.py`. Các test này dùng fixture `pg_dsn` có sẵn, tức `sim_test`:

```python
def test_resume_matches_continuous_backfill(pg_dsn, tmp_path):
    # backfill 2025-10-13..15, resume to 17 -> table_digest A; truncate; backfill 13..17 -> digest B
    assert digest_a == digest_b
    assert count_events(answers, date(2025,10,15), date(2025,10,17)) == statements_written_in_resume

def test_resume_after_crash_mid_hour(pg_dsn, tmp_path):
    # run_backfill with a PostgresSink wrapper that raises after 300 writes (inside an hour's transaction),
    # then `backfill --resume --to 2025-10-15`; compare digest with a continuous 13..15 run
    assert digest_resumed == digest_continuous

def test_resume_point_skips_empty_hours(pg):
    # insert one intent with modified_at 2025-10-13 02:59:59 UTC
    assert resume_point(pg) == datetime(2025, 10, 13, 3, tzinfo=timezone.utc)

def test_resume_refuses_other_seed(pg_dsn, tmp_path):
    assert main([... "backfill", "--seed", "42", "--from", "2025-10-13", "--to", "2025-10-14"]) == 0
    assert main([... "backfill", "--resume", "--seed", "7", "--from", "2025-10-13", "--to", "2025-10-15"]) == 2

def test_resume_refuses_without_identity(pg_dsn, tmp_path): ...   # rows present, no run_identity.json -> 2
def test_resume_and_truncate_are_exclusive(pg_dsn, tmp_path): ... # argparse error, exit 2
```

`table_digest` là helper trong test: `md5(string_agg(t::text, '|' ORDER BY <pk>))` trên mỗi bảng. `statements_written_in_resume` lấy từ bộ đếm của sink.

- [ ] **Step 3: Tạo DB `sim_test` rồi chạy và xác nhận fail**

Run: `docker compose -f simulator/compose.yml exec -T oltp bash /apply_migrations.sh sim_test && TOHAKU_TEST_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/sim_test uv run --project simulator pytest simulator/tests/unit/test_answers.py simulator/tests/integration/test_cli.py -q`
Expected: FAIL với `ImportError` (`EventCounter`, `resume_point`) hoặc `unrecognized arguments: --resume`.

- [ ] **Step 4: Hiện thực** các interface trên. `PostgresSink` thêm `statements: dict[str, int]`: số lệnh đã commit theo `public.<table>.<insert|update>`, chỉ cộng khi `flush`.

- [ ] **Step 5: Chạy toàn bộ test simulator**

Run: `TOHAKU_TEST_OLTP_DSN=postgresql://tohaku:tohaku@localhost:55432/sim_test uv run --project simulator pytest simulator/tests -q`
Expected: PASS hết (120 test cũ cộng test mới).

- [ ] **Step 6: Cập nhật `simulator/README.md`:**
  - `TOHAKU_TEST_OLTP_DSN` chuyển sang `sim_test`, thêm lệnh tạo `sim_test`;
  - thêm mục "Chạy tiếp (resume)" (cách tìm điểm nối, điều kiện từ chối);
  - mô tả `event_counts.csv`, lệnh `count`;
  - ghi rõ rằng `oltp_test` là nguồn CDC và không được truncate.

- [ ] **Step 7: Commit**

```bash
git add simulator/
git commit -m "feat(simulator): backfill --resume, đếm event theo ngày và lệnh count"
```

### Task 3: Chuẩn bị nguồn `oltp_test` cho CDC

**Files:**
- Modify: `simulator/compose.yml`
- Create: `simulator/scripts/prepare_cdc_source.sh`
- Modify: `infra/services/postgres/README.md` (thêm mục "Nguồn local từ simulator" trỏ tới script)

**Interfaces:**
- Produces, mọi file ngoài Git:
  - `.secrets/{admin-password,source-password,connect.properties,monitor-password,grafana-admin-password}`;
  - `.secrets/source-handoff.json` dạng `{"host":"oltp","port":5432,"database":"oltp_test","system_identifier":"<id>","network":"tohaku-psp_default"}`;
  - `.env` ở gốc worktree. Các giá trị khác `.env.example`: `TOHAKU_SOURCE_HOST=oltp`, `TOHAKU_SOURCE_NETWORK=tohaku-psp_default`, `TOHAKU_SOURCE_DATABASE=oltp_test`, `TOHAKU_SOURCE_USER=tohaku_cdc`, `TOHAKU_ADMIN_USER=tohaku`, các `*_FILE` trỏ vào `.secrets/`, `TOHAKU_CONNECT_SECRET_FILE=./.secrets/connect.properties`.
  - Role `tohaku_cdc_monitor` trên instance, có `CONNECT` trên `oltp_test` và `pg_monitor`.

- [ ] **Step 1: Kiểm trạng thái trước khi sửa**

Run: `docker exec tohaku-psp-oltp-1 psql -U tohaku -d oltp -Atc "show wal_level; select count(*) from payment_intent"`
Expected: `replica` và `20514`. Ghi lại con số này để so ở Step 4.

- [ ] **Step 2: Thêm `command:` cho service `oltp`** trong `simulator/compose.yml`: `postgres -c wal_level=logical -c max_replication_slots=8 -c max_wal_senders=8 -c max_slot_wal_keep_size=1GB`. Đặt 8 vì slot chính cộng tối đa vài slot tạm của các test chạy tuần tự, có dư; lý do ghi trong comment của file.

- [ ] **Step 3: Viết `prepare_cdc_source.sh`.** Script chạy lại được nhiều lần (idempotent):
  - tạo secret ngẫu nhiên nếu chưa có (`openssl rand -hex 24`, `chmod 600`);
  - `admin-password` chứa `tohaku`;
  - `connect.properties` chứa `password=<source-password>`;
  - tạo role monitor nếu thiếu;
  - đọc `system_identifier` rồi ghi handoff;
  - ghi `.env` chỉ khi chưa có, có sẵn thì in diff các khóa nguồn và exit 1;
  - không bao giờ chạy `TRUNCATE`, `DROP` hay `ALTER SYSTEM`.

- [ ] **Step 4: Áp dụng và kiểm**

Run: `docker compose -f simulator/compose.yml up -d --wait oltp && simulator/scripts/prepare_cdc_source.sh && docker exec tohaku-psp-oltp-1 psql -U tohaku -d oltp -Atc "show wal_level; select count(*) from payment_intent"`
Expected: `logical` và `20514` (volume giữ nguyên).

- [ ] **Step 5: Preflight phía CDC**

Run: `docker compose -f docker-compose.yml -f infra/services/kafka-connect/source-network.compose.yml run --rm cdc-tools preflight --phase prepare`
Expected: mọi dòng `OK`, exit 0. `oltp_test` còn trống là bình thường với phase prepare.

- [ ] **Step 6: Commit**

```bash
git add simulator/compose.yml simulator/scripts/prepare_cdc_source.sh infra/services/postgres/README.md
git commit -m "feat: chuẩn bị oltp_test làm nguồn CDC (logical replication, secrets, handoff)"
```

### Task 4: Lệnh `tohaku-cdc reconcile`

**Files:**
- Create: `pipelines/ingestion/debezium/src/tohaku_cdc/reconcile.py`
- Modify: `pipelines/ingestion/debezium/src/tohaku_cdc/cli.py`
- Test: `pipelines/ingestion/debezium/tests/unit/test_reconcile.py`

**Interfaces:**
- Consumes: `Event` (settings.py), `decode_event`, `consumer_config` (events.py), `ColumnPolicy`, `load_policy` (policy.py), `connect_source` (source.py), `output_topics` (connector.py).
- Produces:
  - `normalize_pg_value(pg_type: str, value) -> object`. Type `TIMESTAMP` (naive, coi là UTC) đổi thành số micro giây từ epoch. `None`, bool, int, str giữ nguyên.
  - `row_digest(values: list) -> bytes`: blake2b 16 byte trên `json.dumps(values, separators=(",", ":"))`.
  - `included_columns(policy, table) -> tuple[str, ...]`: các cột `include` theo thứ tự trong policy.
  - `class TopicState(policy, table)`, thuộc tính `rows: dict[tuple, bytes]`, `ops: Counter`, `duplicates: int`, `order_violations: int`, phương thức `apply(event: Event) -> None`:
    - khóa là tuple lấy theo `policy.keys[table]`;
    - `r/c/u` thì `rows[key] = row_digest(after theo included_columns)`;
    - `d` thì xóa khóa; tombstone bỏ qua;
    - `(key, source["lsn"])` đã gặp với op `c/u/d` thì `duplicates += 1` và không áp lại;
    - LSN giảm theo khóa (bỏ qua `r`) thì `order_violations += 1`.
  - `compare(kafka: dict, pg: dict) -> dict`: `{"missing": n, "extra": n, "mismatched": n, "samples": {...≤20 khóa mỗi loại}}`. `missing` là có ở PG mà không có ở Kafka.
  - `evaluate(result: dict, expect: dict) -> list[str]`: danh sách lý do FAIL, rỗng nghĩa là PASS. `expect = {"reads": {table: n} | None, "changes": {table: {"c": n, "u": n}} | None}`. Lặp hoặc đảo thứ tự không làm FAIL mà đưa vào `findings` (spec §7.2).
  - `run_reconcile(settings, policy, expect: dict, output: Path) -> dict`. Đọc mỗi topic bảng từ offset đầu tới high watermark lấy lúc bắt đầu, dùng `read_committed`, `assign` partition, không commit group. Đọc PG bằng server-side cursor, `itersize` 10000, với role runtime. Ghi `output/reconcile.json`.
  - CLI: `tohaku-cdc reconcile --expect PATH --output DIR`, exit 0 nếu PASS, 4 nếu FAIL.

- [ ] **Step 1: Viết test thất bại** `tests/unit/test_reconcile.py`. Dùng `Event` dựng tay và policy thật từ fixture `policy` của conftest:

```python
def test_timestamp_normalized_to_micros():
    assert normalize_pg_value("TIMESTAMP", datetime(2026, 10, 20, 0, 0, 0, 123456)) == 1792454400123456
    assert normalize_pg_value("VARCHAR(64)", "x") == "x" and normalize_pg_value("BIGINT", None) is None

def test_same_row_same_digest_from_kafka_and_pg(policy): ...   # after-dict vs normalized PG row -> equal digests
def test_update_replaces_and_delete_and_tombstone_remove_key(policy): ...  # r then u -> new digest; d -> key gone; tombstone no-op
def test_duplicate_lsn_counted_not_applied_twice(policy):
    s = TopicState(policy, "public.payment_attempt")
    s.apply(ev("u", key, after1, lsn=100)); s.apply(ev("u", key, after2, lsn=200)); s.apply(ev("u", key, after1, lsn=100))
    assert s.duplicates == 1 and s.rows[k] == row_digest(vals(after2))
def test_lsn_regression_counted(policy): ...                   # lsn 200 then 150 on same key -> order_violations == 1
def test_compare_counts_missing_extra_mismatched(): ...
def test_evaluate_fails_on_content_and_counts_only():
    ok = {"tables": {"public.payment_attempt": {"missing": 0, "extra": 0, "mismatched": 0, "ops": {"r": 5, "c": 2, "u": 3}, "duplicates": 2}}}
    assert evaluate(ok, {"reads": {"public.payment_attempt": 5}, "changes": {"public.payment_attempt": {"c": 2, "u": 3}}}) == []
    assert evaluate(ok, {"reads": {"public.payment_attempt": 6}, "changes": None}) != []
```

- [ ] **Step 2: Chạy và xác nhận fail**

Run: `cd pipelines/ingestion/debezium && uv run pytest tests/unit/test_reconcile.py -q`
Expected: FAIL với `ModuleNotFoundError: tohaku_cdc.reconcile`.

- [ ] **Step 3: Hiện thực `reconcile.py` và subcommand CLI** như Interfaces. Số `ops` trong kết quả đếm cả event lặp, để thấy được chiều lệch khi lặp xảy ra.

- [ ] **Step 4: Chạy toàn bộ unit test CDC**

Run: `cd pipelines/ingestion/debezium && uv run pytest tests/unit -q`
Expected: PASS (180 test cũ cộng test mới).

- [ ] **Step 5: Commit**

```bash
git add pipelines/ingestion/debezium/src/tohaku_cdc/reconcile.py pipelines/ingestion/debezium/src/tohaku_cdc/cli.py pipelines/ingestion/debezium/tests/unit/test_reconcile.py
git commit -m "feat(cdc): lệnh reconcile so trạng thái cuối Kafka với Postgres"
```

### Task 5: Lệnh `reset` có chốt và script `campaign.sh`

**Files:**
- Create: `pipelines/ingestion/debezium/src/tohaku_cdc/reset.py`, `pipelines/ingestion/debezium/scripts/campaign.sh`
- Modify: `pipelines/ingestion/debezium/src/tohaku_cdc/cli.py`, `pipelines/ingestion/debezium/src/tohaku_cdc/connect_api.py` (thêm `delete_connector(name)`)
- Test: `pipelines/ingestion/debezium/tests/unit/test_reset.py`

**Interfaces:**
- Produces:
  - `assert_reset_target(settings, confirm: str, slots: list[str]) -> None`. Raise `CdcError("OWNERSHIP", ...)` khi `settings.source_database != "oltp_test"`, khi `confirm != settings.source_database`, hoặc khi `slots` có slot khác `settings.slot_name`.
  - `reset_source(settings, policy, api, confirm: str) -> list[str]`. Các bước theo thứ tự: in kế hoạch; xóa connector (bỏ qua nếu 404); `pg_drop_replication_slot(slot)`; `DROP PUBLICATION IF EXISTS`; xóa topic `output_topics(prefix)` qua Kafka AdminClient; `TRUNCATE public.payment_intent, public.payment_attempt`. Trả về danh sách bước đã làm.
  - CLI: `tohaku-cdc reset --confirm <db>`.
  - `campaign.sh <cmd>`. Đọc `.env` gốc; evidence ở `.data/cdc/campaign/$TOHAKU_CAMPAIGN_RUN/`; mọi thao tác Docker ghi `{"step","action","ns"}` vào `timeline.jsonl`:
    - `up`: main stack với overlay nguồn và `--profile monitoring`, rồi kafka-init.
    - `backfill <from> <to> [--resume]`: chạy `tohaku-sim` trên host với `TOHAKU_OLTP_DSN=…/oltp_test` và `--answers-dir .data/cdc/campaign/$RUN/answers`. Trước và sau, ghi `pg_current_wal_lsn()` vào `wal.jsonl`.
    - `register`: bootstrap → preflight ready → register → wait-ready.
    - `segment <to> <fault>`: `fault ∈ none|pg-restart|connect-kill|kafka-outage|reregister`. Backfill resume chạy nền; khi `wal.jsonl` cho thấy đã ghi ít nhất 1 giờ mô phỏng thì gây lỗi kéo dài `TOHAKU_FAULT_SECONDS` (mặc định 60). Với `pg-restart`, backfill chết là chuyện được dự kiến; script chạy lại `--resume` tới đủ `<to>`. Sau đó `wait-ready` rồi `reconcile`.
    - `reconcile <label> <changes-from> <changes-to>`: dựng `expect.json`. `reads` lấy từ `snapshot_rows.json` mà `register` đã ghi; `changes` lấy từ `tohaku-sim count`. Sau đó chạy `tohaku-cdc reconcile`.
    - `reset`: gọi `tohaku-cdc reset --confirm oltp_test`, đòi người dùng gõ `oltp_test` qua stdin. Lệnh này không được gọi từ lệnh nào khác.
  - Lệnh gây lỗi cố định, không lắp ghép từ input:
    - `docker compose -f simulator/compose.yml stop/start oltp`;
    - `docker kill -s KILL tohaku-cdc-connect-1` rồi `docker compose … start connect`;
    - `docker compose … stop/start kafka`;
    - REST `DELETE /connectors/<name>` rồi `register`.

- [ ] **Step 1: Viết test thất bại** `tests/unit/test_reset.py`:

```python
def test_reset_refuses_non_oltp_test():
    with pytest.raises(CdcError): assert_reset_target(replace(S, source_database="oltp"), "oltp", ["tohaku_payments_cdc"])
def test_reset_requires_matching_confirm():
    with pytest.raises(CdcError): assert_reset_target(S, "yes", [])
def test_reset_refuses_foreign_slots():
    with pytest.raises(CdcError): assert_reset_target(S, "oltp_test", ["tohaku_payments_cdc", "tohaku_payments_cdc_r1ab"])
def test_reset_accepts_own_slot_only():
    assert_reset_target(S, "oltp_test", ["tohaku_payments_cdc"]) is None
def test_campaign_rejects_unknown_fault():
    r = subprocess.run([CAMPAIGN, "segment", "2025-12-01", "rm-rf"], capture_output=True)
    assert r.returncode == 2
```

- [ ] **Step 2: Chạy và xác nhận fail**

Run: `cd pipelines/ingestion/debezium && uv run pytest tests/unit/test_reset.py -q`
Expected: FAIL với `ModuleNotFoundError: tohaku_cdc.reset` (và campaign.sh chưa tồn tại).

- [ ] **Step 3: Hiện thực** `reset.py`, subcommand CLI, `delete_connector` và `campaign.sh`. `campaign.sh` kiểm tham số trước mọi lệnh Docker (`set -euo pipefail`, `case` cho fault).

- [ ] **Step 4: Chạy unit test CDC**

Run: `cd pipelines/ingestion/debezium && uv run pytest tests/unit -q`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add pipelines/ingestion/debezium/
git commit -m "feat(cdc): reset có chốt cho oltp_test và script campaign gây lỗi có kiểm soát"
```

### Task 6: Chạy bộ nghiệm thu đã có (spec §7.1) với nguồn thật

**Files:**
- Modify: chỉ code hoặc test mà phát hiện chỉ ra. Mỗi sửa đi kèm test tái hiện, theo superpowers:systematic-debugging rồi TDD.

**Interfaces:**
- Consumes: `.env`, `.secrets/source-handoff.json` (Task 3).

- [ ] **Step 1: Chạy nhóm `source`**

Run: `COMPOSE_PROJECT_NAME=tohaku-cdc-test-src TOHAKU_KAFKA_PORT=29092 TOHAKU_CONNECT_PORT=28083 TOHAKU_SOURCE_HANDOFF_FILE=$PWD/.secrets/source-handoff.json pipelines/ingestion/debezium/scripts/test-stack.sh source`
Expected: mọi test `-m source` PASS. Đây là lần đầu chạy với nguồn thật; FAIL nào cũng là phát hiện. Với mỗi FAIL, tìm nguyên nhân, viết test tái hiện, sửa, chạy lại, rồi ghi một dòng vào `.data/cdc/campaign/findings.md`: nguyên nhân, sửa code hay sửa test, commit nào.

- [ ] **Step 2: Chạy `recovery` rồi `benchmark`**

Run: tương tự với `COMPOSE_PROJECT_NAME=tohaku-cdc-test-rec … test-stack.sh recovery`, sau đó `COMPOSE_PROJECT_NAME=tohaku-cdc-test-bench … pipelines/ingestion/debezium/scripts/benchmark.sh`
Expected: PASS. Benchmark ghi `result.json` và `summary.md` vào `.data/cdc/benchmarks/<run>/`.

- [ ] **Step 3: Dọn và kiểm**

Run: `docker exec tohaku-psp-oltp-1 psql -U tohaku -d oltp_test -Atc "select slot_name from pg_replication_slots; select count(*) from payment_intent"` và `docker compose -p <mỗi project test> down`
Expected: không còn slot nào, không còn dòng fixture (count = 0). Còn thì dọn theo namespace của run đó, ghi lại thành phát hiện.

- [ ] **Step 4: Commit các sửa** (nếu có), mỗi phát hiện một commit với message `fix(cdc): …`.

### Task 7: Chiến dịch chính — pha A, pha B theo đoạn, CR-01..04, monitoring

**Files:** không có file mới trong Git. Bằng chứng nằm ở `.data/cdc/campaign/$TOHAKU_CAMPAIGN_RUN/`.

**Interfaces:**
- Consumes: `campaign.sh` (Task 5), resume và `count` (Task 2), `reconcile` (Task 4).

Ruling của plan: spec §5 nói đo WAL/ngày trong pha A. Nhưng `REPLICA IDENTITY FULL` và slot chỉ có sau bootstrap, mà bootstrap phải chạy **sau** backfill pha A (README nguồn: tạo slot sát lúc register để không giữ WAL vô ích). Vì vậy WAL/ngày được đo ở đoạn B1, tức đoạn đầu của pha B, không có lỗi. Giới hạn WAL được chỉnh trước B2. `max_slot_wal_keep_size` là tham số đọc lại được (sighup), áp bằng `ALTER SYSTEM` + `pg_reload_conf()` **bởi bên nguồn**, nên nằm trong runbook chứ không trong code CDC.

- [ ] **Step 1:** `campaign.sh up`. Mở Grafana `http://127.0.0.1:13000` (dashboard `tohaku-cdc`) và Prometheus `http://127.0.0.1:19090/alerts`.
- [ ] **Step 2: Pha A.** `campaign.sh backfill 2025-10-01 2025-11-01`, sau đó `campaign.sh register`.
  Expected: `wait-ready` OK; `snapshot_rows.json` có số dòng hai bảng.
  Rồi `campaign.sh reconcile A - -`.
  Expected: PASS với `missing = extra = mismatched = 0` và `ops.r` bằng `snapshot_rows`.
- [ ] **Step 3: B1.** `campaign.sh segment 2025-11-08 none`.
  Expected: reconcile PASS. Từ `wal.jsonl`, tính WAL byte trên mỗi ngày dữ liệu. Ước lượng WAL của đoạn B6 bằng số ngày × bytes/ngày × hệ số 2. Nếu vượt `1GB`, bên nguồn nâng `max_slot_wal_keep_size`. Ghi giá trị và lý do vào `findings.md`.
- [ ] **Step 4: Các đoạn có lỗi.** Chạy lần lượt; mỗi đoạn kết thúc bằng reconcile PASS (spec §7.2).

  | Lệnh | Kịch bản |
  |---|---|
  | `segment 2025-12-01 pg-restart` | CR-01 |
  | `segment 2026-01-01 connect-kill` | CR-02 |
  | `segment 2026-02-01 kafka-outage` | CR-03 |
  | `segment 2026-03-01 reregister` | CR-04 |

  Với mỗi đoạn, ghi vào `findings.md`:
  - alert đã bật kèm thời điểm, đọc từ Prometheus `/api/v1/alerts` lúc lỗi và sau hồi phục;
  - `duplicates`, `order_violations`;
  - có cần người can thiệp không.

  Kỳ vọng alert: CR-01 thì `CdcSourceUnreachable`; CR-03 thì panel retained WAL tăng. Alert lẽ ra phải bật mà im lặng là phát hiện.
- [ ] **Step 5: B6.** `campaign.sh segment 2026-10-01 none`.
  Expected: reconcile PASS. Sau đó chạy `tohaku-sim check` với answers của campaign; kết quả mọi dòng đều PASS.
- [ ] **Step 6:** Nếu bất kỳ bước nào FAIL vì lỗi code: debug, viết test tái hiện, sửa, commit. Khi dữ liệu đã hỏng thì `campaign.sh reset` và quay lại Step 2, kiểm lại hạn 7 ngày. Mỗi lần reset ghi vào `findings.md`.

### Task 8: CR-05 mất WAL và báo cáo nghiệm thu

**Files:**
- Create: `pipelines/ingestion/debezium/acceptance-report.md`
- Modify: `pipelines/ingestion/debezium/README.md` (bảng trạng thái nghiệm thu trỏ tới báo cáo), `README.md` gốc (dòng trạng thái CDC), `simulator/README.md` nếu kết quả đo đổi hướng dẫn

- [ ] **Step 1:** Ghi lag và `wal_status` của slot chính (`pg_replication_slots`).
  Expected: `wal_status = reserved`, lag nhỏ.
- [ ] **Step 2: CR-05.** Chép handoff thành `.secrets/source-handoff-walfault.json` có `"wal_fault": true`, rồi chạy `TOHAKU_ALLOW_WAL_FAULT=1 TOHAKU_SOURCE_HANDOFF_FILE=… COMPOSE_PROJECT_NAME=tohaku-cdc-test-wal … test-stack.sh wal-loss`.
  Expected: test PASS (`CdcSlotWalLost` cho slot test, connector không tự snapshot lại).
- [ ] **Step 3:** Kiểm lại slot chính. `wal_status` khác `lost` thì ghi PASS. Nếu slot chính bị mất, ghi thành phát hiện ("CR-05 làm mất slot chính"), giữ kết quả đối soát đã có ở Task 7, và không reset tự động.
- [ ] **Step 4: Viết `acceptance-report.md`** (tiếng Việt), gồm:
  - bảng CDC-01..14, CR-01..05, benchmark với PASS/FAIL/BLOCKED kèm lý do;
  - kết quả reconcile của A, B1..B6 (số dòng, missing/extra/mismatched, duplicates);
  - WAL/ngày và giới hạn đề xuất;
  - alert theo từng kịch bản;
  - các phát hiện lấy từ `findings.md` cùng commit đã sửa;
  - rủi ro còn lại (TRUNCATE, giới hạn 7 ngày retention);
  - checklist chuyển sang `oltp`: đổi `TOHAKU_SOURCE_DATABASE`, handoff, tên slot/publication/prefix; backfill `oltp` theo quy tắc mới; không truncate.
- [ ] **Step 5: Kiểm toàn bộ**

Run: `cd pipelines/ingestion/debezium && uv run pytest tests/unit -q` và `TOHAKU_TEST_OLTP_DSN=…/sim_test uv run --project simulator pytest simulator/tests -q`
Expected: PASS cả hai.

- [ ] **Step 6: Commit**

```bash
git add pipelines/ingestion/debezium/acceptance-report.md pipelines/ingestion/debezium/README.md README.md simulator/README.md
git commit -m "docs: báo cáo nghiệm thu CDC trên nguồn simulator"
```
