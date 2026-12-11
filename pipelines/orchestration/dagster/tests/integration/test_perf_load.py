"""Load measurement of the performance marts (plan 2026-12-10-perf-analytics, Task 9).

Opt-in: ``TOHAKU_PERF_LOAD_SCALE=<k>`` loads ``k x 3,000`` attempts per day over one year straight into
``events.payment_attempt`` and ``events.payment_intent`` with Trino SQL, each with
``TOHAKU_PERF_VERSIONS`` CDC versions (default 5: started, authorizing, ... , final; the real ratio is
measured from ``event_counts.csv`` of a simulator world), spread over three Iceberg snapshots per day.
Then it times, one dbt run each: the first load of ``attempt_current`` / ``intent_current``; a +1 day
load that also updates 10 % of the previous day's keys and 1 % of the older keys; the two facts; and
reads the six KPI views. Each step prints ``PERF_LOAD`` with seconds, the peak memory of its largest
query and the rows read by its queries (``physicalInputPositions``); the results are recorded in the
spec, section 7. The rows are synthetic: going through CDC at this size is too slow locally and the
marts only read the lake tables.
"""

from __future__ import annotations

import json
import os
import time
import urllib.request
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from support.lake import LakeFixture
from support.runid import new_run_id
from test_dbt_perf import PerfWorld, _profile
from test_dbt_perf_current import create_events_table
from test_dbt_recon import SETTINGS, _dbt
from test_fee_load import _peak_mb

from tohaku_lake import trino
from tohaku_lake.landing.store import ensure_tables, rest_catalog
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

_BASE_PER_DAY = 3000  # docs/05: about 3,000 orders per day before seasonality
_DAYS = 365  # default span of the loaded history (TOHAKU_PERF_LOAD_DAYS shortens it)
_START = date(2025, 10, 1)
_AS_OF = "2026-09-30"  # last day of the loaded year
# One INSERT per day: like the real events table, whose files each hold one dbt load, so a data
# file covers a narrow range of raw_committed_at and Iceberg can skip the others.
_DAYS_PER_INSERT = 1
_STATUSES = ("started", "authorizing", "pending", "authorizing")  # versions before the final one
_FINAL = (
    "'charged', 'charged', 'charged', 'charged', 'charged', 'charged', 'failure', "
    "'authentication_failed', 'authentication_pending', 'router_declined'"
)


def _scale() -> int:
    raw = os.environ.get("TOHAKU_PERF_LOAD_SCALE", "").strip()
    if not raw:
        pytest.skip("TOHAKU_PERF_LOAD_SCALE not set")
    return int(raw)


def _days() -> int:
    return int(os.environ.get("TOHAKU_PERF_LOAD_DAYS", str(_DAYS)))


def _versions() -> int:
    return max(2, int(os.environ.get("TOHAKU_PERF_VERSIONS", "5")))


def _rows(per_day: int, first: int, last: int, versions: int) -> str:
    """Inline view of (id, n, d, k, lsn, ts) for the days first..last, versions 1..versions."""
    outer = (per_day - 1) // 10000
    return f"""
      SELECT CAST(d AS varchar) || '_' || CAST(n AS varchar) AS id, n, d, k,
             (CAST(d AS bigint) * 1000000 + n) * 10 + k AS lsn,
             CAST(TIMESTAMP '{_START.isoformat()} 00:00:00' AS timestamp(6))
               + d * INTERVAL '1' DAY + (n % 86400) * INTERVAL '1' SECOND AS ts
      FROM UNNEST(sequence({first}, {last})) AS t(d)
      CROSS JOIN UNNEST(sequence(0, {outer})) AS o(i)
      CROSS JOIN UNNEST(sequence(1, 10000)) AS u(j)
      CROSS JOIN UNNEST(ARRAY[i * 10000 + j]) AS v(n)
      CROSS JOIN UNNEST(sequence(1, {versions})) AS w(k)
      WHERE n <= {per_day}"""


_EVENT_TAIL = (
    "'u', false, lsn, ts, 1, 'true', lsn, "
    "CAST(ts + k * INTERVAL '1' SECOND AS timestamp(6) with time zone), "
    "d * 10 + k, CAST(ts + k * INTERVAL '1' SECOND AS timestamp(6) with time zone), "
    "CAST(ts AS timestamp(6) with time zone)"
)
_EVENT_COLUMNS = (
    "op, is_deleted, source_lsn, source_ts, source_txid, source_snapshot, kafka_offset, kafka_ts, "
    "raw_snapshot_id, raw_committed_at, events_loaded_at"
)


def _insert_attempts(lake: LakeFixture, per_day: int, first: int, last: int, versions: int) -> None:
    final = f"element_at(ARRAY[{_FINAL}], 1 + CAST(n % 10 AS integer))"
    middle = "element_at(ARRAY['" + "', '".join(_STATUSES) + "'], 1 + CAST((k - 1) % 4 AS integer))"
    trino.execute(
        f"""
        INSERT INTO iceberg.{lake.namespaces[1]}.payment_attempt (
          payment_id, merchant_id, attempt_id, status, amount, currency, connector,
          merchant_connector_id, created_at, modified_at, authentication_type, retry_type,
          payment_method, card_network, error_code, unified_code, {_EVENT_COLUMNS})
        SELECT 'pay_' || id, 'm_' || CAST(n % 50 AS varchar), 'a_' || id,
          CASE WHEN k = {versions} THEN {final} ELSE {middle} END,
          10000 + (n * 7919) % 4990000, 'VND',
          element_at(ARRAY['ibis', 'heron', 'kestrel'], 1 + CAST(n % 3 AS integer)),
          'mca_1', ts, ts + k * INTERVAL '1' SECOND,
          CASE WHEN n % 3 = 0 THEN 'three_ds' ELSE 'no_three_ds' END,
          CASE WHEN n % 7 = 0 THEN 'auto_retry' END, 'card',
          element_at(ARRAY['Visa', 'Mastercard', 'Napas', 'JCB'], 1 + CAST(n % 4 AS integer)),
          CASE WHEN n % 10 = 6 THEN element_at(ARRAY['05', '51', '91', '77'], 1 + CAST(n % 4 AS integer)) END,
          CASE WHEN n % 10 = 6 THEN 'UE_3000' END,
          {_EVENT_TAIL}
        FROM ({_rows(per_day, first, last, versions)})
        """,
        SETTINGS.trino_url,
    )


def _insert_intents(lake: LakeFixture, per_day: int, first: int, last: int, versions: int) -> None:
    trino.execute(
        f"""
        INSERT INTO iceberg.{lake.namespaces[1]}.payment_intent (
          payment_id, merchant_id, status, amount, currency, created_at, modified_at,
          attempt_count, session_expiry, {_EVENT_COLUMNS})
        SELECT 'pay_' || id, 'm_' || CAST(n % 50 AS varchar),
          CASE WHEN k = {versions} THEN 'succeeded' ELSE 'processing' END,
          10000 + (n * 7919) % 4990000, 'VND', ts, ts + k * INTERVAL '1' SECOND, 1,
          ts + INTERVAL '15' MINUTE, {_EVENT_TAIL}
        FROM ({_rows(per_day, first, last, versions)})
        """,
        SETTINGS.trino_url,
    )


def _update_old_keys(lake: LakeFixture, day: int) -> None:
    """A newer, final version for 10 % of the attempts of day ``day`` and 1 % of those of day 30.

    The new commit is stamped after the last day loaded (day ``day + 1``, 01:00), like a real late
    update: the incremental watermark is a commit time, so an old stamp would never be read."""
    start = f"TIMESTAMP '{_START.isoformat()} 00:00:00'"
    stamp = f"CAST({start} + {day + 1} * INTERVAL '1' DAY + INTERVAL '1' HOUR AS timestamp(6) with time zone)"
    for target_day, modulus in ((day, 10), (min(30, day), 100)):
        pred = (
            f"created_at >= {start} + {target_day} * INTERVAL '1' DAY "
            f"AND created_at < {start} + {target_day + 1} * INTERVAL '1' DAY"
        )
        trino.execute(
            f"""
            INSERT INTO iceberg.{lake.namespaces[1]}.payment_attempt (
              payment_id, merchant_id, attempt_id, status, amount, currency, connector,
              merchant_connector_id, created_at, modified_at, authentication_type, retry_type,
              payment_method, card_network, {_EVENT_COLUMNS})
            SELECT payment_id, merchant_id, attempt_id, 'charged', amount, currency, connector,
              merchant_connector_id, created_at, created_at + INTERVAL '1' HOUR,
              authentication_type, retry_type, 'card', card_network,
              'u', false, max(source_lsn) + 1, min(created_at), 1, 'true', max(source_lsn) + 1,
              {stamp}, {day + 1}, {stamp}, {stamp}
            FROM iceberg.{lake.namespaces[1]}.payment_attempt
            WHERE {pred} AND status <> 'charged'
            GROUP BY payment_id, merchant_id, attempt_id, amount, currency, connector,
              merchant_connector_id, created_at, authentication_type, retry_type, card_network
            HAVING CAST(regexp_extract(attempt_id, '_(\\d+)$', 1) AS bigint) % {modulus} = 0
            """,
            SETTINGS.trino_url,
        )


def _query_stats(since: datetime) -> tuple[float, int]:
    """(peak memory MB of the largest query, rows read by all queries) since ``since``."""
    ids = trino.query(
        "SELECT query_id FROM system.runtime.queries "
        f"WHERE created >= from_iso8601_timestamp('{since.isoformat()}') "
        "AND query NOT LIKE '%system.runtime.queries%'",
        SETTINGS.trino_url,
    )
    peak, rows = 0.0, 0
    for (qid,) in ids:
        peak = max(peak, _peak_mb(qid))
        with urllib.request.urlopen(
            urllib.request.Request(
                f"{SETTINGS.trino_url}/v1/query/{qid}", headers={"X-Trino-User": "tohaku"}
            ),
            timeout=30,
        ) as resp:
            rows += int(json.load(resp)["queryStats"].get("physicalInputPositions", 0))
    return peak, rows


def _timed(name: str, fn) -> tuple[float, float, int]:
    started = datetime.now(UTC)
    t0 = time.monotonic()
    fn()
    seconds = time.monotonic() - t0
    peak, rows = _query_stats(started)
    print(f"PERF_LOAD step={name} seconds={seconds:.1f} peak_query_mb={peak:.0f} rows_read={rows}")
    return seconds, peak, rows


def test_perf_marts_load(tmp_path: Path) -> None:
    scale, versions, days = _scale(), _versions(), _days()
    per_day = _BASE_PER_DAY * scale
    lake = LakeFixture(new_run_id())
    lake.create_namespaces()
    try:
        catalog = rest_catalog(settings=SETTINGS)
        ensure_tables(catalog, lake.raw_namespace)
        for table in ("payment_attempt", "payment_intent", "merchant_connector_account"):
            create_events_table(lake, table)
        world = PerfWorld(lake, catalog, tmp_path / "landing", tmp_path / "dbt_target")
        world.profiles(*[_profile(f"m_{i}", False, "2025-09-30") for i in range(50)])
        world.connector_account()
        t0 = time.monotonic()
        for first in range(0, days, _DAYS_PER_INSERT):
            last = min(first + _DAYS_PER_INSERT, days) - 1
            _insert_attempts(lake, per_day, first, last, versions)
            _insert_intents(lake, per_day, first, last, versions)
        total = per_day * days
        print(
            f"PERF_LOAD scale={scale} days={days} versions={versions} attempts={total} "
            f"event_rows={total * versions} insert_seconds={time.monotonic() - t0:.1f}"
        )
        _dbt(
            lake,
            world.target,
            "run",
            "--select",
            "merchant_profile",
            "fx_rate",
            "stg_merchant_connector_account",
            variables={"as_of": _AS_OF},
        )

        sel = ("attempt_current", "intent_current")
        first_run = _timed(
            "current_first",
            lambda: _dbt(lake, world.target, "run", "--select", *sel, variables={"as_of": _AS_OF}),
        )
        _insert_attempts(lake, per_day, days, days, versions)
        _insert_intents(lake, per_day, days, days, versions)
        _update_old_keys(lake, days - 1)
        plus_one = _timed(
            "current_plus_one_day",
            lambda: _dbt(lake, world.target, "run", "--select", *sel, variables={"as_of": _AS_OF}),
        )
        _timed(
            "fct_payment_attempt",
            lambda: _dbt(
                lake,
                world.target,
                "build",
                "--select",
                "perf_error_group",
                "fct_payment_attempt",
                "dim_merchant",
                "dim_connector",
                variables={"as_of": _AS_OF},
            ),
        )
        _timed(
            "fct_payment_order",
            lambda: _dbt(
                lake,
                world.target,
                "build",
                "--select",
                "fct_payment_order",
                variables={"as_of": _AS_OF},
            ),
        )

        _dbt(
            lake,
            world.target,
            "run",
            "--select",
            *[f"kpi_perf_0{n}" for n in range(1, 7)],
            variables={"as_of": _AS_OF},
        )

        def _views() -> None:
            for n in range(1, 7):
                trino.query(
                    f"SELECT count(*), sum(denominator) FROM {qualified('marts', f'kpi_perf_0{n}', lake.prefix)}",
                    SETTINGS.trino_url,
                )

        _timed("kpi_views", _views)

        current = trino.query(
            f"SELECT count(*) FROM {qualified('core', 'attempt_current', lake.prefix)}",
            SETTINGS.trino_url,
        )[0][0]
        assert current == total + per_day  # one current row per attempt, the new day included
        # What the current-state tables buy: no window over the whole history. The +1 day run reads the
        # narrow current table a few times (watermark, key match, merge target) plus the new events, so
        # its rows track the number of keys, not of CDC versions, and its memory stays flat.
        assert plus_one[1] <= first_run[1] * 0.25 + 64, (
            f"the +1 day run peaked at {plus_one[1]:.0f} MB, first load {first_run[1]:.0f} MB"
        )
        assert plus_one[2] <= first_run[2], (
            f"the +1 day run read {plus_one[2]} rows, more than the first load ({first_run[2]})"
        )
    finally:
        lake.drop_namespaces()
