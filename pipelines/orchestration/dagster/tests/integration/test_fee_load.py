"""Load measurement for the full-recompute fee marts (plan 2026-12-08-fee-margin, task 0.3).

Opt-in: ``TOHAKU_FEE_LOAD_SCALE=<k>`` loads ``k x 3,000`` charged attempts per day (``docs/05``
simulator scale) over one year straight into ``events.payment_attempt`` with Trino SQL, then
times ``tag:recon`` and ``tag:fee`` and reads each query's peak memory from the Trino REST API.
The rows are synthetic (spread over connectors, networks and merchants); going through CDC at
this size is too slow locally, and the marts only read the lake tables. Prints one
``FEE_LOAD`` line per step; the results are recorded in the spec, section 7.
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
from test_dbt_recon import (  # noqa: F401  (recon_env is a pytest fixture)
    SETTINGS,
    _dbt,
    _default_calendar_csv,
    _default_connector_cost_csv,
    _write_file,
    recon_env,
)

from tohaku_lake import trino
from tohaku_lake.landing.ingest import ingest_file
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

_BASE_PER_DAY = 3000  # docs/05: about 3,000 orders per day before seasonality
_DAYS = 365
_START = date(2025, 10, 1)  # the test tariff starts here
_AS_OF = "2026-10-15"
_DAYS_PER_INSERT = 30


def _scale() -> int:
    raw = os.environ.get("TOHAKU_FEE_LOAD_SCALE", "").strip()
    if not raw:
        pytest.skip("TOHAKU_FEE_LOAD_SCALE not set")
    return int(raw)


def _insert_attempts(lake: LakeFixture, per_day: int) -> None:
    events_ns = lake.namespaces[1]
    # n = i * 10000 + j covers per_day > 10000 (a Trino sequence holds at most 10000 entries).
    outer = (per_day - 1) // 10000
    for first in range(0, _DAYS, _DAYS_PER_INSERT):
        last = min(first + _DAYS_PER_INSERT, _DAYS) - 1
        trino.execute(
            f"""
            INSERT INTO iceberg.{events_ns}.payment_attempt (
              payment_id, merchant_id, attempt_id, status, amount, currency, connector,
              connector_transaction_id, modified_at, created_at, card_network, op, is_deleted,
              source_lsn, source_ts, source_txid, source_snapshot, kafka_offset, kafka_ts,
              raw_snapshot_id, raw_committed_at, events_loaded_at)
            SELECT
              'pay_' || id, 'm_' || CAST(n % 50 AS varchar), 'a_' || id, 'charged',
              10000 + (n * 7919) % 4990000, 'VND',
              element_at(ARRAY['ibis', 'heron', 'kestrel'], 1 + CAST(n % 3 AS integer)),
              'tx_' || id, ts, ts,
              element_at(ARRAY['Visa', 'Mastercard', 'Napas', 'JCB'], 1 + CAST(n % 4 AS integer)),
              'r', false, lsn, ts, 1, 'true', lsn,
              CAST(ts AS timestamp(6) with time zone), 1,
              CAST(ts AS timestamp(6) with time zone), CAST(ts AS timestamp(6) with time zone)
            FROM (
              SELECT
                CAST(d AS varchar) || '_' || CAST(n AS varchar) AS id, n,
                CAST(d AS bigint) * 10000000 + n AS lsn,
                CAST(TIMESTAMP '{_START.isoformat()} 00:00:00' AS timestamp(6))
                  + d * INTERVAL '1' DAY + (n % 86400) * INTERVAL '1' SECOND AS ts
              FROM UNNEST(sequence({first}, {last})) AS t(d)
              CROSS JOIN UNNEST(sequence(0, {outer})) AS o(i)
              CROSS JOIN UNNEST(sequence(1, 10000)) AS u(j)
              CROSS JOIN UNNEST(ARRAY[i * 10000 + j]) AS v(n)
              WHERE n <= {per_day}
            )
            """,
            SETTINGS.trino_url,
        )


def _seed_refs(catalog, lake: LakeFixture, root: Path) -> None:
    at = datetime(2025, 9, 1, tzinfo=UTC)
    for kind, data in (
        ("connector_cost", _default_connector_cost_csv()),
        ("business_calendar", _default_calendar_csv(_START, date(2026, 12, 31))),
    ):
        path = _write_file(root / "reference" / kind / f"{kind}_20250901.csv", data, at)
        assert ingest_file(catalog, lake.raw_namespace, root, path, at).status == "loaded"


def _peak_mb(query_id: str) -> float:
    with urllib.request.urlopen(
        urllib.request.Request(
            f"{SETTINGS.trino_url}/v1/query/{query_id}", headers={"X-Trino-User": "tohaku"}
        ),
        timeout=30,
    ) as resp:
        stats = json.load(resp)["queryStats"]
    raw = stats["peakUserMemoryReservation"]  # e.g. "512.3MB"
    units = {"B": 1 / 2**20, "kB": 1 / 2**10, "MB": 1, "GB": 2**10}
    for unit in sorted(units, key=len, reverse=True):
        if raw.endswith(unit):
            return float(raw[: -len(unit)]) * units[unit]
    raise AssertionError(f"unknown memory unit in {raw!r}")


def _step(lake, target, name: str, *args: str, variables: dict) -> None:
    started = datetime.now(UTC)
    t0 = time.monotonic()
    _dbt(lake, target, *args, variables=variables)
    seconds = time.monotonic() - t0
    queries = trino.query(
        "SELECT query_id FROM system.runtime.queries "
        f"WHERE created >= from_iso8601_timestamp('{started.isoformat()}') "
        "AND query NOT LIKE '%system.runtime.queries%'",
        SETTINGS.trino_url,
    )
    peak = max((_peak_mb(q[0]) for q in queries), default=0.0)
    print(f"FEE_LOAD step={name} seconds={seconds:.1f} peak_query_mb={peak:.0f}")


def test_fee_marts_load(recon_env) -> None:  # noqa: F811
    scale = _scale()
    lake, catalog, root, target = recon_env
    per_day = _BASE_PER_DAY * scale
    _seed_refs(catalog, lake, root)
    t0 = time.monotonic()
    _insert_attempts(lake, per_day)
    rows = per_day * _DAYS
    print(f"FEE_LOAD scale={scale} attempts={rows} insert_seconds={time.monotonic() - t0:.1f}")

    variables = {"as_of": _AS_OF, "ci_guards": False}
    _step(lake, target, "recon_dbt", "run", "--select", "tag:recon", variables=variables)
    _dbt(lake, target, "run", "--select", "merchant_profile", variables=variables)
    _step(lake, target, "fee_dbt", "run", "--select", "tag:fee", variables=variables)
    _step(lake, target, "fee_dbt_again", "run", "--select", "tag:fee", variables=variables)

    count = trino.query(
        f"SELECT count(*) FROM {qualified('marts', 'fee_cost', lake.prefix)}", SETTINGS.trino_url
    )[0][0]
    assert count == rows
