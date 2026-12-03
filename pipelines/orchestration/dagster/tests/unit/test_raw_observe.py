"""Observation of raw: a data version per table that changes only with new data (spec 2026-11-12
section 4.4b)."""

from dagster import AssetKey

from tohaku_lake.raw_observe import newest_data_snapshot_sql, raw_observe_schedule, raw_sources
from tohaku_lake.sources import SOURCE_TABLES


def test_newest_data_snapshot_sql():
    assert newest_data_snapshot_sql("payment_intent", "test_x_") == (
        'SELECT snapshot_id FROM iceberg.test_x_raw."payment_intent$snapshots" '
        "WHERE operation <> 'replace' ORDER BY committed_at DESC LIMIT 1"
    )


def test_one_observable_source_per_table():
    keys = {source.key for source in raw_sources}
    assert keys == {AssetKey(["raw", t]) for t in SOURCE_TABLES}
    assert all(source.is_observable for source in raw_sources)


def test_observe_every_minute():
    assert raw_observe_schedule.cron_schedule == "* * * * *"
    assert raw_observe_schedule.execution_timezone == "UTC"
