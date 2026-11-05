"""Partition -> dbt window and the 10-minute schedule's partitions: pure functions."""

from datetime import UTC, datetime

from tohaku_lake.assets_dbt import DAILY, dbt_vars, schedule_partition_keys


def test_window_is_the_received_at_day_in_utc():
    start = datetime(2026, 11, 5, tzinfo=UTC)
    end = datetime(2026, 11, 6, tzinfo=UTC)
    assert dbt_vars("bronze", start, end) == {
        "schema": "bronze",
        "received_window_start": "2026-11-05 00:00:00 UTC",
        "received_window_end": "2026-11-06 00:00:00 UTC",
    }


def test_partitions_start_in_2026_and_include_today():
    assert DAILY.start.date().isoformat() == "2026-01-01"
    now = datetime.now(UTC)
    assert now.strftime("%Y-%m-%d") in DAILY.get_partition_keys(current_time=now)


def test_schedule_runs_today_only_after_the_first_hour():
    assert schedule_partition_keys(datetime(2026, 11, 6, 9, 10, tzinfo=UTC)) == ("2026-11-06",)


def test_schedule_also_covers_yesterday_in_the_first_hour():
    # Rows the sink commits just after midnight may still carry yesterday's received_at.
    assert schedule_partition_keys(datetime(2026, 11, 6, 0, 40, tzinfo=UTC)) == (
        "2026-11-05",
        "2026-11-06",
    )
