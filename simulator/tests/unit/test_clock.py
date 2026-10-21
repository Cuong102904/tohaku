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
