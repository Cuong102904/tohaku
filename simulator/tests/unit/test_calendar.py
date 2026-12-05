from datetime import date

import pytest

from tohaku_sim.world.calendar import HOLIDAYS, add_business_days, is_business_day


def test_holidays_cover_simulation_window_and_expected_dates():
    assert all(date(2025, 10, 1) <= d <= date(2027, 12, 31) for d in HOLIDAYS)
    assert date(2026, 1, 1) in HOLIDAYS
    assert date(2026, 2, 17) in HOLIDAYS
    assert date(2026, 4, 30) in HOLIDAYS
    assert date(2026, 5, 1) in HOLIDAYS
    assert date(2026, 9, 2) in HOLIDAYS


def test_is_business_day_distinguishes_weekdays_weekends_and_holidays():
    assert is_business_day(date(2025, 10, 3)) is True   # Friday
    assert is_business_day(date(2025, 10, 4)) is False  # Saturday
    assert is_business_day(date(2025, 10, 5)) is False  # Sunday
    assert is_business_day(date(2026, 4, 30)) is False  # Reunification Day
    assert is_business_day(date(2026, 5, 1)) is False   # International Workers' Day


def test_add_business_days_skips_weekend_and_holiday():
    assert add_business_days(date(2025, 10, 3), 3) == date(2025, 10, 8)    # Fri -> Wed
    assert add_business_days(date(2026, 4, 29), 3) == date(2026, 5, 6)    # 30/4, 1/5 holidays


def test_add_business_days_skips_tet_break():
    # Friday before Tet week (2026-02-13) + 3 business days skips Sat/Sun + Mon..Fri Tet + Sat/Sun -> Wed 2026-02-25
    assert add_business_days(date(2026, 2, 13), 3) == date(2026, 2, 25)


def test_weekend_start_rolls_forward_first():
    assert add_business_days(date(2025, 10, 4), 0) == date(2025, 10, 6)
    assert add_business_days(date(2026, 4, 30), 0) == date(2026, 5, 4)


def test_add_business_days_rejects_negative_n():
    with pytest.raises(ValueError, match=">= 0"):
        add_business_days(date(2025, 10, 1), -1)
