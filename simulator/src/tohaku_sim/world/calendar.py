"""Vietnam business calendar and public holidays (2025-10-01 to 2027-12-31).

Holiday dates are manually entered following Vietnam Labor Code statutory holidays
and the 2026–2027 Lunar New Year schedules (`tet_day` in config/default.yaml).
Tagged as simulated per docs/05-fake-data-rules.md (OQ-05-02).
"""
from __future__ import annotations

from datetime import date, timedelta

# Official statutory holidays in Vietnam within [2025-10-01, 2027-12-31] (simulated schedule).
HOLIDAYS: dict[date, str] = {
    date(2026, 1, 1): "New Year's Day",
    date(2026, 2, 16): "Tet Holiday (Eve)",
    date(2026, 2, 17): "Tet Holiday (Day 1)",
    date(2026, 2, 18): "Tet Holiday (Day 2)",
    date(2026, 2, 19): "Tet Holiday (Day 3)",
    date(2026, 2, 20): "Tet Holiday (Day 4)",
    date(2026, 4, 26): "Hung Kings' Commemoration Day",
    date(2026, 4, 27): "Hung Kings' Commemoration Day (Observed)",
    date(2026, 4, 30): "Reunification Day",
    date(2026, 5, 1): "International Workers' Day",
    date(2026, 9, 2): "National Day",
    date(2026, 9, 3): "National Day (Adjacent Holiday)",
    date(2027, 1, 1): "New Year's Day",
    date(2027, 2, 5): "Tet Holiday (Eve)",
    date(2027, 2, 6): "Tet Holiday (Day 1)",
    date(2027, 2, 7): "Tet Holiday (Day 2)",
    date(2027, 2, 8): "Tet Holiday (Day 3)",
    date(2027, 2, 9): "Tet Holiday (Day 4)",
    date(2027, 4, 16): "Hung Kings' Commemoration Day",
    date(2027, 4, 30): "Reunification Day",
    date(2027, 5, 1): "International Workers' Day",
    date(2027, 9, 2): "National Day",
    date(2027, 9, 3): "National Day (Adjacent Holiday)",
}


def is_business_day(d: date) -> bool:
    """Return True if `d` is Monday-Friday and not a Vietnam public holiday."""
    return d.weekday() < 5 and d not in HOLIDAYS


def add_business_days(d: date, n: int) -> date:
    """Advance `d` by `n` business days, rolling non-business start dates forward first."""
    if n < 0:
        raise ValueError(f"n must be >= 0, got {n}")
    current = d
    while not is_business_day(current):
        current += timedelta(days=1)
    for _ in range(n):
        current += timedelta(days=1)
        while not is_business_day(current):
            current += timedelta(days=1)
    return current
