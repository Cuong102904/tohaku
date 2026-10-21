"""Simulated time helpers.

Business rules use Vietnam time (docs/05 §2); the OLTP stores naive UTC timestamps (docs/04 §5.0).
"""
from __future__ import annotations

from collections.abc import Iterator
from datetime import date, datetime, timedelta, timezone

VN_TZ = timezone(timedelta(hours=7), name="Asia/Ho_Chi_Minh")


def vn_datetime(d: date, hour: int = 0) -> datetime:
    return datetime(d.year, d.month, d.day, hour, tzinfo=VN_TZ)


def to_db_timestamp(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        raise ValueError("business times must be timezone-aware")
    return dt.astimezone(timezone.utc).replace(tzinfo=None)


def hour_index(window_start: date, hour_start: datetime) -> int:
    return int((hour_start - vn_datetime(window_start)).total_seconds() // 3600)


def days(start: date, end_exclusive: date) -> Iterator[date]:
    d = start
    while d < end_exclusive:
        yield d
        d += timedelta(days=1)
