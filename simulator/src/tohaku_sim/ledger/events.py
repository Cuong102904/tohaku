"""One business change = one event = one SQL statement (docs/05 §13.1)."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal


@dataclass(frozen=True, slots=True)
class Event:
    at: datetime                       # business time, timezone-aware
    op: Literal["insert", "update"]
    table: str                         # payment_intent | payment_attempt
    key: dict[str, str]                # primary-key columns
    values: dict[str, object]          # insert: other columns; update: columns to set
