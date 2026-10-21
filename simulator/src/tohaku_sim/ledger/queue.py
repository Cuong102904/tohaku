"""Priority queue of events ordered by business time, then by push order."""
from __future__ import annotations

import heapq
from collections.abc import Iterator
from datetime import datetime

from tohaku_sim.ledger.events import Event


class EventQueue:
    def __init__(self) -> None:
        self._heap: list[tuple[datetime, int, Event]] = []
        self._seq = 0

    def push(self, event: Event) -> None:
        heapq.heappush(self._heap, (event.at, self._seq, event))
        self._seq += 1

    def pop_until(self, t: datetime) -> Iterator[Event]:
        while self._heap and self._heap[0][0] <= t:
            yield heapq.heappop(self._heap)[2]

    def pop_before(self, t: datetime) -> Iterator[Event]:
        while self._heap and self._heap[0][0] < t:
            yield heapq.heappop(self._heap)[2]

    def __len__(self) -> int:
        return len(self._heap)
