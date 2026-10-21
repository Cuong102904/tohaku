"""Drive a backfill: arrivals -> order plans -> ledger -> sink, in simulated-time order."""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Protocol

from tohaku_sim.behavior.arrivals import Arrival, sample_hour
from tohaku_sim.behavior.lifecycle import OrderPlan, simulate_order
from tohaku_sim.behavior.paths import classify
from tohaku_sim.behavior.seasonality import normalized_hour_factors
from tohaku_sim.clock import days, vn_datetime
from tohaku_sim.config import SimConfig
from tohaku_sim.ledger.events import Event
from tohaku_sim.ledger.queue import EventQueue
from tohaku_sim.rng import Domain, rng_for
from tohaku_sim.world.cards import CardWorld, build_card_world
from tohaku_sim.world.merchants import Merchant, build_merchants


class Sink(Protocol):
    def write(self, event: Event) -> None: ...
    def flush(self) -> None: ...


@dataclass(frozen=True)
class World:
    merchants: list[Merchant]
    card_world: CardWorld
    hour_factors: list[float]


def build_world(cfg: SimConfig, seed: int) -> World:
    return World(
        merchants=build_merchants(cfg, seed),
        card_world=build_card_world(seed),
        hour_factors=normalized_hour_factors(cfg.seasonality.hour_factors),
    )


@dataclass
class RunStats:
    expected_orders: float = 0.0
    orders: int = 0
    approve_p_sum: dict[str, float] = field(default_factory=dict)
    approve_n: dict[str, int] = field(default_factory=dict)
    paths: dict[str, int] = field(default_factory=dict)
    demo: dict[str, dict[str, str]] = field(default_factory=dict)   # path -> first order of that path

    def add(self, plan: OrderPlan, arrival: Arrival) -> str:
        self.orders += 1
        for d in plan.draws:
            self.approve_p_sum[d.connector] = self.approve_p_sum.get(d.connector, 0.0) + d.p
            self.approve_n[d.connector] = self.approve_n.get(d.connector, 0) + 1
        path = classify(plan)
        self.paths[path] = self.paths.get(path, 0) + 1
        if path not in self.demo:
            self.demo[path] = {
                "payment_id": plan.payment_id,
                "created_at": arrival.created_at.isoformat(),
                "merchant_id": arrival.merchant.merchant_id,
            }
        return path

    def expected_approve_rate(self) -> dict[str, float]:
        return {c: self.approve_p_sum[c] / n for c, n in self.approve_n.items()}

    def to_dict(self) -> dict:
        return {
            "orders": self.orders,
            "expected_orders": self.expected_orders,
            "expected_approve_rate": self.expected_approve_rate(),
            "approve_draws": dict(self.approve_n),
            "paths": dict(self.paths),
            "demo_orders": dict(self.demo),
        }


def run_backfill(
    cfg: SimConfig,
    seed: int,
    start: date,
    end_exclusive: date,
    sink: Sink,
    on_day_done: Callable[[date], None] | None = None,
    on_order: Callable[[Arrival, OrderPlan, str], None] | None = None,
    write_from: datetime | None = None,
    on_event: Callable[[Event], None] | None = None,
) -> RunStats:
    """Every simulated hour ends with sink.flush(), so each hour is one commit.

    Events before ``write_from`` are generated but not written (resume after an
    earlier run); ``on_event`` still sees every event inside the window.
    """
    if not (cfg.window_start <= start < end_exclusive <= cfg.window_end_exclusive):
        raise ValueError(
            f"run window {start}..{end_exclusive} must be non-empty and inside "
            f"{cfg.window_start}..{cfg.window_end_exclusive}"
        )
    world = build_world(cfg, seed)
    queue = EventQueue()
    stats = RunStats()

    def emit(event: Event) -> None:
        if on_event is not None:
            on_event(event)
        if write_from is None or event.at >= write_from:
            sink.write(event)

    for d in days(start, end_exclusive):
        for h in range(24):
            hour_start = vn_datetime(d, h)
            arrivals, expected = sample_hour(cfg, world.merchants, world.hour_factors, seed, hour_start)
            stats.expected_orders += expected
            for arrival in arrivals:
                for event in queue.pop_until(arrival.created_at):
                    emit(event)
                rng = rng_for(seed, Domain.ORDER, arrival.hour_index, arrival.k)
                plan = simulate_order(cfg, world.card_world, arrival, rng)
                path = stats.add(plan, arrival)
                if on_order is not None:
                    on_order(arrival, plan, path)
                for event in plan.events:
                    queue.push(event)
            # Later arrivals start at or after hour_end, so this keeps the event order unchanged.
            for event in queue.pop_before(hour_start + timedelta(hours=1)):
                emit(event)
            sink.flush()
        if on_day_done is not None:
            on_day_done(d)
    # Events after the window end stay in the queue: a later run with write_from writes them.
    return stats
