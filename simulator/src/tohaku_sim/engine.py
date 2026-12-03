"""Drive a backfill: arrivals -> order plans -> ledger -> sink, in simulated-time order."""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Protocol

from tohaku_sim.behavior.arrivals import Arrival, sample_hour, sample_sandbox_hour, sample_test_hour
from tohaku_sim.behavior.lifecycle import OrderPlan, simulate_order
from tohaku_sim.behavior.paths import classify
from tohaku_sim.behavior.seasonality import normalized_hour_factors
from tohaku_sim.clock import days, vn_datetime
from tohaku_sim.config import SimConfig
from tohaku_sim.ledger.events import Event
from tohaku_sim.ledger.queue import EventQueue
from tohaku_sim.rng import Domain, rng_for
from tohaku_sim.world.blocklist import BlockedEntry, build_initial_blocklist, initial_blocked_keys
from tohaku_sim.world.cards import CardWorld, build_card_world
from tohaku_sim.world.customers import CustomerBook
from tohaku_sim.world.merchants import (
    Merchant,
    SandboxAccount,
    build_merchants,
    build_sandbox_accounts,
    build_test_merchants,
)

_ORDER_TEST_STREAM = 1
_ORDER_SANDBOX_STREAM = 2


class Sink(Protocol):
    def write(self, event: Event) -> None: ...
    def flush(self): ...


@dataclass(frozen=True)
class World:
    merchants: list[Merchant]
    card_world: CardWorld
    hour_factors: list[float]
    test_merchants: list[Merchant] = field(default_factory=list)
    sandbox_accounts: list[SandboxAccount] = field(default_factory=list)
    initial_blocklist: list[BlockedEntry] = field(default_factory=list)


def build_world(cfg: SimConfig, seed: int) -> World:
    merchants = build_merchants(cfg, seed)
    card_world = build_card_world(seed)
    return World(
        merchants=merchants,
        card_world=card_world,
        hour_factors=normalized_hour_factors(cfg.seasonality.hour_factors),
        test_merchants=build_test_merchants(cfg, seed),
        sandbox_accounts=build_sandbox_accounts(cfg, merchants),
        initial_blocklist=build_initial_blocklist(cfg, seed, merchants, card_world),
    )


@dataclass
class RunStats:
    expected_orders: float = 0.0
    orders: int = 0
    captures: int = 0
    refunds: int = 0
    disputes: int = 0
    double_charges: int = 0
    blocklist_added: int = 0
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
            "captures": self.captures,
            "refunds": self.refunds,
            "disputes": self.disputes,
            "double_charges": self.double_charges,
            "blocklist_added": self.blocklist_added,
            "expected_approve_rate": self.expected_approve_rate(),
            "approve_draws": dict(self.approve_n),
            "paths": dict(self.paths),
            "demo_orders": dict(self.demo),
        }


class _NoopSink:
    def write(self, event: Event) -> None:
        pass

    def flush(self) -> None:
        pass


def replay_order(
    cfg: SimConfig,
    world: World,
    seed: int,
    run_from: date,
    hour_index: int,
    k: int,
    notes: list[tuple[datetime, str]] | None = None,
) -> tuple[Arrival, OrderPlan]:
    """Re-run stateful simulation from ``run_from`` until order ``(hour_index, k)``."""
    target_day = (vn_datetime(cfg.window_start) + timedelta(hours=hour_index)).date()
    _, match = _drive_simulation(
        cfg,
        seed,
        run_from,
        target_day + timedelta(days=1),
        _NoopSink(),
        world=world,
        target=(hour_index, k),
        target_notes=notes,
    )
    if match is None:
        raise LookupError(f"order ({hour_index}, {k}) not reached in window starting {run_from}")
    return match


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
    stats, _ = _drive_simulation(
        cfg,
        seed,
        start,
        end_exclusive,
        sink,
        on_day_done=on_day_done,
        on_order=on_order,
        write_from=write_from,
        on_event=on_event,
    )
    return stats


def _drive_simulation(
    cfg: SimConfig,
    seed: int,
    start: date,
    end_exclusive: date,
    sink: Sink,
    *,
    world: World | None = None,
    on_day_done: Callable[[date], None] | None = None,
    on_order: Callable[[Arrival, OrderPlan, str], None] | None = None,
    write_from: datetime | None = None,
    on_event: Callable[[Event], None] | None = None,
    target: tuple[int, int] | None = None,
    target_notes: list[tuple[datetime, str]] | None = None,
) -> tuple[RunStats, tuple[Arrival, OrderPlan] | None]:
    if not (cfg.window_start <= start < end_exclusive <= cfg.window_end_exclusive):
        raise ValueError(
            f"run window {start}..{end_exclusive} must be non-empty and inside "
            f"{cfg.window_start}..{cfg.window_end_exclusive}"
        )
    if world is None:
        world = build_world(cfg, seed)
    queue = EventQueue()
    stats = RunStats()
    customer_book = CustomerBook()
    blocked_keys = initial_blocked_keys(world.initial_blocklist)
    known_or_scheduled = set(blocked_keys)
    double_charge_pids: set[str] = set()
    blocked_by_merchant: dict[str, list] = {}
    for entry in world.initial_blocklist:
        blocked_by_merchant.setdefault(entry.merchant_id, []).append(entry.card)

    def emit(event: Event) -> None:
        if event.table == "blocklist" and event.op == "insert":
            bkey = (event.key["merchant_id"], event.key["fingerprint_id"], event.key.get("profile_id"))
            if bkey in blocked_keys:
                return
            blocked_keys.add(bkey)
            stats.blocklist_added += 1
        elif event.table == "captures" and event.op == "insert":
            stats.captures += 1
        elif event.table == "refund" and event.op == "insert":
            stats.refunds += 1
        elif event.table == "dispute" and event.op == "insert":
            stats.disputes += 1
        elif event.table == "payment_intent" and event.op == "insert" and event.key["payment_id"] in double_charge_pids:
            stats.double_charges += 1
        if on_event is not None:
            on_event(event)
        if write_from is None or event.at >= write_from:
            sink.write(event)

    for d in days(start, end_exclusive):
        for h in range(24):
            hour_start = vn_datetime(d, h)
            prod_arrivals, expected = sample_hour(cfg, world.merchants, world.hour_factors, seed, hour_start)
            test_arrivals = sample_test_hour(cfg, world.test_merchants, world.hour_factors, seed, hour_start)
            sandbox_arrivals = sample_sandbox_hour(cfg, world.sandbox_accounts, world.hour_factors, seed, hour_start)
            stats.expected_orders += expected
            tagged = (
                [(0, a) for a in prod_arrivals]
                + [(1, a) for a in test_arrivals]
                + [(2, a) for a in sandbox_arrivals]
            )
            tagged.sort(key=lambda item: (item[1].created_at, item[0], item[1].k))
            for stream_kind, arrival in tagged:
                for event in queue.pop_until(arrival.created_at):
                    emit(event)
                if stream_kind == 0:
                    rng = rng_for(seed, Domain.ORDER, arrival.hour_index, arrival.k)
                    pool = blocked_by_merchant.get(arrival.merchant.merchant_id, ())
                    blocked_rate = cfg.anomalies.blocked_attempt_rate
                elif stream_kind == 1:
                    rng = rng_for(seed, Domain.ORDER, _ORDER_TEST_STREAM, arrival.hour_index, arrival.k)
                    pool = ()
                    blocked_rate = 0.0
                else:
                    rng = rng_for(seed, Domain.ORDER, _ORDER_SANDBOX_STREAM, arrival.hour_index, arrival.k)
                    pool = ()
                    blocked_rate = 0.0
                is_target = target is not None and stream_kind == 0 and (arrival.hour_index, arrival.k) == target
                plan = simulate_order(
                    cfg,
                    world.card_world,
                    arrival,
                    rng,
                    notes=target_notes if is_target else None,
                    customer_book=customer_book,
                    blocked_keys=blocked_keys,
                    blocked_pool=pool,
                    blocked_attempt_rate=blocked_rate,
                )
                if is_target:
                    return stats, (arrival, plan)
                if stream_kind == 0:
                    path = stats.add(plan, arrival)
                    if plan.double_charge_payment_id is not None:
                        double_charge_pids.add(plan.double_charge_payment_id)
                    if on_order is not None:
                        on_order(arrival, plan, path)
                for event in plan.events:
                    queue.push(event)
                for sched in plan.blocklist_schedules:
                    bkey = (sched.merchant_id, sched.fingerprint_id, sched.profile_id)
                    if bkey not in known_or_scheduled:
                        known_or_scheduled.add(bkey)
                        queue.push(
                            Event(
                                at=sched.at,
                                op="insert",
                                table="blocklist",
                                key={
                                    "merchant_id": sched.merchant_id,
                                    "fingerprint_id": sched.fingerprint_id,
                                    "profile_id": sched.profile_id,
                                },
                                values={
                                    "data_kind": "payment_method",
                                    "metadata": {"source": "fraud_dispute"},
                                    "created_at": sched.at,
                                },
                            )
                        )
            # Later arrivals start at or after hour_end, so this keeps the event order unchanged.
            for event in queue.pop_before(hour_start + timedelta(hours=1)):
                emit(event)
            sink.flush()
        if on_day_done is not None:
            on_day_done(d)
    # Events after the window end stay in the queue: a later run with write_from writes them.
    return stats, None
