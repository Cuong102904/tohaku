"""Load and validate the simulator configuration.

Every default lives in config/default.yaml and comes from docs/05-fake-data-rules.md.
"""
from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

Connector = Literal["kestrel", "heron", "ibis"]
Network = Literal["visa", "mastercard", "jcb", "napas"]
Currency = Literal["VND", "USD"]
Segment = Literal["large", "medium", "small"]
Industry = Literal[
    "ecommerce", "fashion", "electronics", "food_delivery", "ride_hailing", "travel",
    "hotel", "airline", "digital_goods", "education", "utilities", "books",
]
DeclineGroup = Literal["customer_card", "issuer", "fraud_suspect", "technical", "unmapped"]
Range = tuple[float, float]

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "config" / "default.yaml"


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


def _check_distribution(name: str, weights: dict) -> None:
    if any(w < 0 for w in weights.values()) or abs(sum(weights.values()) - 1.0) > 1e-6:
        raise ValueError(f"{name} must be non-negative and sum to 1, got {weights}")


class MerchantCfg(_Model):
    merchant_id: str
    segment: Segment
    rank: int = Field(ge=1)
    industry: Industry
    mcc: str
    usd_share: float = Field(default=0.0, ge=0.0, le=1.0)
    onboarded_on: date | None = None
    is_test: bool = False
    connectors: dict[Connector, float]

    @model_validator(mode="after")
    def _check(self) -> MerchantCfg:
        if not 2 <= len(self.connectors) <= 3:
            raise ValueError(f"{self.merchant_id}: needs 2 or 3 connectors")
        if self.is_test and "ibis" in self.connectors:
            raise ValueError(f"{self.merchant_id}: test merchants must not use connector 'ibis'")
        _check_distribution(f"{self.merchant_id}.connectors", self.connectors)
        return self


class SandboxAccountCfg(_Model):
    merchant_id: str
    connector: Connector
    merchant_connector_id: str
    daily_attempts: float = Field(default=30.0, gt=0)


class IndustryBoost(_Model):
    industries: list[Industry]
    months: list[int]
    factor: float = Field(gt=0)


class SeasonalityCfg(_Model):
    hour_factors: list[float] = Field(min_length=24, max_length=24)
    weekday_factors: list[float] = Field(min_length=7, max_length=7)
    payday_factor: float
    payday_from_day: int = Field(ge=1, le=31)
    payday_to_day: int = Field(ge=1, le=31)
    special_days: dict[date, float]
    tet_day: date
    tet_pre_factor: float
    tet_low_factor: float
    tet_post_factor: float
    industry_boosts: list[IndustryBoost]
    monthly_growth: float
    noise: float = Field(ge=0.0, lt=1.0)


class CardsCfg(_Model):
    international_share: dict[Currency, float]
    domestic_networks: dict[Network, float]
    international_networks: dict[Network, float]
    credit_share_domestic: float = Field(ge=0.0, le=1.0)
    credit_share_international: float = Field(ge=0.0, le=1.0)

    @model_validator(mode="after")
    def _check(self) -> CardsCfg:
        _check_distribution("domestic_networks", self.domestic_networks)
        _check_distribution("international_networks", self.international_networks)
        if "napas" in self.international_networks:
            raise ValueError("NAPAS cards are always domestic (docs/05 §3.4)")
        return self


class AmountCfg(_Model):
    median_vnd: int = Field(gt=0)
    median_usd: float = Field(gt=0)
    sigma: float = Field(gt=0)


class ApprovalCfg(_Model):
    base: dict[Connector, float]
    network_adj: dict[Network, float]
    international_adj: float
    large_amount_threshold_vnd: int
    large_amount_adj: float
    usd_to_vnd: int
    night_hours: list[int]
    night_adj: float
    affinity_adj: float
    hard_retry_multiplier: float
    min_p: float
    max_p: float


class DeclinesCfg(_Model):
    group_weights: dict[DeclineGroup, float]
    issuer_soft_share: float
    authorization_failed_share: float


class LifecycleCfg(_Model):
    three_ds_rate: dict[Literal["napas", "domestic", "international"], float]
    three_ds_drop_rate: float
    three_ds_fail_share: float
    manual_capture_share: dict[Industry, float]
    manual_capture_share_default: float
    manual_multiple_of_manual_share: float = Field(default=0.167, ge=0.0, le=1.0)
    manual_outcomes: dict[Literal["capture", "void", "capture_failed", "zombie"], float]
    auto_retry_share: float
    max_auto_retries: int
    manual_retry_share: float
    manual_retry_new_card_share: float
    manual_retry_same_connector_share: float
    max_attempts: int = Field(ge=1)
    volume_routing_share: float
    hanging_rate: float
    hanging_resolved_share: float

    @model_validator(mode="after")
    def _check(self) -> LifecycleCfg:
        _check_distribution("manual_outcomes", self.manual_outcomes)
        return self


class TimingsCfg(_Model):
    connector_response: Range
    three_ds_start: Range
    otp: Range
    three_ds_fail: Range
    to_authorizing: Range
    auto_retry_gap: Range
    manual_retry_gap: Range
    give_up: Range
    manual_capture: Range
    void: Range
    capture_settle: Range
    hanging_resolve: Range


class ChecksCfg(_Model):
    orders_rel_tolerance: float
    share_tolerance: float
    approve_tolerance: float
    network_shares: dict[Network, float]
    currency_shares: dict[Currency, float]
    connector_first_shares: dict[Connector, float]


class RefundsCfg(_Model):
    base_rate: float = Field(default=0.03, ge=0.0, le=1.0)
    mcc_multipliers: dict[str, float] = Field(default_factory=dict)
    double_charge_refund_share: float = Field(default=0.60, ge=0.0, le=1.0)
    early_delay_share: float = Field(default=0.70, ge=0.0, le=1.0)
    early_delay_days: Range = (1.0, 7.0)
    late_delay_days: Range = (8.0, 30.0)
    full_refund_share: float = Field(default=0.70, ge=0.0, le=1.0)
    partial_amount_share: Range = (0.20, 0.80)
    second_refund_share: float = Field(default=0.10, ge=0.0, le=1.0)
    failure_rate: float = Field(default=0.02, ge=0.0, le=1.0)
    settle_delay_days: Range = (0.0, 2.0)


class DisputesCfg(_Model):
    rate: float = Field(default=0.003, ge=0.0, le=1.0)
    double_charge_dispute_share: float = Field(default=0.15, ge=0.0, le=1.0)
    open_delay_days: Range = (15.0, 120.0)
    double_charge_open_delay_days: Range = (15.0, 60.0)
    pre_dispute_share: float = Field(default=0.25, ge=0.0, le=1.0)
    pre_dispute_delay_days: Range = (3.0, 10.0)
    pre_dispute_escalate_share: float = Field(default=0.60, ge=0.0, le=1.0)
    challenge_window_days: Range = (7.0, 14.0)
    outcome_shares: dict[Literal["accepted", "challenged", "expired"], float] = Field(
        default_factory=lambda: {"accepted": 0.30, "challenged": 0.60, "expired": 0.10}
    )
    challenged_win_share: float = Field(default=35.0 / 60.0, ge=0.0, le=1.0)
    challenged_resolve_days: Range = (30.0, 75.0)
    blocklist_feedback_delay_days: Range = (1.0, 3.0)

    @model_validator(mode="after")
    def _check(self) -> DisputesCfg:
        _check_distribution("disputes.outcome_shares", self.outcome_shares)
        return self


class FraudCfg(_Model):
    """Minimal fraud ground truth (spec 2026-12-10 Lát A §3.5, decisions/012).

    p_nd = 0.3 * r_fd / (1 - r_d), so 30% of reports have no dispute: r_d = disputes.rate (0.003),
    r_fd = 0.003 * (1 - double_charge_dispute_share 0.15) * fraud reason weight 0.35 = 0.0008925.
    """

    p_nd: float = Field(default=0.0002686, ge=0.0, le=1.0)
    disputed_report_share: float = Field(default=0.70, ge=0.0, le=1.0)
    report_delay_days: tuple[int, int] = (5, 60)


class AnomaliesCfg(_Model):
    integrity_failure_rate: float = Field(default=50.0 / 1_095_000.0, ge=0.0, le=1.0)
    double_charge_rate: float = Field(default=500.0 / 1_095_000.0, ge=0.0, le=1.0)
    double_charge_gap_s: Range = (2.0, 60.0)
    heron_rollback_rate: float = Field(default=100.0 / 380_000.0, ge=0.0, le=1.0)
    heron_rollback_delay_s: Range = (60.0, 1800.0)
    blocked_attempt_rate: float = Field(default=0.001, ge=0.0, le=1.0)


class SimConfig(_Model):
    window_start: date
    window_end_exclusive: date
    daily_orders: float = Field(gt=0)
    segment_shares: dict[Segment, float]
    rank_ratio: float = Field(ge=1.0)
    onboarding_ramp_days: int = Field(ge=1)
    merchants: list[MerchantCfg]
    test_merchants: list[MerchantCfg] = Field(default_factory=list)
    test_merchant_daily_orders: float = Field(default=20.0, ge=0.0)
    sandbox_accounts: list[SandboxAccountCfg] = Field(default_factory=list)
    initial_blocklist_count: int = Field(default=300, ge=0)
    seasonality: SeasonalityCfg
    cards: CardsCfg
    amounts: dict[Industry, AmountCfg]
    approval: ApprovalCfg
    declines: DeclinesCfg
    lifecycle: LifecycleCfg
    timings_s: TimingsCfg
    checks: ChecksCfg
    refunds: RefundsCfg = Field(default_factory=RefundsCfg)
    disputes: DisputesCfg = Field(default_factory=DisputesCfg)
    anomalies: AnomaliesCfg = Field(default_factory=AnomaliesCfg)
    fraud: FraudCfg = Field(default_factory=FraudCfg)

    @model_validator(mode="after")
    def _check(self) -> SimConfig:
        if self.window_start >= self.window_end_exclusive:
            raise ValueError("window_start must be before window_end_exclusive")
        _check_distribution("segment_shares", self.segment_shares)
        all_merchants = [*self.merchants, *self.test_merchants]
        ids = [m.merchant_id for m in all_merchants]
        if len(set(ids)) != len(ids):
            raise ValueError("duplicate merchant_id in merchants")
        for m in self.test_merchants:
            if not m.is_test:
                raise ValueError(f"{m.merchant_id}: test_merchants must set is_test=true")
        real_ids = {m.merchant_id for m in self.merchants}
        for s in self.sandbox_accounts:
            if s.merchant_id not in real_ids:
                raise ValueError(f"sandbox account {s.merchant_connector_id} references unknown merchant {s.merchant_id}")
        missing = {m.industry for m in all_merchants} - set(self.amounts)
        if missing:
            raise ValueError(f"no amount config for industries {sorted(missing)}")
        for segment in self.segment_shares:
            ranks = sorted(m.rank for m in self.merchants if m.segment == segment)
            if ranks != list(range(1, len(ranks) + 1)):
                raise ValueError(f"ranks of segment {segment} must be 1..n, got {ranks}")
        return self

    def config_hash(self) -> str:
        canonical = json.dumps(self.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def load_config(path: Path = DEFAULT_CONFIG_PATH) -> SimConfig:
    with open(path, encoding="utf-8") as f:
        return SimConfig.model_validate(yaml.safe_load(f))
