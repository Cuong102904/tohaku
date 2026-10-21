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
    connectors: dict[Connector, float]

    @model_validator(mode="after")
    def _check(self) -> MerchantCfg:
        if not 2 <= len(self.connectors) <= 3:
            raise ValueError(f"{self.merchant_id}: needs 2 or 3 connectors")
        _check_distribution(f"{self.merchant_id}.connectors", self.connectors)
        return self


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


class SimConfig(_Model):
    window_start: date
    window_end_exclusive: date
    daily_orders: float = Field(gt=0)
    segment_shares: dict[Segment, float]
    rank_ratio: float = Field(ge=1.0)
    onboarding_ramp_days: int = Field(ge=1)
    merchants: list[MerchantCfg]
    seasonality: SeasonalityCfg
    cards: CardsCfg
    amounts: dict[Industry, AmountCfg]
    approval: ApprovalCfg
    declines: DeclinesCfg
    lifecycle: LifecycleCfg
    timings_s: TimingsCfg
    checks: ChecksCfg

    @model_validator(mode="after")
    def _check(self) -> SimConfig:
        if self.window_start >= self.window_end_exclusive:
            raise ValueError("window_start must be before window_end_exclusive")
        _check_distribution("segment_shares", self.segment_shares)
        ids = [m.merchant_id for m in self.merchants]
        if len(set(ids)) != len(ids):
            raise ValueError("duplicate merchant_id in merchants")
        missing = {m.industry for m in self.merchants} - set(self.amounts)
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
