import pytest
import yaml
from pydantic import ValidationError

from tohaku_sim.config import DEFAULT_CONFIG_PATH, SimConfig, load_config


def _raw() -> dict:
    with open(DEFAULT_CONFIG_PATH, encoding="utf-8") as f:
        return yaml.safe_load(f)


def test_default_config_matches_docs_05(cfg):
    assert cfg.window_start.isoformat() == "2025-10-01"
    assert cfg.window_end_exclusive.isoformat() == "2026-10-01"
    assert cfg.daily_orders == 3000
    assert len(cfg.merchants) == 30
    assert sum(len(m.connectors) == 3 for m in cfg.merchants) == 20
    assert sum(m.usd_share > 0 for m in cfg.merchants) == 5
    assert sorted(str(m.onboarded_on) for m in cfg.merchants if m.onboarded_on) == [
        "2025-12-01", "2026-02-01", "2026-04-01", "2026-06-01",
    ]
    assert len(cfg.seasonality.hour_factors) == 24


def test_config_hash_is_stable_and_sensitive(cfg):
    assert cfg.config_hash() == load_config().config_hash()
    raw = _raw()
    raw["daily_orders"] = 3001
    assert SimConfig.model_validate(raw).config_hash() != cfg.config_hash()


def test_rejects_connector_weights_not_summing_to_one():
    raw = _raw()
    raw["merchants"][0]["connectors"] = {"kestrel": 0.5, "heron": 0.4}
    with pytest.raises(ValidationError, match="sum to 1"):
        SimConfig.model_validate(raw)


def test_rejects_duplicate_merchant_ids():
    raw = _raw()
    raw["merchants"][1]["merchant_id"] = raw["merchants"][0]["merchant_id"]
    with pytest.raises(ValidationError, match="duplicate merchant_id"):
        SimConfig.model_validate(raw)


def test_rejects_unknown_keys():
    raw = _raw()
    raw["daily_order"] = 1
    with pytest.raises(ValidationError):
        SimConfig.model_validate(raw)


def test_rejects_napas_as_international():
    raw = _raw()
    raw["cards"]["international_networks"] = {"visa": 0.5, "napas": 0.5}
    with pytest.raises(ValidationError, match="always domestic"):
        SimConfig.model_validate(raw)


def test_default_config_includes_test_entities_and_post_capture_rates(cfg):
    assert len(cfg.test_merchants) == 2
    assert all(m.is_test and "ibis" not in m.connectors for m in cfg.test_merchants)
    assert len(cfg.sandbox_accounts) == 3
    assert cfg.initial_blocklist_count == 300
    assert cfg.refunds.base_rate == pytest.approx(0.03)
    assert cfg.disputes.rate == pytest.approx(0.003)
    assert 0 < cfg.anomalies.double_charge_rate < 0.01
    assert 0 < cfg.anomalies.integrity_failure_rate < 0.01
    assert 0 < cfg.anomalies.heron_rollback_rate < 0.01


def test_rejects_test_merchant_with_ibis():
    raw = _raw()
    raw["test_merchants"][0]["connectors"] = {"kestrel": 0.5, "ibis": 0.5}
    with pytest.raises(ValidationError, match="ibis"):
        SimConfig.model_validate(raw)
