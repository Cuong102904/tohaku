"""Static guards on prometheus.yml, alerts, and compose exporter config."""

import re
from pathlib import Path

import yaml

MONITORING = Path(__file__).resolve().parents[1]
REPO = Path(__file__).resolve().parents[3]
CONFIG = MONITORING / "prometheus" / "prometheus.yml"
ALERTS = MONITORING / "prometheus" / "alerts.yml"
ALERTS_TEST = MONITORING / "prometheus" / "alerts.test.yml"
COMPOSE = REPO / "docker-compose.yml"
LAKEKEEPER_BACKUP = REPO / "infra" / "services" / "lakekeeper" / "scripts" / "backup.sh"
CDC_BACKUP = (
    REPO / "pipelines" / "ingestion" / "debezium" / "scripts" / "registry-backup.sh"
)


def _job(name: str) -> dict:
    jobs = yaml.safe_load(CONFIG.read_text())["scrape_configs"]
    return next(j for j in jobs if j["job_name"] == name)


def test_dagster_status_keeps_the_exporters_job_label() -> None:
    # Without it Prometheus renames job="recon_fee_dbt_job" to exported_job and the
    # ReconFeeNotReady* alerts never match.
    assert _job("dagster-status").get("honor_labels") is True


def test_other_jobs_do_not_honor_labels() -> None:
    jobs = yaml.safe_load(CONFIG.read_text())["scrape_configs"]
    honoring = [j["job_name"] for j in jobs if j.get("honor_labels")]
    assert honoring == ["dagster-status"], honoring


def test_schema_mismatch_alert_handles_absent_to_positive_first_occurrence() -> None:
    groups = yaml.safe_load(ALERTS.read_text())["groups"]
    rules = [
        r
        for g in groups
        for r in g["rules"]
        if r.get("alert") == "TohakuLandingSchemaMismatch"
    ]
    assert len(rules) == 1
    expr = rules[0]["expr"]
    assert "unless" in expr
    assert "offset 24h" in expr
    assert 'tohaku_landing_rejected_total{reason="schema_mismatch"} > 0' in expr

    tests = yaml.safe_load(ALERTS_TEST.read_text())["tests"]
    absent_groups = [
        t
        for t in tests
        if any(
            a.get("alertname") == "TohakuLandingSchemaMismatch"
            for a in t.get("alert_rule_test", [])
        )
        and any(
            'reason="schema_mismatch"' in s.get("series", "")
            and s.get("values", "").startswith("_x")
            for s in t.get("input_series", [])
        )
    ]
    assert absent_groups, (
        "alerts.test.yml must test TohakuLandingSchemaMismatch starting from absent (_x)"
    )


def test_backup_dir_env_vars_do_not_conflict_between_cdc_and_lakekeeper() -> None:
    services = yaml.safe_load(COMPOSE.read_text())["services"]

    cdc_vols = services["connect-status-exporter"]["volumes"]
    cdc_vol = next(v for v in cdc_vols if ":/registry-backup" in v)
    cdc_match = re.match(r"^\$\{([A-Z0-9_]+):-([^}]+)\}:/registry-backup", cdc_vol)
    assert cdc_match, f"unexpected connect-status-exporter volume: {cdc_vol}"
    cdc_var, cdc_default = cdc_match.groups()
    assert cdc_var == "TOHAKU_BACKUP_DIR"
    assert cdc_default == "./.data/cdc/registry-backup"
    assert (
        "TOHAKU_BACKUP_DIR:-$root/.data/cdc/registry-backup" in CDC_BACKUP.read_text()
    )

    lake_vols = services["dagster-status-exporter"]["volumes"]
    lake_vol = next(v for v in lake_vols if ":/catalog-backup" in v)
    lake_match = re.match(r"^\$\{([A-Z0-9_]+):-([^}]+)\}:/catalog-backup", lake_vol)
    assert lake_match, f"unexpected dagster-status-exporter volume: {lake_vol}"
    lake_var, lake_default = lake_match.groups()
    assert lake_var != cdc_var
    assert lake_var == "TOHAKU_CATALOG_BACKUP_DIR"
    assert lake_default == "./.data/lake/catalog-backup"
    assert (
        "TOHAKU_CATALOG_BACKUP_DIR:-$root/.data/lake/catalog-backup"
        in LAKEKEEPER_BACKUP.read_text()
    )
