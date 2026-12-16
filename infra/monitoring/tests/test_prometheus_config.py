"""Static guards on prometheus.yml that promtool cannot express."""

from pathlib import Path

import yaml

CONFIG = Path(__file__).parents[1] / "prometheus" / "prometheus.yml"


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
