"""The Dagster instance config (dagster.yaml): Postgres storage and run monitoring (spec
2026-11-12 sections 4.1 and 4.2)."""

from pathlib import Path

import yaml

CONFIG = yaml.safe_load((Path(__file__).parents[2] / "dagster.yaml").read_text())


def test_storage_is_postgres():
    db = CONFIG["storage"]["postgres"]["postgres_db"]
    assert db["hostname"] == "dagster-db"
    assert db["password"] == {"env": "DAGSTER_PG_PASSWORD"}


def test_run_monitoring():
    monitoring = CONFIG["run_monitoring"]
    assert monitoring["enabled"] is True
    assert monitoring["start_timeout_seconds"] == 180
    assert monitoring["cancel_timeout_seconds"] == 180
    assert monitoring["poll_interval_seconds"] == 60


def test_dbt_tag_limit_kept():
    limits = CONFIG["concurrency"]["runs"]["tag_concurrency_limits"]
    assert {"key": "tohaku/dbt-lake", "limit": 1} in limits


def test_landing_run_tag_limit_in_dagster_yaml():
    limits = CONFIG["concurrency"]["runs"]["tag_concurrency_limits"]
    assert {"key": "tohaku/landing", "limit": 1} in limits
    assert {"key": "tohaku/recon-dbt", "limit": 1} in limits
    assert {"key": "tohaku/recon-verify", "limit": 1} in limits
    assert CONFIG["concurrency"]["pools"]["default_limit"] == 1
