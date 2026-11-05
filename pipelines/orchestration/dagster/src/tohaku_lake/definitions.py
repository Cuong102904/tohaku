"""Dagster code location: ``dagster dev -m tohaku_lake.definitions``.

2 assets (dbt bronze models), 5 asset checks (each on both assets), 4 schedules. Schedules
start STOPPED unless ``TOHAKU_DAGSTER_SCHEDULES=running``: turn them on once the production
``_raw`` tables exist (a dbt run on a missing source fails).
"""

from dagster import Definitions, ScheduleDefinition

from .assets_dbt import (
    SCHEDULE_STATUS,
    bronze_dbt,
    bronze_dbt_job,
    bronze_dbt_schedule,
    dbt_resource,
)
from .checks import ALL_CHECKS
from .maintenance import expire, optimize_bronze, optimize_raw
from .resources import LakeResource


def _maintenance_schedule(job, cron: str) -> ScheduleDefinition:
    return ScheduleDefinition(
        name=f"{job.name}_schedule",
        job=job,
        cron_schedule=cron,
        execution_timezone="UTC",
        default_status=SCHEDULE_STATUS,
    )


SCHEDULES = [
    bronze_dbt_schedule,
    _maintenance_schedule(optimize_raw, "0 * * * *"),
    _maintenance_schedule(optimize_bronze, "0 2 * * *"),
    _maintenance_schedule(expire, "0 3 * * *"),
]

defs = Definitions(
    assets=[bronze_dbt],
    asset_checks=ALL_CHECKS,
    jobs=[bronze_dbt_job, optimize_raw, optimize_bronze, expire],
    schedules=SCHEDULES,
    resources={"dbt": dbt_resource(), "lake": LakeResource.from_settings()},
)
