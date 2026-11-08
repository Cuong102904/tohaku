"""Dagster code location: ``dagster dev -m tohaku_lake.definitions``.

1 asset (the dbt ``events`` and ``core`` models), 7 asset checks (each on both source tables),
2 jobs (``lake_dbt_job``, ``maintenance``) and 2 schedules. Schedules start STOPPED unless
``TOHAKU_DAGSTER_SCHEDULES=running``: turn them on once the production ``raw`` tables exist (a
dbt run on a missing source fails).
"""

from dagster import Definitions, ScheduleDefinition

from .assets_dbt import (
    SCHEDULE_STATUS,
    dbt_resource,
    lake_dbt,
    lake_dbt_job,
    lake_dbt_schedule,
)
from .checks import ALL_CHECKS
from .maintenance import maintenance
from .resources import LakeResource

maintenance_schedule = ScheduleDefinition(
    name="maintenance_schedule",
    job=maintenance,
    cron_schedule="0 3 * * *",
    execution_timezone="UTC",
    default_status=SCHEDULE_STATUS,
)

SCHEDULES = [lake_dbt_schedule, maintenance_schedule]

defs = Definitions(
    assets=[lake_dbt],
    asset_checks=ALL_CHECKS,
    jobs=[lake_dbt_job, maintenance],
    schedules=SCHEDULES,
    resources={"dbt": dbt_resource(), "lake": LakeResource.from_settings()},
)
