"""Dagster code location: ``dagster code-server start -m tohaku_lake.definitions``.

The dbt ``events`` and ``core`` models (one asset, requested by the automation sensor when raw
has new data), the recon, fraud, fee and performance dbt assets, the observable sources
``raw/<table>``, the asset checks (each on both source tables), the jobs, schedules and sensors
listed below. Schedules and sensors start STOPPED unless ``TOHAKU_DAGSTER_SCHEDULES=running``:
turn them on once the production ``raw`` tables exist (a dbt run on a missing source fails).
"""

from dagster import (
    AssetSelection,
    AutomationConditionSensorDefinition,
    DefaultSensorStatus,
    Definitions,
    ScheduleDefinition,
    define_asset_job,
)

from .assets_dbt import (
    DBT_RUN_TAGS,
    RECON_DBT_RUN_TAGS,
    SCHEDULE_STATUS,
    dbt_resource,
    disp_dbt,
    disp_dbt_job,
    fee_dbt,
    fraud_dbt,
    lake_dbt,
    lake_dbt_job,
    perf_dbt,
    perf_dbt_job,
    recon_dbt,
    recon_dbt_job,
    recon_fee_dbt_job,
    recon_mart_dbt,
)
from .assets_landing import (
    fx_rate_daily_job,
    fx_rate_daily_schedule,
    landing_ingest,
    landing_ingest_job,
    landing_sensor,
)
from .checks import ALL_CHECKS
from .maintenance import maintenance
from .raw_observe import raw_observe_job, raw_observe_schedule, raw_sources
from .recon_verify import (
    recon_incremental_matches_full_refresh,
    recon_verify_job,
    recon_verify_schedule,
)
from .resources import LakeResource

maintenance_schedule = ScheduleDefinition(
    name="maintenance_schedule",
    job=maintenance,
    cron_schedule="0 3 * * *",
    execution_timezone="UTC",
    default_status=SCHEDULE_STATUS,
)

# Daily reconciliation after the 06:00 VN settlement delivery window (decision 010): picks up
# new captures and transitions overdue pending items to missing_in_file.
recon_dbt_daily = ScheduleDefinition(
    name="recon_dbt_daily",
    job=recon_fee_dbt_job,
    cron_schedule="15 6 * * *",
    execution_timezone="Asia/Ho_Chi_Minh",
    default_status=SCHEDULE_STATUS,
)

# Daily performance analytics (spec 2026-12-10-perf-analytics): the current-state tables, then the
# marts, for the last complete VN day. Daily, not hourly (docs/02 A5 asks for hourly): each run
# replaces two fact tables, and a replace keeps the old table in the snapshot history for 7 days.
perf_dbt_daily = ScheduleDefinition(
    name="perf_dbt_daily",
    job=perf_dbt_job,
    cron_schedule="30 6 * * *",
    execution_timezone="Asia/Ho_Chi_Minh",
    default_status=SCHEDULE_STATUS,
)

# Daily refund/dispute analytics (S12), after perf_dbt_daily: both use the RECON dbt pool (one run
# at a time), so the offset keeps the second from queueing behind the first.
disp_dbt_daily = ScheduleDefinition(
    name="disp_dbt_daily",
    job=disp_dbt_job,
    cron_schedule="45 6 * * *",
    execution_timezone="Asia/Ho_Chi_Minh",
    default_status=SCHEDULE_STATUS,
)

# The checks on their own (spec 2026-11-12 section 4.4): a failed dbt run skips the checks it
# carries, which is exactly when raw_to_events_lag, sink_lag and events_watermark_valid matter.
# No pool: the checks only read. The checks also stay in lake_dbt_job, so each load reports at once.
# recon_incremental_matches_full_refresh runs a full-refresh dbt build on its own weekly schedule
# (recon_verify_job) rather than every 10 minutes here.
lake_checks_job = define_asset_job(
    "lake_checks_job",
    selection=AssetSelection.checks(*ALL_CHECKS)
    - AssetSelection.checks(recon_incremental_matches_full_refresh),
)
lake_checks_schedule = ScheduleDefinition(
    name="lake_checks_schedule",
    job=lake_checks_job,
    cron_schedule="5-59/10 * * * *",  # between two dbt ticks
    execution_timezone="UTC",
    default_status=SCHEDULE_STATUS,
)

SCHEDULES = [
    raw_observe_schedule,
    maintenance_schedule,
    lake_checks_schedule,
    recon_dbt_daily,
    perf_dbt_daily,
    disp_dbt_daily,
    recon_verify_schedule,
    fx_rate_daily_schedule,
]

# Evaluates AutomationCondition.eager() of the dbt models every 30 seconds; same default status
# as the schedules. Its runs carry the same tags as lake_dbt_job (concurrency, max runtime, retry).
lake_automation_sensor = AutomationConditionSensorDefinition(
    "lake_automation_sensor",
    target=AssetSelection.assets(lake_dbt),
    run_tags=DBT_RUN_TAGS,
    default_status=DefaultSensorStatus(SCHEDULE_STATUS.value),
)

# fraud_dbt is eager on raw/fraud_report_line (landing), never on CDC (FraudTranslator).
fraud_automation_sensor = AutomationConditionSensorDefinition(
    "fraud_automation_sensor",
    target=AssetSelection.assets(fraud_dbt),
    run_tags=DBT_RUN_TAGS,
    default_status=DefaultSensorStatus(SCHEDULE_STATUS.value),
)

recon_automation_sensor = AutomationConditionSensorDefinition(
    "recon_automation_sensor",
    target=AssetSelection.assets(recon_dbt).without_checks(),
    run_tags=RECON_DBT_RUN_TAGS,
    default_status=DefaultSensorStatus(SCHEDULE_STATUS.value),
)

defs = Definitions(
    assets=[
        lake_dbt,
        recon_dbt,
        fraud_dbt,
        fee_dbt,
        recon_mart_dbt,
        perf_dbt,
        disp_dbt,
        landing_ingest,
        *raw_sources,
    ],
    asset_checks=ALL_CHECKS,
    jobs=[
        lake_dbt_job,
        recon_dbt_job,
        recon_fee_dbt_job,
        perf_dbt_job,
        disp_dbt_job,
        recon_verify_job,
        landing_ingest_job,
        fx_rate_daily_job,
        maintenance,
        lake_checks_job,
        raw_observe_job,
    ],
    schedules=SCHEDULES,
    sensors=[
        lake_automation_sensor,
        recon_automation_sensor,
        fraud_automation_sensor,
        landing_sensor,
    ],
    resources={"dbt": dbt_resource(), "lake": LakeResource.from_settings()},
)
