"""``raw/<table>`` as observable source assets: dbt runs when raw has new data, not on a clock
(spec 2026-11-12 section 4.4b).

The Iceberg sink writes raw from outside Dagster, so Dagster cannot see a commit happen. An
observation every minute reads the newest snapshot that added data and reports its id as the
data version; ``lake_dbt`` (``AutomationCondition.eager()``) is requested when that version
changes. Compaction writes "replace" snapshots, which are left out: optimize alone never
triggers a load.
"""

from dagster import (
    AssetSelection,
    DataVersion,
    ScheduleDefinition,
    SourceAsset,
    define_asset_job,
    observable_source_asset,
)

from . import trino
from .assets_dbt import SCHEDULE_STATUS
from .maintenance import SOURCE_TABLES, qualified
from .resources import LakeResource

NO_TABLE = "none"


def newest_data_snapshot_sql(table: str, prefix: str = "") -> str:
    """Id of the newest snapshot of raw.<table> that is not a compaction."""
    snapshots = qualified("raw", table, prefix)[:-1] + '$snapshots"'
    return (
        f"SELECT snapshot_id FROM {snapshots} "
        "WHERE operation <> 'replace' ORDER BY committed_at DESC LIMIT 1"
    )


def _exists(lake: LakeResource, table: str) -> bool:
    rows = trino.query(
        "SELECT count(*) FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{lake.namespace('raw')}' AND table_name = '{table}'",
        lake.trino_url,
    )
    return int(rows[0][0]) > 0


def _observable(table: str) -> SourceAsset:
    @observable_source_asset(
        key=["raw", table],
        group_name="lake",
        description=f"raw.{table}: written by the Iceberg sink; version = newest data snapshot",
    )
    def _observe(lake: LakeResource) -> DataVersion:
        if not _exists(lake, table):
            return DataVersion(NO_TABLE)
        rows = trino.query(newest_data_snapshot_sql(table, lake.schema_prefix), lake.trino_url)
        return DataVersion(str(rows[0][0]) if rows else NO_TABLE)

    return _observe


raw_sources: list[SourceAsset] = [_observable(table) for table in SOURCE_TABLES]

raw_observe_job = define_asset_job(
    "raw_observe_job", selection=AssetSelection.assets(*(source.key for source in raw_sources))
)
raw_observe_schedule = ScheduleDefinition(
    name="raw_observe_schedule",
    job=raw_observe_job,
    cron_schedule="* * * * *",
    execution_timezone="UTC",
    default_status=SCHEDULE_STATUS,
)
