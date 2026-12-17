"""The project's Dagster definitions, pointed at the isolated demo prefix of load_demo_world.py.

Same assets, jobs and schedules as tohaku_lake.definitions; only the ``lake`` resource differs
(namespaces ``test_perfdemo01_*``, the demo topics and landing directory).
Run:  DAGSTER_HOME=<tmp dir> TOHAKU_PERF_AS_OF=2026-04-14 \
      uv run dagster dev -f <this file> -h 127.0.0.1 -p 3100
"""

import os
from pathlib import Path

from dagster import Definitions

from tohaku_lake.assets_dbt import dbt_resource
from tohaku_lake import definitions
from tohaku_lake.resources import LakeResource
from tohaku_lake.settings import Settings

_SETTINGS = Settings.from_env()
_RUN_ID = "perfdemo01"
_LANDING = Path(os.environ.get("DEMO_LANDING", Path(__file__).resolve().parents[4] / ".data/perfdemo/landing"))

defs = Definitions(
    assets=definitions.defs.assets,
    asset_checks=definitions.defs.asset_checks,
    jobs=definitions.defs.jobs,
    schedules=definitions.defs.schedules,
    sensors=definitions.defs.sensors,
    resources={
        "dbt": dbt_resource(),
        "lake": LakeResource(
            trino_url=_SETTINGS.trino_url,
            kafka_bootstrap=_SETTINGS.kafka_bootstrap,
            topic_prefix=f"{_SETTINGS.topic_prefix}.{_RUN_ID}",
            sink_connector=f"tohaku-iceberg-test-{_RUN_ID}",
            schema_prefix=f"test_{_RUN_ID}_",
            landing_dir=str(_LANDING),
            lakekeeper_url=_SETTINGS.lakekeeper_url,
            warehouse=_SETTINGS.warehouse,
        ),
    },
)
