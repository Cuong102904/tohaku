"""The project's Dagster definitions, pointed at the namespaces test_dbt_recon_mart.py loaded and kept
(TOHAKU_TEST_KEEP_NAMESPACES=1). Same assets, jobs and schedules as tohaku_lake.definitions; only the
``lake`` resource differs. Run:
  DAGSTER_HOME=<tmp> DEMO_PREFIX=test_<run>_ DEMO_LANDING=<pytest tmp>/landing \
      uv run dagster dev -f <this file> -h 127.0.0.1 -p 3110
"""

import os
from pathlib import Path

from dagster import Definitions

from tohaku_lake.assets_dbt import dbt_resource
from tohaku_lake import definitions
from tohaku_lake.resources import LakeResource
from tohaku_lake.settings import Settings

_SETTINGS = Settings.from_env()
_PREFIX = os.environ["DEMO_PREFIX"]
_RUN_ID = _PREFIX.removeprefix("test_").rstrip("_")
_LANDING = Path(os.environ["DEMO_LANDING"])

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
            schema_prefix=_PREFIX,
            landing_dir=str(_LANDING),
            lakekeeper_url=_SETTINGS.lakekeeper_url,
            warehouse=_SETTINGS.warehouse,
        ),
    },
)
