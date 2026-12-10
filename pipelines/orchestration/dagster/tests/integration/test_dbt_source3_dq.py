"""S8 source-3 data quality on real loaded data (plan 2026-12-08-fee-margin, task 0.2).

The same simulator world as the fee answers test, plus the S8 reference files
(``tohaku-sim reference``: fx_rate, mcc, merchant_profile, merchant_pricing) and the
merchant_account stream. Then ``dbt test`` runs the S8 schema tests and ``assert_source3_dq``
with the production guards on (``ci_guards: true``): the check S9a relies on for its reference
data (merchant_profile for the is_test exclusion, merchant_pricing for fee_revenue in S9b).
"""

from __future__ import annotations

from pathlib import Path

import pytest
from test_dbt_fee_answers import _load_world
from test_dbt_recon import _dbt
from test_recon_ibis_e2e import SETTINGS, e2e_world  # noqa: F401  (e2e_world is a fixture)

from tohaku_lake import trino
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

_DQ_MODELS = ("fx_rate", "mcc", "merchant_profile", "merchant_pricing", "assert_source3_dq")


def _count(lake, namespace: str, table: str, where: str = "") -> int:
    return trino.query(
        f"SELECT count(*) FROM {qualified(namespace, table, lake.prefix)} {where}",
        SETTINGS.trino_url,
    )[0][0]


def test_source3_data_quality_on_loaded_simulator_data(e2e_world, tmp_path: Path) -> None:  # noqa: F811
    dsn, producer, sink, lake = e2e_world
    _load_world(dsn, producer, sink, lake, tmp_path, source3=True)
    target = tmp_path / "dbt_target"

    # The point-in-time checks are only meaningful when every input has rows.
    for namespace, table in (
        ("core", "fx_rate"),
        ("core", "mcc"),
        ("core", "merchant_profile"),
        ("core", "merchant_pricing"),
        ("core", "stg_merchant_account"),
    ):
        assert _count(lake, namespace, table) > 0, f"{namespace}.{table} is empty"
    assert _count(lake, "core", "stg_payment_attempt", "WHERE status = 'charged'") > 0

    _dbt(lake, target, "seed")  # pricing_exceptions is a seed, not part of the lake_dbt selection
    out = _dbt(
        lake,
        target,
        "test",
        "--select",
        *_DQ_MODELS,
        variables={"ci_guards": True},
    )
    assert "ERROR=0" in out and "assert_source3_dq" in out, out[-2000:]

    # Negative control: the guard is not vacuous. A malformed MCC must make it fail.
    trino.execute(
        f"INSERT INTO {qualified('core', 'mcc', lake.prefix)} "
        "SELECT 'ab', 'bad', 'other', 'real', current_timestamp",
        SETTINGS.trino_url,
    )
    bad = _dbt(
        lake,
        target,
        "test",
        "--select",
        "assert_source3_dq",
        variables={"ci_guards": True},
        check=False,
    )
    assert "ERROR" in bad and "assert_source3_dq" in bad, bad[-2000:]
