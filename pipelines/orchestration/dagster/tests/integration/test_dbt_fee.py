"""Integration tests for the S9a marts ``fee_cost`` and ``fee_variance``.

The marts are rebuilt in full with the run's ``as_of`` (spec 2026-12-08-fee-margin). Recon is the
source of truth for the file side, so each test first builds ``tag:recon`` and then ``tag:fee``.
The expected cost is computed here with ``Decimal`` from the tariff CSV, independent of the dbt macro.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import pytest
from support.lake import LakeFixture

# Helpers and the recon fixture are shared with the recon tests (same stack, same seeding).
from test_dbt_recon import (  # noqa: F401  (recon_env is a pytest fixture)
    SETTINGS,
    _dbt,
    _ingest_stl,
    _insert_attempt,
    _run_recon_build,
    _sb_line,
    _seed_refs,
    _write_file,
    recon_env,
)

from tohaku_lake import trino
from tohaku_lake.landing.ingest import ingest_file
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

_PROFILE_HEADER = (
    "merchant_id,display_name,mcc,segment,onboarded_on,is_test,effective_from,effective_to,"
    "data_origin\n"
)
_T0 = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)

# Visa from 2026-04-01 in the default test tariff: 2.25 % + 1000 (VND).
_VISA_PCT = Decimal("2.25")
_VISA_FIXED = 1000


def _expected_visa_cost(gross: int) -> int:
    """round_half_up(gross * pct / 100) + fixed, per docs/06 section 3 (independent of the macro)."""
    return int((Decimal(gross) * _VISA_PCT / 100).quantize(Decimal(1), ROUND_HALF_UP)) + _VISA_FIXED


def _seed_profiles(catalog, lake: LakeFixture, root: Path, delivered_at: datetime, rows: list[str]):
    path = _write_file(
        root / "reference" / "merchant_profile" / f"merchant_profile_{delivered_at:%Y%m%d%H%M}.csv",
        (_PROFILE_HEADER + "\n".join(rows) + "\n").encode("utf-8"),
        delivered_at,
    )
    res = ingest_file(
        catalog, lake.raw_namespace, root, path, delivered_at, delivered_at=delivered_at
    )
    assert res.status == "loaded", res


def _real(merchant: str) -> str:
    return f"{merchant},Name {merchant},5411,large,2025-10-01,false,2025-09-30,,simulated"


def _test_merchant(merchant: str) -> str:
    return f"{merchant},Name {merchant},5411,large,2025-10-01,true,2025-09-30,,simulated"


def _build(lake: LakeFixture, target_dir: Path, as_of: str, prev=None):
    # ci_guards off: the S6 guard ibis_card_network_has_cost fails on purpose-built Amex
    # captures, which are exactly the estimated_missing_tariff case under test here.
    state = _run_recon_build(
        lake, target_dir, as_of=as_of, prev_state=prev, build=True, ci_guards=False
    )
    _dbt(lake, target_dir, "run", "--select", "merchant_profile", variables={"as_of": as_of})
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:fee",
        variables={"as_of": as_of, "ci_guards": True},
    )
    return state


def _rows(lake: LakeFixture, sql_columns: str, table: str, where: str = "") -> list[tuple]:
    return trino.query(
        f"SELECT {sql_columns} FROM {qualified('marts', table, lake.prefix)} {where} "
        "ORDER BY connector_transaction_id",
        SETTINGS.trino_url,
    )


def _seed_world(lake, catalog, root, *, actual_fee: int | None = None):
    """Five attempts on 2026-04-01 (VN) covering every cost_status, plus one test merchant."""
    _seed_refs(catalog, lake.raw_namespace, root, _T0)
    _seed_profiles(catalog, lake, root, _T0, [_real("m_1"), _test_merchant("m_test")])
    at = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)
    common = dict(amount=100000, modified_at_utc=at, merchant_id="m_1")
    _insert_attempt(
        lake, attempt_id="a_actual", connector_transaction_id="tx_actual", source_lsn=1, **common
    )
    _insert_attempt(
        lake, attempt_id="a_pending", connector_transaction_id="tx_pending", source_lsn=2, **common
    )
    _insert_attempt(
        lake,
        attempt_id="a_other",
        connector_transaction_id="tx_other",
        source_lsn=3,
        connector="other",
        **common,
    )
    _insert_attempt(
        lake,
        attempt_id="a_amex",
        connector_transaction_id="tx_amex",
        source_lsn=4,
        card_network="Amex",
        **common,
    )
    _insert_attempt(
        lake,
        attempt_id="a_test",
        connector_transaction_id="tx_test",
        source_lsn=5,
        amount=100000,
        modified_at_utc=at,
        merchant_id="m_test",
    )
    fee = _expected_visa_cost(100000) if actual_fee is None else actual_fee
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260403",
        part=1,
        sb_raw_lines=[
            _sb_line("tx_actual", gross="100000", fee=str(fee)),
            _sb_line("payout_1", event_code="I0400", direction="DR", gross="96750", fee="0"),
        ],
        sf=(100000, 96750, fee),
        delivered_at=datetime(2026, 4, 2, 23, 0, tzinfo=UTC),
    )


COST_COLUMNS = (
    "connector_transaction_id, merchant_id, event_date_vn, expected_cost_minor, "
    "file_cost_minor, cost_minor, cost_status"
)


def test_cost_status_of_each_case(recon_env) -> None:  # noqa: F811
    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    _build(lake, target, "2026-04-03")

    expected = _expected_visa_cost(100000)
    assert expected == 3250
    assert _rows(lake, COST_COLUMNS, "fee_cost") == [
        ("tx_actual", "m_1", date(2026, 4, 1), expected, expected, expected, "actual"),
        ("tx_amex", "m_1", date(2026, 4, 1), None, None, None, "estimated_missing_tariff"),
        ("tx_other", "m_1", date(2026, 4, 1), None, None, None, "no_cost_source"),
        ("tx_pending", "m_1", date(2026, 4, 1), expected, None, expected, "estimated_pending"),
    ]  # tx_test is gone: its merchant is is_test
    # Plan task 6.5: the mart schema tests pass with the production guards on.
    _dbt(
        lake,
        target,
        "test",
        "--select",
        "marts",
        variables={"as_of": "2026-04-03", "ci_guards": True},
    )


def test_pending_becomes_missing_in_file_after_due_date_with_same_inputs(recon_env) -> None:  # noqa: F811
    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    state = _build(lake, target, "2026-04-03")
    assert _rows(
        lake, "cost_status", "fee_cost", "WHERE connector_transaction_id = 'tx_pending'"
    ) == [("estimated_pending",)]
    _build(lake, target, "2026-04-10", prev=state)  # due date is 2026-04-06
    assert _rows(
        lake, "cost_status", "fee_cost", "WHERE connector_transaction_id = 'tx_pending'"
    ) == [("estimated_missing_in_file",)]


def test_same_inputs_and_as_of_give_the_same_rows(recon_env) -> None:  # noqa: F811
    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    state = _build(lake, target, "2026-04-03")
    first = _rows(lake, "*", "fee_cost")
    _build(lake, target, "2026-04-03", prev=state)
    assert _rows(lake, "*", "fee_cost") == first


def test_merchant_that_becomes_test_disappears_from_the_mart(recon_env) -> None:  # noqa: F811
    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    state = _build(lake, target, "2026-04-03")
    assert len(_rows(lake, "1", "fee_cost", "WHERE merchant_id = 'm_1'")) == 4
    _seed_profiles(
        catalog, lake, root, datetime(2026, 4, 3, 1, 0, tzinfo=UTC), [_test_merchant("m_1")]
    )
    _build(lake, target, "2026-04-03", prev=state)
    assert _rows(lake, "1", "fee_cost", "WHERE merchant_id = 'm_1'") == []


def test_fee_variance_keeps_only_gaps_above_the_threshold(recon_env) -> None:  # noqa: F811
    lake, catalog, root, target = recon_env
    expected = _expected_visa_cost(100000)
    _seed_world(lake, catalog, root, actual_fee=expected + 500)
    _build(lake, target, "2026-04-03")
    assert _rows(
        lake,
        "connector_transaction_id, expected_cost_minor, file_cost_minor, variance_minor, "
        "variance_reason, gross_mismatch, include_in_total",
        "fee_variance",
    ) == [("tx_actual", expected, expected + 500, 500, "other", False, True)]


def test_fee_variance_ignores_a_one_unit_rounding_gap(recon_env) -> None:  # noqa: F811
    lake, catalog, root, target = recon_env
    expected = _expected_visa_cost(100000)
    _seed_world(lake, catalog, root, actual_fee=expected + 1)
    _build(lake, target, "2026-04-03")
    assert _rows(lake, "1", "fee_variance") == []


def test_ibis_keys_are_a_superset_of_money_event_settled(recon_env) -> None:  # noqa: F811
    """Consistency with S6: fee_cost drops only is_test merchants; it adds only missing-tariff keys."""
    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    _build(lake, target, "2026-04-03")
    recon_keys = {
        r[0]
        for r in trino.query(
            "SELECT external_ref FROM "
            f"{qualified('core', 'money_event', lake.prefix)} "
            "WHERE connector = 'ibis' AND event_type = 'settled'",
            SETTINGS.trino_url,
        )
    }
    fee = {
        r[0]: r[1]
        for r in _rows(
            lake,
            "connector_transaction_id, cost_status",
            "fee_cost",
            "WHERE connector = 'ibis'",
        )
    }
    assert recon_keys - set(fee) == {"tx_test"}  # only the is_test merchant is dropped
    assert {k for k in fee if k not in recon_keys} == {"tx_amex"}
    assert fee["tx_amex"] == "estimated_missing_tariff"


def test_partial_charged_is_excluded_and_rolled_back_capture_is_kept(recon_env) -> None:  # noqa: F811
    """Limit (spec 9.9): only status 'charged' counts, so partial_charged is excluded.

    stg_payment_attempt keeps every CDC version, so an attempt that was charged and later rolled
    back to authorized still has a 'charged' row. money_event behaves the same, which keeps
    fee_cost and S6 consistent; the case is pinned here so a change is deliberate.
    """
    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    at = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)
    _insert_attempt(
        lake,
        attempt_id="a_partial",
        connector_transaction_id="tx_partial",
        source_lsn=6,
        status="partial_charged",
        modified_at_utc=at,
    )
    for lsn, status in ((7, "charged"), (8, "authorized")):
        _insert_attempt(
            lake,
            attempt_id="a_rollback",
            connector_transaction_id="tx_rollback",
            source_lsn=lsn,
            status=status,
            modified_at_utc=at,
        )
    _build(lake, target, "2026-04-03")
    keys = {r[0] for r in _rows(lake, "connector_transaction_id", "fee_cost")}
    assert "tx_partial" not in keys
    assert "tx_rollback" in keys
    recon_keys = {
        r[0]
        for r in trino.query(
            "SELECT external_ref FROM "
            f"{qualified('core', 'money_event', lake.prefix)} "
            "WHERE connector = 'ibis' AND event_type = 'settled'",
            SETTINGS.trino_url,
        )
    }
    assert "tx_rollback" in recon_keys


def test_attempt_with_several_charged_versions_gives_one_row_dated_by_the_first(recon_env) -> None:  # noqa: F811
    """stg_payment_attempt keeps every CDC version: a later update of an already charged attempt
    (different modified_at) must not add a row or move the VN date. Same rule as
    money_event: the first charged version wins."""
    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    for lsn, hour_utc, day in ((20, 3, 1), (21, 3, 5)):
        _insert_attempt(
            lake,
            attempt_id="a_multi",
            connector_transaction_id="tx_multi",
            source_lsn=lsn,
            modified_at_utc=datetime(2026, 4, day, hour_utc, 0, tzinfo=UTC),
            merchant_id="m_1",
        )
    _build(lake, target, "2026-04-03")
    assert _rows(
        lake, "attempt_id, event_date_vn", "fee_cost", "WHERE connector_transaction_id = 'tx_multi'"
    ) == [("a_multi", date(2026, 4, 1))]


def test_recon_as_of_is_the_date_of_the_committed_recon_run(recon_env) -> None:  # noqa: F811
    """fee_dbt takes its date from recon_as_of: it must find the run record_recon_run committed."""
    from tohaku_lake.assets_dbt import recon_as_of
    from tohaku_lake.resources import LakeResource

    lake, catalog, root, target = recon_env
    _seed_world(lake, catalog, root)
    _build(lake, target, "2026-04-03")
    resource = LakeResource(
        trino_url=SETTINGS.trino_url,
        kafka_bootstrap=SETTINGS.kafka_bootstrap,
        topic_prefix=SETTINGS.topic_prefix,
        sink_connector="unused",
        schema_prefix=lake.prefix,
    )
    assert recon_as_of(resource) == "2026-04-03"
