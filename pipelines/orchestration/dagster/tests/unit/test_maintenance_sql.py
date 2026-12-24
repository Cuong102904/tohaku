"""Maintenance SQL builders: pure functions, no stack needed."""

from datetime import UTC, date, datetime, timedelta

import pytest

from tohaku_lake.maintenance import (
    SNAPSHOT_RETENTION,
    expire_sql,
    optimize_sql,
    qualified,
    raw_retention_hours,
    watermark_committed_at_sql,
)


def test_optimize_raw_filters_on_kafka_ts():
    sql = optimize_sql("raw", "payment_attempt", date(2026, 11, 6))
    assert sql == (
        'ALTER TABLE iceberg.raw."payment_attempt" EXECUTE optimize '
        "WHERE kafka_ts < TIMESTAMP '2026-11-06 00:00:00 UTC'"
    )


def test_optimize_events_filters_on_source_ts():
    sql = optimize_sql("events", "payment_intent", date(2026, 11, 6), prefix="test_abc123_")
    assert sql == (
        'ALTER TABLE iceberg.test_abc123_events."payment_intent" EXECUTE optimize '
        "WHERE source_ts < TIMESTAMP '2026-11-06 00:00:00'"
    )


@pytest.mark.parametrize(
    "table",
    [
        "merchant_account",
        "business_profile",
        "merchant_connector_account",
        "gateway_status_map",
        "blocklist",
    ],
)
def test_optimize_unpartitioned_events_omits_where_filter(table):
    sql = optimize_sql("events", table, date(2026, 11, 6), prefix="test_abc123_")
    assert sql == f'ALTER TABLE iceberg.test_abc123_events."{table}" EXECUTE optimize'
    assert "WHERE" not in sql


def test_expire_has_no_session_override():
    statements = expire_sql("raw", "payment_attempt", "7d")
    assert statements == [
        "ALTER TABLE iceberg.raw.\"payment_attempt\" EXECUTE expire_snapshots(retention_threshold => '7d')",
        "ALTER TABLE iceberg.raw.\"payment_attempt\" EXECUTE remove_orphan_files(retention_threshold => '7d')",
    ]
    assert not any("SET SESSION" in statement for statement in statements)


def test_snapshot_retention_is_the_trino_default_minimum():
    assert SNAPSHOT_RETENTION == "7d"


def test_names_use_layer_and_prefix():
    assert qualified("raw", "payment_intent") == 'iceberg.raw."payment_intent"'
    assert qualified("events", "payment_intent", "test_abc123_") == (
        'iceberg.test_abc123_events."payment_intent"'
    )
    assert qualified("core", "stg_payment_intent") == 'iceberg.core."stg_payment_intent"'


@pytest.mark.parametrize("bad", ['pay"x', "payment_attempt; DROP", "", "Payment_attempt"])
def test_table_names_are_validated(bad):
    with pytest.raises(ValueError):
        optimize_sql("raw", bad, date(2026, 11, 6))


@pytest.mark.parametrize("bad", ["bronze", "", "raw;x"])
def test_layers_are_validated(bad):
    with pytest.raises(ValueError):
        qualified(bad, "payment_intent")


@pytest.mark.parametrize("bad", ["Test_", "x;y", "test abc"])
def test_prefixes_are_validated(bad):
    with pytest.raises(ValueError):
        qualified("raw", "payment_intent", bad)


@pytest.mark.parametrize("bad", ["7", "7 days", "'7d'", "d7"])
def test_retention_values_are_validated(bad):
    with pytest.raises(ValueError):
        expire_sql("raw", "payment_attempt", bad)


# -- raw expiry follows the events watermark (spec 2026-11-12 section 3.1) -----------------------

NOW = datetime(2026, 11, 12, 12, 0, tzinfo=UTC)


def test_raw_retention_hours_without_watermark():
    assert raw_retention_hours(None, NOW) == 168


def test_raw_retention_hours_recent_watermark():
    assert raw_retention_hours(NOW - timedelta(hours=2), NOW) == 168


def test_raw_retention_hours_old_watermark():
    assert raw_retention_hours(NOW - timedelta(hours=200, minutes=30), NOW) == 202


def test_raw_retention_hours_cap():
    assert raw_retention_hours(NOW - timedelta(days=40), NOW) == 720


def test_raw_retention_hours_clock_skew():
    assert raw_retention_hours(NOW + timedelta(minutes=5), NOW) == 168


def test_watermark_committed_at_sql():
    assert (
        watermark_committed_at_sql("payment_intent", "test_x_")
        == 'SELECT max(raw_committed_at) FROM iceberg.test_x_events."payment_intent"'
    )


@pytest.mark.parametrize("table", ["attempt_current", "intent_current"])
def test_optimize_core_current_tables_has_no_predicate(table):
    sql = optimize_sql("core", table, date(2026, 11, 6), prefix="test_abc123_")
    assert sql == f'ALTER TABLE iceberg.test_abc123_core."{table}" EXECUTE optimize'


@pytest.mark.parametrize(
    ("layer", "table"),
    [("marts", "fct_payment_attempt"), ("marts", "fee_cost"), ("core", "merchant_profile")],
)
def test_marts_and_other_core_tables_are_not_optimized(layer, table):
    # Marts are replaced on every run: optimize is useless there and can conflict with the replace.
    with pytest.raises(ValueError):
        optimize_sql(layer, table, date(2026, 11, 6))


def test_marts_and_current_tables_expire_like_the_others():
    from pathlib import Path

    import yaml

    from tohaku_lake.maintenance import CURRENT_TABLES, MART_TABLES

    assert set(CURRENT_TABLES) == {"attempt_current", "intent_current"}
    expected_marts = {
        "fct_payment_attempt",
        "fct_payment_order",
        "fee_cost",
        "fee_variance",
        "fee_revenue",
        "fee_margin_daily",
        "fct_recon_event",
        "fct_recon_file_line",
        "fct_refund",
        "fct_dispute",
    }
    assert expected_marts == set(MART_TABLES)

    dbt_dir = Path(__file__).resolve().parents[4] / "transform" / "dbt"
    dbt_cfg = yaml.safe_load((dbt_dir / "dbt_project.yml").read_text())["models"]["tohaku_lake"][
        "marts"
    ]
    view_models = {
        k
        for section in dbt_cfg.values()
        if isinstance(section, dict)
        for k, v in section.items()
        if isinstance(v, dict) and v.get("+materialized") == "view"
    }
    marts_tables_in_dbt = {
        sql.stem
        for sql in (dbt_dir / "models" / "marts").rglob("*.sql")
        if sql.stem not in view_models
    }
    assert marts_tables_in_dbt == set(MART_TABLES)

    for table in MART_TABLES:
        with pytest.raises(ValueError):
            optimize_sql("marts", table, date(2026, 11, 6))
        statements = expire_sql("marts", table, "7d", "p_")
        assert statements[0].startswith(
            f'ALTER TABLE iceberg.p_marts."{table}" EXECUTE expire_snapshots'
        )
        assert statements[1].startswith(
            f'ALTER TABLE iceberg.p_marts."{table}" EXECUTE remove_orphan_files'
        )


def test_optimize_sql_core_recon_tables():
    """Spec 2026-12-10 Lát A §9: current and previous month, on each table's partition column."""
    day = date(2026, 1, 15)
    assert optimize_sql("core", "money_event", day) == (
        'ALTER TABLE iceberg.core."money_event" EXECUTE optimize '
        "WHERE event_date_vn >= DATE '2025-12-01'"
    )
    assert optimize_sql("core", "recon_internal", date(2026, 5, 1)).endswith(
        "WHERE due_date >= DATE '2026-04-01'"
    )
    assert optimize_sql("core", "recon_file_line", day).endswith(
        "WHERE settlement_date >= DATE '2025-12-01'"
    )
    assert optimize_sql("core", "recon_status_history", day).endswith(
        "WHERE computed_at >= TIMESTAMP '2025-12-01 00:00:00 UTC'"
    )
    with pytest.raises(ValueError):
        optimize_sql("core", "settlement_line", day)
    with pytest.raises(ValueError):
        optimize_sql("mart", "money_event", day)


def test_optimize_sql_landing_tables():
    """Layer ``landing``: raw line/landing tables, last 2 days of ``ingested_at``, no DELETE."""
    from tohaku_lake.landing.store import RAW_TABLES

    sql = optimize_sql("landing", "ibis_stl_line", date(2026, 1, 15), prefix="test_x_")
    assert sql == (
        'ALTER TABLE iceberg.test_x_raw."ibis_stl_line" EXECUTE optimize '
        "WHERE ingested_at >= TIMESTAMP '2026-01-13 00:00:00 UTC'"
    )
    for table in RAW_TABLES:
        statements = [optimize_sql("landing", table, date(2026, 1, 15))]
        statements += expire_sql("raw", table, SNAPSHOT_RETENTION)
        assert "ingested_at" in statements[0]
        assert not any("DELETE" in s.upper().split("EXECUTE")[0] for s in statements)
        assert not any(s.upper().startswith("DELETE") for s in statements)
    with pytest.raises(ValueError):
        optimize_sql("landing", "bad;x", date(2026, 1, 15))
