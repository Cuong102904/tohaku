"""Maintenance SQL builders and the raw-retention guard: pure functions, no stack needed."""

from datetime import UTC, date, datetime, timedelta

import pytest

from tohaku_lake.maintenance import (
    RawRetentionBlocked,
    check_raw_retention,
    expire_sql,
    optimize_sql,
    raw_retention_cutoff,
    raw_retention_sql,
    unloaded_raw_sql,
)


def test_optimize_raw_filters_on_received_at_before_the_day():
    sql = optimize_sql("cdc_payment_attempt_raw", date(2026, 11, 6))
    assert sql == (
        'ALTER TABLE iceberg.bronze."cdc_payment_attempt_raw" EXECUTE optimize '
        "WHERE received_at < TIMESTAMP '2026-11-06 00:00:00 UTC'"
    )


def test_optimize_clean_table_filters_on_business_time():
    sql = optimize_sql("cdc_payment_intent", date(2026, 11, 6), schema="test_abc123")
    assert sql == (
        'ALTER TABLE iceberg.test_abc123."cdc_payment_intent" EXECUTE optimize '
        "WHERE source_ts_ms < TIMESTAMP '2026-11-06 00:00:00'"
    )


def test_expire_sets_both_session_minimums_then_expires_then_removes_orphans():
    statements = expire_sql("cdc_payment_attempt", "7d")
    assert statements == [
        "SET SESSION iceberg.expire_snapshots_min_retention = '7d'",
        "SET SESSION iceberg.remove_orphan_files_min_retention = '7d'",
        "ALTER TABLE iceberg.bronze.\"cdc_payment_attempt\" EXECUTE expire_snapshots(retention_threshold => '7d')",
        "ALTER TABLE iceberg.bronze.\"cdc_payment_attempt\" EXECUTE remove_orphan_files(retention_threshold => '7d')",
    ]
    expire = next(i for i, s in enumerate(statements) if "expire_snapshots(" in s)
    orphans = next(i for i, s in enumerate(statements) if "remove_orphan_files(" in s)
    assert expire < orphans


def test_expire_uses_the_raw_retention_for_raw_tables():
    statements = expire_sql("cdc_payment_intent_raw", "3d", schema="test_abc123")
    assert all("'3d'" in s for s in statements)
    assert 'iceberg.test_abc123."cdc_payment_intent_raw"' in statements[2]


def test_raw_retention_deletes_rows_received_before_the_cutoff():
    cutoff = datetime(2026, 11, 3, tzinfo=UTC)
    assert raw_retention_sql("cdc_payment_attempt_raw", cutoff) == (
        'DELETE FROM iceberg.bronze."cdc_payment_attempt_raw"\n'
        "WHERE received_at < TIMESTAMP '2026-11-03 00:00:00 UTC'\n"
        "  AND (CASE WHEN op = 'd' THEN before.attempt_id ELSE after.attempt_id END,\n"
        "       CASE WHEN op = 'd' THEN before.merchant_id ELSE after.merchant_id END,\n"
        "       source.lsn) IN (\n"
        '    SELECT attempt_id, merchant_id, source_lsn FROM iceberg.bronze."cdc_payment_attempt"\n'
        "  )"
    )


def test_raw_retention_only_deletes_rows_already_in_the_clean_table():
    sql = raw_retention_sql(
        "cdc_payment_intent_raw", datetime(2026, 11, 3, tzinfo=UTC), schema="test_abc123"
    )
    assert "source.lsn) IN (" in sql
    assert (
        'SELECT payment_id, merchant_id, source_lsn FROM iceberg.test_abc123."cdc_payment_intent"'
        in sql
    )
    assert "EXISTS" not in sql  # Trino 484 rejects the correlated form


def test_raw_retention_cutoff_is_midnight_utc_three_days_back():
    now = datetime(2026, 11, 6, 2, 30, tzinfo=UTC)
    assert raw_retention_cutoff(now, 3) == datetime(2026, 11, 3, tzinfo=UTC)


def test_retention_refuses_a_clean_table():
    with pytest.raises(ValueError):
        raw_retention_sql("cdc_payment_attempt", datetime(2026, 11, 3, tzinfo=UTC))


def test_unmerged_rows_are_matched_on_the_composite_key_and_lsn():
    sql = unloaded_raw_sql("cdc_payment_attempt_raw", datetime(2026, 11, 3, tzinfo=UTC))
    assert sql.startswith("SELECT count(*), min(r.received_at) FROM (")
    assert 'FROM iceberg.bronze."cdc_payment_attempt_raw"' in sql
    assert 'LEFT JOIN iceberg.bronze."cdc_payment_attempt" c' in sql
    for column in ("attempt_id", "merchant_id"):
        assert f"CASE WHEN op = 'd' THEN before.{column} ELSE after.{column} END AS {column}" in sql
        assert f"c.{column} = r.{column}" in sql
    assert "c.source_lsn = r.source_lsn" in sql
    assert "WHERE c.source_lsn IS NULL" in sql
    assert "received_at < TIMESTAMP '2026-11-03 00:00:00 UTC'" in sql
    assert "EXISTS" not in sql  # Trino 484 rejects the correlated form


@pytest.mark.parametrize(
    "bad",
    ['cdc"x', "cdc_payment_attempt; DROP", "", "Cdc_payment_attempt"],
)
def test_table_names_are_validated(bad):
    with pytest.raises(ValueError):
        optimize_sql(bad, date(2026, 11, 6))


@pytest.mark.parametrize("bad", ["7", "7 days", "'7d'", "d7"])
def test_retention_values_are_validated(bad):
    with pytest.raises(ValueError):
        expire_sql("cdc_payment_attempt", bad)


NEWEST = datetime(2026, 11, 2, 23, 59, tzinfo=UTC)


def test_guard_passes_when_dbt_succeeded_after_the_newest_doomed_row():
    check_raw_retention("cdc_payment_attempt_raw", NEWEST, NEWEST + timedelta(hours=1), 0)


def test_guard_passes_when_nothing_would_be_deleted():
    check_raw_retention("cdc_payment_attempt_raw", None, None, 0)


def test_guard_refuses_when_dbt_never_succeeded():
    with pytest.raises(RawRetentionBlocked, match="never"):
        check_raw_retention("cdc_payment_attempt_raw", NEWEST, None, 0)


def test_guard_refuses_when_dbt_is_stale():
    with pytest.raises(RawRetentionBlocked, match="cdc_payment_attempt_raw"):
        check_raw_retention("cdc_payment_attempt_raw", NEWEST, NEWEST - timedelta(days=2), 0)


def test_guard_refuses_when_rows_are_not_in_the_clean_table():
    with pytest.raises(RawRetentionBlocked, match="5 row"):
        check_raw_retention("cdc_payment_attempt_raw", NEWEST, NEWEST + timedelta(hours=1), 5)
