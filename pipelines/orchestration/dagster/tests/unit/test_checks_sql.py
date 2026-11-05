"""Asset check SQL and the lag rule: pure functions, no stack needed."""

from datetime import UTC, datetime

import pytest

from tohaku_lake.checks import (
    ALL_CHECKS,
    clean_offset_sql,
    delete_has_payload_sql,
    newest_consumed,
    no_duplicate_key_sql,
    raw_offsets_sql,
    raw_to_bronze_lag_sql,
    raw_unloaded_sql,
    sink_lag_violations,
)


def test_no_duplicate_key_counts_distinct_composite_key_and_lsn():
    sql = no_duplicate_key_sql("payment_attempt")
    assert "count(*)" in sql
    assert "count(distinct (attempt_id, merchant_id, source_lsn))" in sql
    assert 'FROM iceberg.bronze."cdc_payment_attempt"' in sql


def test_no_duplicate_key_uses_the_intent_key_and_the_schema():
    sql = no_duplicate_key_sql("payment_intent", schema="test_abc123")
    assert "count(distinct (payment_id, merchant_id, source_lsn))" in sql
    assert 'FROM iceberg.test_abc123."cdc_payment_intent"' in sql


def test_delete_has_payload_looks_for_deletes_without_key():
    sql = delete_has_payload_sql("payment_attempt")
    assert "is_deleted" in sql
    assert "attempt_id IS NULL OR merchant_id IS NULL" in sql


def test_raw_to_bronze_lag_compares_max_received_at_of_both_tables():
    sql = raw_to_bronze_lag_sql("payment_intent")
    assert 'SELECT max(received_at) FROM iceberg.bronze."cdc_payment_intent_raw"' in sql
    assert 'SELECT max(received_at) FROM iceberg.bronze."cdc_payment_intent"' in sql


def test_raw_offsets_groups_by_kafka_partition():
    sql = raw_offsets_sql("payment_attempt")
    assert '"_kafka".partition' in sql and 'max("_kafka".offset)' in sql
    assert "GROUP BY 1" in sql


def test_raw_unloaded_anti_joins_rows_older_than_one_hour():
    sql = raw_unloaded_sql("payment_attempt", datetime(2026, 11, 6, 9, 30, tzinfo=UTC))
    assert sql.startswith("SELECT count(*), min(r.received_at) FROM (")
    assert 'FROM iceberg.bronze."cdc_payment_attempt_raw"' in sql
    assert "WHERE received_at < TIMESTAMP '2026-11-06 08:30:00 UTC'" in sql
    assert 'LEFT JOIN iceberg.bronze."cdc_payment_attempt" c' in sql
    for column in ("attempt_id", "merchant_id"):
        assert f"CASE WHEN op = 'd' THEN before.{column} ELSE after.{column} END AS {column}" in sql
        assert f"c.{column} = r.{column}" in sql
    assert "c.source_lsn = r.source_lsn" in sql and "WHERE c.source_lsn IS NULL" in sql
    # No lower bound: every received day still in _raw is checked, not just the scheduled ones.
    assert "received_at >=" not in sql


def test_raw_unloaded_without_clean_table_counts_every_old_row():
    sql = raw_unloaded_sql(
        "payment_intent",
        datetime(2026, 11, 6, 0, 30, tzinfo=UTC),
        schema="test_abc123",
        clean_exists=False,
    )
    assert sql == (
        'SELECT count(*), min(received_at) FROM iceberg.test_abc123."cdc_payment_intent_raw" '
        "WHERE received_at < TIMESTAMP '2026-11-05 23:30:00 UTC'"
    )
    assert "JOIN" not in sql


def test_raw_unloaded_is_registered():
    assert "raw_unloaded" in {spec.name for check in ALL_CHECKS for spec in check.check_specs}


def test_unknown_table_is_rejected():
    with pytest.raises(ValueError):
        no_duplicate_key_sql("refund")


TOPIC = "tohaku.oltp.public.payment_attempt"


def test_lag_within_threshold_is_fine():
    lag = {(TOPIC, 0): 1000}
    ends = {(TOPIC, 0): 5000}
    raw = {0: 3999}
    assert sink_lag_violations(lag, ends, raw, threshold=1000) == []


def test_consumer_lag_over_threshold_is_reported():
    lag = {(TOPIC, 0): 1001}
    violations = sink_lag_violations(lag, {(TOPIC, 0): 5000}, {0: 4999}, threshold=1000)
    assert violations == [f"{TOPIC}[0]: consumer lag 1001 > 1000"]


def test_written_offset_behind_the_end_is_reported_while_lagging():
    violations = sink_lag_violations({(TOPIC, 0): 5}, {(TOPIC, 0): 5000}, {0: 10}, threshold=1000)
    assert violations == [f"{TOPIC}[0]: newest offset written 10 < end 5000 - 1 - 1000"]


def test_missing_raw_partition_counts_as_nothing_written():
    violations = sink_lag_violations({(TOPIC, 0): 5}, {(TOPIC, 0): 5000}, {}, threshold=1000)
    assert len(violations) == 1 and "newest offset written -1" in violations[0]


def test_empty_topic_is_fine():
    assert sink_lag_violations({(TOPIC, 0): 0}, {(TOPIC, 0): 0}, {}, threshold=1000) == []


def test_idle_table_with_emptied_raw_is_fine():
    # Retention emptied _raw (newest -1) and the group committed everything: not an error.
    assert sink_lag_violations({(TOPIC, 0): 0}, {(TOPIC, 0): 5000}, {}, threshold=1000) == []


def test_clean_table_offset_keeps_an_idle_table_green():
    # _raw emptied, a few messages still uncommitted: cdc_ remembers how far the sink got.
    consumed = newest_consumed({}, 4990, [0])
    assert consumed == {0: 4990}
    assert sink_lag_violations({(TOPIC, 0): 9}, {(TOPIC, 0): 5000}, consumed) == []
    # Without cdc_ the same state is reported.
    assert sink_lag_violations({(TOPIC, 0): 9}, {(TOPIC, 0): 5000}, {}) != []


def test_newest_consumed_takes_the_max_of_raw_and_clean():
    assert newest_consumed({0: 100}, 80, [0]) == {0: 100}
    assert newest_consumed({0: 100}, 120, [0]) == {0: 120}
    assert newest_consumed({0: 100}, None, [0]) == {0: 100}


def test_clean_offset_is_ignored_for_a_multi_partition_topic():
    # cdc_ has no partition column: its offset cannot be attributed.
    assert newest_consumed({0: 10, 1: 20}, 999, [0, 1]) == {0: 10, 1: 20}


def test_clean_offset_sql_reads_the_clean_table():
    assert clean_offset_sql("payment_attempt", "test_abc123") == (
        'SELECT max(kafka_offset) FROM iceberg.test_abc123."cdc_payment_attempt"'
    )


def test_missing_topic_with_raw_table_fails():
    violations = sink_lag_violations({}, {}, {}, topic=TOPIC, topic_exists=False, raw_exists=True)
    assert violations == [f"{TOPIC}: topic does not exist but its _raw table does"]


def test_missing_topic_before_anything_was_written_is_fine():
    assert sink_lag_violations({}, {}, {}, topic=TOPIC, topic_exists=False, raw_exists=False) == []
