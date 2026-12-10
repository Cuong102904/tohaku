"""Asset check SQL and the lag rule: pure functions, no stack needed."""

import pytest

from tohaku_lake.checks import (
    ALL_CHECKS,
    delete_has_payload_sql,
    duplicate_rate_sql,
    events_offset_sql,
    events_watermark_valid_sql,
    newest_consumed,
    raw_has_no_delete_files_sql,
    raw_offsets_sql,
    raw_to_events_lag_sql,
    sink_lag_violations,
)


def test_delete_has_payload_looks_in_events_for_deletes_without_key():
    sql = delete_has_payload_sql("payment_attempt")
    assert "is_deleted" in sql
    assert "attempt_id IS NULL OR merchant_id IS NULL" in sql
    assert 'FROM iceberg.events."payment_attempt"' in sql

    blk_sql = delete_has_payload_sql("blocklist")
    assert "merchant_id IS NULL OR fingerprint_id IS NULL" in blk_sql
    assert "profile_id" not in blk_sql


def test_raw_to_events_lag_compares_newest_raw_commit_with_newest_loaded_commit():
    sql = raw_to_events_lag_sql("payment_intent", "test_abc123_")
    assert 'SELECT max(committed_at) FROM iceberg.test_abc123_raw."payment_intent$snapshots"' in sql
    assert 'SELECT max(raw_committed_at) FROM iceberg.test_abc123_events."payment_intent"' in sql
    # Compaction writes "replace" snapshots that add no rows, so they never move the watermark;
    # counting them would turn the check red on any quiet table after the nightly optimize.
    assert "WHERE operation <> 'replace'" in sql


def test_events_watermark_valid_looks_up_the_watermark_in_snapshots():
    sql = events_watermark_valid_sql("payment_attempt", "test_abc123_")
    assert "ORDER BY raw_committed_at DESC LIMIT 1" in sql
    assert 'iceberg.test_abc123_events."payment_attempt"' in sql
    assert 'iceberg.test_abc123_raw."payment_attempt$snapshots"' in sql
    assert "snapshot_id =" in sql


def test_raw_has_no_delete_files_counts_non_data_files():
    sql = raw_has_no_delete_files_sql("payment_attempt", "test_abc123_")
    assert 'FROM iceberg.test_abc123_raw."payment_attempt$files"' in sql
    assert "content <> 0" in sql


def test_duplicate_rate_counts_events_and_stg_rows():
    sql = duplicate_rate_sql("payment_intent", "test_abc123_")
    assert 'FROM iceberg.test_abc123_events."payment_intent"' in sql
    assert 'FROM iceberg.test_abc123_core."stg_payment_intent"' in sql


def test_raw_offsets_groups_by_kafka_partition():
    sql = raw_offsets_sql("payment_attempt")
    assert '"_kafka".partition' in sql and 'max("_kafka".offset)' in sql
    assert 'FROM iceberg.raw."payment_attempt"' in sql
    assert "GROUP BY 1" in sql


def test_all_checks_registered():
    names = {spec.name for check in ALL_CHECKS for spec in check.check_specs}
    assert names == {
        "delete_has_payload",
        "raw_to_events_lag",
        "events_watermark_valid",
        "raw_has_no_delete_files",
        "duplicate_rate",
        "sink_lag",
        "raw_schema_matches_type_map",
        "landing_no_rejected_24h",
        "landing_fresh_ibis",
        "landing_fresh_kestrel",
        "landing_fresh_heron",
        "landing_fresh_bank_statement",
        "landing_fresh_fraud_reports",
        "landing_fresh_reference",
        "bank_batch_missing",
        "recon_incremental_matches_full_refresh",
    }
    assert len(ALL_CHECKS) == 16


def test_unknown_table_is_rejected():
    with pytest.raises(ValueError):
        delete_has_payload_sql("nonexistent_table")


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
    # An idle topic: raw has nothing newer (newest -1) and the group committed everything: fine.
    assert sink_lag_violations({(TOPIC, 0): 0}, {(TOPIC, 0): 5000}, {}, threshold=1000) == []


def test_clean_table_offset_keeps_an_idle_table_green():
    # raw has nothing for this partition, a few messages still uncommitted: events remembers how far the sink got.
    consumed = newest_consumed({}, 4990, [0])
    assert consumed == {0: 4990}
    assert sink_lag_violations({(TOPIC, 0): 9}, {(TOPIC, 0): 5000}, consumed) == []
    # Without events the same state is reported.
    assert sink_lag_violations({(TOPIC, 0): 9}, {(TOPIC, 0): 5000}, {}) != []


def test_newest_consumed_takes_the_max_of_raw_and_clean():
    assert newest_consumed({0: 100}, 80, [0]) == {0: 100}
    assert newest_consumed({0: 100}, 120, [0]) == {0: 120}
    assert newest_consumed({0: 100}, None, [0]) == {0: 100}


def test_clean_offset_is_ignored_for_a_multi_partition_topic():
    # cdc_ has no partition column: its offset cannot be attributed.
    assert newest_consumed({0: 10, 1: 20}, 999, [0, 1]) == {0: 10, 1: 20}


def test_events_offset_sql_reads_the_events_table():
    assert events_offset_sql("payment_attempt", "test_abc123_") == (
        'SELECT max(kafka_offset) FROM iceberg.test_abc123_events."payment_attempt"'
    )


def test_missing_topic_with_raw_table_fails():
    violations = sink_lag_violations({}, {}, {}, topic=TOPIC, topic_exists=False, raw_exists=True)
    assert violations == [f"{TOPIC}: topic does not exist but its raw table does"]


def test_missing_topic_before_anything_was_written_is_fine():
    assert sink_lag_violations({}, {}, {}, topic=TOPIC, topic_exists=False, raw_exists=False) == []


def test_schema_check_severity_follows_findings():
    from tohaku_lake.checks import schema_check_severity
    from tohaku_lake.schema_contract import Finding

    assert schema_check_severity([]) is None
    assert schema_check_severity([Finding("WARN", "c", "m")]).name == "WARN"
    both = [Finding("WARN", "c", "m"), Finding("ERROR", "d", "m")]
    assert schema_check_severity(both).name == "ERROR"


def test_newest_source_file_sql_filters_the_source():
    from tohaku_lake.checks import newest_source_file_sql
    from tohaku_lake.landing.contracts import CONTRACT_BY_SOURCE

    sql = newest_source_file_sql(CONTRACT_BY_SOURCE["kestrel"], "test_x_")
    assert "connector = 'kestrel'" in sql and "status = 'loaded'" in sql
    assert 'iceberg.test_x_raw."landing_file"' in sql
    assert "kind = 'bank_statement'" in newest_source_file_sql(CONTRACT_BY_SOURCE["bank_statement"])
