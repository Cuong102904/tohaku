{#- Current state of every payment attempt: one row per (attempt_id, merchant_id), incremental
    (spec 2026-12-10-perf-analytics, section 5.0). Reads events.payment_attempt directly, never the
    full-history window of stg_payment_attempt.

    Winner of a key: highest source_lsn; a tie goes to the version delivered first (kafka_ts, kafka_offset),
    like cdc_dedup. A delete (is_deleted) is kept as a tombstone row; consumers filter it.
    Watermark: last_raw_committed_at, the newest raw commit seen for the key (Iceberg snapshot ids are not
    monotonic, events_load.sql also orders by committed_at). The boundary is read again (>=); merge is
    idempotent. A NULL watermark (empty target) reads everything. Not self-healing: repair with --full-refresh. -#}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['attempt_id', 'merchant_id'],
    on_table_exists='replace',
    properties={
        'partitioning': "ARRAY['month(created_at)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
    },
    tags=['perf'],
) }}

{% set cols = [
  'attempt_id', 'merchant_id', 'payment_id', 'connector', 'merchant_connector_id', 'status', 'amount',
  'currency', 'created_at', 'modified_at', 'authentication_type', 'retry_type', 'payment_method',
  'card_network', 'error_code', 'unified_code', 'is_deleted', 'source_lsn', 'kafka_ts', 'kafka_offset',
] %}
{{ current_state_of(
    source_relation=ref('payment_attempt'),
    key_columns=['attempt_id', 'merchant_id'],
    columns=cols,
) }}
