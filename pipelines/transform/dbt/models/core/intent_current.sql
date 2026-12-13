{#- Current state of every payment intent: one row per (payment_id, merchant_id), incremental. Same rules
    as attempt_current (see there). -#}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['payment_id', 'merchant_id'],
    on_table_exists='replace',
    properties={
        'partitioning': "ARRAY['month(created_at)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
    },
    tags=['perf'],
) }}

{% set cols = [
  'payment_id', 'merchant_id', 'status', 'amount', 'currency', 'created_at', 'modified_at',
  'attempt_count', 'session_expiry', 'is_deleted', 'source_lsn', 'kafka_ts', 'kafka_offset',
] %}
{{ current_state_of(
    source_relation=ref('payment_intent'),
    key_columns=['payment_id', 'merchant_id'],
    columns=cols,
) }}
