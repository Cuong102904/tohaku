{{ config(
    properties={
        'partitioning': "ARRAY['day(source_ts_ms)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
    post_hook="ALTER TABLE {{ this }} EXECUTE expire_snapshots(retention_threshold => '7d')",
) }}

{{ cdc_flatten(
    source('bronze_raw', 'cdc_payment_attempt_raw'),
    cdc_type_map('bronze_raw', 'cdc_payment_attempt_raw'),
    ['attempt_id', 'merchant_id'],
) }}
