{{ config(
    properties={
        'partitioning': "ARRAY['day(source_ts_ms)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
) }}

{{ cdc_flatten(
    source('bronze_raw', 'cdc_payment_intent_raw'),
    cdc_type_map('bronze_raw', 'cdc_payment_intent_raw'),
    ['payment_id', 'merchant_id'],
) }}
