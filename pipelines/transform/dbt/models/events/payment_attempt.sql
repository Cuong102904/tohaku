{{ config(
    properties={
        'partitioning': "ARRAY['day(source_ts)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
) }}

{{ events_load(source('raw', 'payment_attempt'), cdc_type_map('raw', 'payment_attempt')) }}
