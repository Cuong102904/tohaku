{{ config(
    properties={
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
) }}

{{ events_load(source('raw', 'gateway_status_map'), cdc_type_map('raw', 'gateway_status_map')) }}
