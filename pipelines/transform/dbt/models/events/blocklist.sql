{{ config(
    properties={
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
) }}

{{ events_load(source('raw', 'blocklist'), cdc_type_map('raw', 'blocklist')) }}
