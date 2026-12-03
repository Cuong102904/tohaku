{{ config(
    properties={
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
) }}

{{ events_load(source('raw', 'business_profile'), cdc_type_map('raw', 'business_profile')) }}
