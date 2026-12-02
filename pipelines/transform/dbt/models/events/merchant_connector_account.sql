{{ config(
    properties={
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
) }}

{{ events_load(source('raw', 'merchant_connector_account'), cdc_type_map('raw', 'merchant_connector_account')) }}
