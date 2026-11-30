-- depends_on: {{ ref('recon_affected_keys') }}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['file_name', 'line_no'],
    on_table_exists='replace',
    post_hook="{{ cleanup_stale_recon_file_lines() }}",
    properties={
        'partitioning': "ARRAY['month(settlement_date)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
    tags=['recon'],
) }}

{%- set reporting_date = require_as_of() -%}

WITH ranked_settled AS (
  SELECT
    sl.connector,
    sl.file_name,
    sl.line_no,
    sl.settlement_date,
    sl.external_ref,
    row_number() OVER (
      PARTITION BY sl.connector, sl.external_ref
      ORDER BY sl.delivered_at ASC, sl.file_name ASC, sl.line_no ASC
    ) AS dup_rank
  FROM {{ ref('settlement_line') }} sl
  {% if is_incremental() %}
  INNER JOIN {{ ref('recon_affected_keys') }} ak
    ON sl.connector = ak.connector
   AND sl.external_ref = ak.external_ref
  {% endif %}
  WHERE sl.event_type = 'settled'
    AND sl.external_ref IS NOT NULL
)

SELECT
  r.file_name,
  r.line_no,
  r.settlement_date,
  r.external_ref,
  CASE
    WHEN r.dup_rank > 1 THEN 'duplicate'
    WHEN c.connector_transaction_id IS NULL THEN 'missing_internal'
    ELSE 'matched'
  END AS status,
  DATE '{{ reporting_date }}' AS as_of
FROM ranked_settled r
LEFT JOIN {{ ref('recon_capture_event') }} c
  ON c.connector = r.connector
 AND c.connector_transaction_id = r.external_ref
