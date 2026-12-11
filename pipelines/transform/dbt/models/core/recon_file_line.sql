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

-- File side of reconciliation, one row per line of the current batches (spec Lát A §5.3).
-- Batch-level lines (payout, reserve_adjustment, fee_other) are not ranked: not_applicable.
WITH keyed AS (
  SELECT
    sl.connector,
    sl.file_name,
    sl.line_no,
    sl.settlement_date,
    sl.event_type,
    sl.external_ref,
    row_number() OVER (
      PARTITION BY sl.connector, sl.event_type, sl.external_ref
      ORDER BY sl.delivered_at ASC, sl.file_name ASC, sl.line_no ASC
    ) AS dup_rank
  FROM {{ ref('settlement_line') }} sl
  {% if is_incremental() %}
  INNER JOIN {{ ref('recon_affected_keys') }} ak
    ON sl.connector = ak.connector
   AND sl.event_type = ak.event_type
   AND sl.external_ref = ak.external_ref
  {% endif %}
  WHERE sl.event_type NOT IN ('payout', 'reserve_adjustment', 'fee_other')
    AND sl.external_ref IS NOT NULL
),

batch_level AS (
  SELECT
    sl.connector,
    sl.file_name,
    sl.line_no,
    sl.settlement_date,
    sl.event_type,
    sl.external_ref
  FROM {{ ref('settlement_line') }} sl
  WHERE sl.event_type IN ('payout', 'reserve_adjustment', 'fee_other')
  {% if is_incremental() %}
    -- Their status never changes: write a line once, again only if a correction put another
    -- line at the same (file_name, line_no). Stale ones go via the post_hook.
    AND NOT EXISTS (
      SELECT 1 FROM {{ this }} t
      WHERE t.file_name = sl.file_name AND t.line_no = sl.line_no
        AND t.event_type = sl.event_type
        AND t.external_ref IS NOT DISTINCT FROM sl.external_ref
        AND t.settlement_date = sl.settlement_date
    )
  {% endif %}
)

SELECT
  k.file_name,
  k.line_no,
  k.settlement_date,
  k.connector,
  k.event_type,
  k.external_ref,
  CASE
    WHEN k.dup_rank > 1 THEN 'duplicate'
    WHEN m.external_ref IS NULL THEN 'missing_internal'
    ELSE 'matched'
  END AS status,
  DATE '{{ reporting_date }}' AS as_of
FROM keyed k
LEFT JOIN {{ ref('money_event') }} m
  ON m.connector = k.connector
 AND m.event_type = k.event_type
 AND m.external_ref = k.external_ref

UNION ALL

SELECT
  b.file_name,
  b.line_no,
  b.settlement_date,
  b.connector,
  b.event_type,
  b.external_ref,
  'not_applicable' AS status,
  DATE '{{ reporting_date }}' AS as_of
FROM batch_level b
