-- depends_on: {{ ref('recon_affected_keys') }}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['connector', 'event_type', 'external_ref'],
    on_table_exists='replace',
    properties={
        'partitioning': "ARRAY['month(due_date)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
    tags=['recon'],
) }}

{%- set reporting_date = require_as_of() -%}

-- Internal side of reconciliation: one row per money event, keyed
-- (connector, event_type, external_ref) (decisions/011, spec 2026-12-10 Lát A §5.3).
WITH target_events AS (
  SELECT m.*
  FROM {{ ref('money_event') }} m
  {% if is_incremental() %}
  INNER JOIN {{ ref('recon_affected_keys') }} ak
    ON m.connector = ak.connector
   AND m.event_type = ak.event_type
   AND m.external_ref = ak.external_ref
  {% endif %}
),

first_line AS (
  SELECT
    connector,
    event_type,
    external_ref,
    gross_minor,
    currency,
    fee_total_minor
  FROM (
    SELECT
      sl.connector,
      sl.event_type,
      sl.external_ref,
      sl.gross_minor,
      sl.currency,
      sl.fee_total_minor,
      row_number() OVER (
        PARTITION BY sl.connector, sl.event_type, sl.external_ref
        ORDER BY sl.delivered_at ASC, sl.file_name ASC, sl.line_no ASC
      ) AS match_rank
    FROM {{ ref('settlement_line') }} sl
    WHERE sl.external_ref IS NOT NULL
  )
  WHERE match_rank = 1
)

SELECT
  e.connector,
  e.event_type,
  e.external_ref,
  e.parent_ref,
  e.event_date_vn,
  e.due_date,
  e.amount_minor AS gross_minor,
  e.expected_fee_minor,
  CASE WHEN sl.external_ref IS NOT NULL THEN sl.gross_minor ELSE CAST(NULL AS bigint) END AS file_gross_minor,
  CASE WHEN sl.external_ref IS NOT NULL THEN sl.fee_total_minor ELSE CAST(NULL AS bigint) END AS file_fee_minor,
  CASE
    WHEN sl.external_ref IS NULL AND DATE '{{ reporting_date }}' <= e.due_date THEN 'pending'
    WHEN sl.external_ref IS NULL THEN 'missing_in_file'
    WHEN sl.gross_minor = e.amount_minor
     AND sl.currency = e.currency
     AND sl.fee_total_minor = e.expected_fee_minor THEN 'matched'
    ELSE 'matched_with_diff'
  END AS status,
  CASE
    WHEN sl.external_ref IS NULL THEN CAST(NULL AS varchar)
    WHEN (sl.gross_minor <> e.amount_minor OR sl.currency <> e.currency)
     AND sl.fee_total_minor <> e.expected_fee_minor THEN 'both'
    WHEN (sl.gross_minor <> e.amount_minor OR sl.currency <> e.currency) THEN 'amount'
    WHEN sl.fee_total_minor <> e.expected_fee_minor THEN 'fee'
    ELSE CAST(NULL AS varchar)
  END AS diff_type,
  DATE '{{ reporting_date }}' AS as_of
FROM target_events e
LEFT JOIN first_line sl
  ON sl.connector = e.connector
 AND sl.event_type = e.event_type
 AND sl.external_ref = e.external_ref
