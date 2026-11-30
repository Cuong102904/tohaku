-- depends_on: {{ ref('recon_affected_keys') }}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['connector', 'connector_transaction_id'],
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

WITH target_captures AS (
  SELECT c.*
  FROM {{ ref('recon_capture_event') }} c
  {% if is_incremental() %}
  INNER JOIN {{ ref('recon_affected_keys') }} ak
    ON c.connector = ak.connector
   AND c.connector_transaction_id = ak.external_ref
  {% endif %}
),

first_settled_line AS (
  SELECT
    connector,
    external_ref,
    gross_minor,
    currency,
    fee_total_minor
  FROM (
    SELECT
      sl.connector,
      sl.external_ref,
      sl.gross_minor,
      sl.currency,
      sl.fee_total_minor,
      row_number() OVER (
        PARTITION BY sl.connector, sl.external_ref
        ORDER BY sl.delivered_at ASC, sl.file_name ASC, sl.line_no ASC
      ) AS match_rank
    FROM {{ ref('settlement_line') }} sl
    WHERE sl.event_type = 'settled'
      AND sl.external_ref IS NOT NULL
  )
  WHERE match_rank = 1
)

SELECT
  c.connector,
  c.connector_transaction_id,
  c.event_date_vn,
  c.due_date,
  c.gross_minor,
  c.expected_fee_minor,
  CASE WHEN sl.external_ref IS NOT NULL THEN sl.gross_minor ELSE CAST(NULL AS bigint) END AS file_gross_minor,
  CASE WHEN sl.external_ref IS NOT NULL THEN sl.fee_total_minor ELSE CAST(NULL AS bigint) END AS file_fee_minor,
  CASE
    WHEN sl.external_ref IS NULL AND DATE '{{ reporting_date }}' <= c.due_date THEN 'pending'
    WHEN sl.external_ref IS NULL THEN 'missing_in_file'
    WHEN sl.gross_minor = c.gross_minor
     AND sl.currency = c.currency
     AND sl.fee_total_minor = c.expected_fee_minor THEN 'matched'
    ELSE 'matched_with_diff'
  END AS status,
  CASE
    WHEN sl.external_ref IS NULL THEN CAST(NULL AS varchar)
    WHEN (sl.gross_minor <> c.gross_minor OR sl.currency <> c.currency)
     AND sl.fee_total_minor <> c.expected_fee_minor THEN 'both'
    WHEN (sl.gross_minor <> c.gross_minor OR sl.currency <> c.currency) THEN 'amount'
    WHEN sl.fee_total_minor <> c.expected_fee_minor THEN 'fee'
    ELSE CAST(NULL AS varchar)
  END AS diff_type,
  DATE '{{ reporting_date }}' AS as_of
FROM target_captures c
LEFT JOIN first_settled_line sl
  ON sl.connector = c.connector
 AND sl.external_ref = c.connector_transaction_id
