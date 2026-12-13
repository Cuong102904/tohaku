{#- One row per transaction-level line of core.recon_file_line (matched, missing_internal, duplicate),
    with amount, currency, delivery date and VND (spec 2026-12-13-recon-analytics §5.2). Batch-level
    lines (not_applicable) are left out. A file-only line has no settlement due date: its age counts
    from the VN day the file was delivered. VND uses the rate of the line's settlement_date. -#}
{{ config(
    materialized='table',
    on_table_exists='replace',
    properties={
        'partitioning': "ARRAY['month(settlement_date)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
    tags=['recon_mart'],
) }}

{%- set report_date = require_as_of() -%}

WITH lines AS (
  SELECT
    fl.file_name,
    fl.line_no,
    fl.connector,
    fl.event_type,
    fl.external_ref,
    fl.settlement_date,
    CAST(sl.delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) AS delivered_date_vn,
    fl.status,
    abs(sl.gross_minor) AS gross_minor,
    sl.currency,
    fl.as_of AS last_evaluated_on
  FROM {{ ref('recon_file_line') }} fl
  INNER JOIN {{ ref('settlement_line') }} sl
    ON sl.file_name = fl.file_name
   AND sl.line_no = fl.line_no
  WHERE fl.status IN ('matched', 'missing_internal', 'duplicate')
)

SELECT
  file_name,
  line_no,
  connector,
  event_type,
  external_ref,
  settlement_date,
  delivered_date_vn,
  status,
  gross_minor,
  currency,
  {{ recon_to_vnd('gross_minor', 'currency', 'settlement_date') }} AS gross_vnd,
  CASE WHEN status <> 'matched' THEN date_diff('day', delivered_date_vn, DATE '{{ report_date }}') END AS age_days,
  DATE '{{ report_date }}' AS report_date,
  last_evaluated_on
FROM lines
