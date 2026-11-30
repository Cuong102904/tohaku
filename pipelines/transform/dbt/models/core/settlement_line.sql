{{ config(
    materialized='table',
    on_table_exists='replace',
    tags=['recon'],
) }}

{%- set _ = require_as_of() -%}

SELECT
  connector,
  settlement_date,
  batch_id,
  part,
  event_type,
  external_ref,
  gross_minor,
  currency,
  fee_total_minor,
  net_minor,
  file_name,
  line_no,
  delivered_at
FROM {{ ref('stg_ibis_settlement_line') }}
