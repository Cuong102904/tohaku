{{ config(
    materialized='table',
    on_table_exists='replace',
    tags=['recon'],
) }}

{%- set _ = require_as_of() -%}

-- Contract v2 (spec 2026-12-10 Lát A §5.1): column order is the contract; Lát B adds one
-- UNION ALL branch per connector staging model (Ibis, Kestrel, Heron) with exactly these columns.
SELECT
  connector,
  settlement_date,
  batch_id,
  part,
  event_type,
  external_ref,
  parent_ref,
  merchant_ref,
  source_line_id,
  gross_minor,
  currency,
  fee_total_minor,
  fee_interchange_minor,
  fee_scheme_minor,
  fee_markup_minor,
  fee_currency,
  net_minor,
  net_currency,
  fx_rate,
  file_name,
  line_no,
  delivered_at
FROM {{ ref('stg_ibis_settlement_line') }}
WHERE event_type IS NOT NULL
UNION ALL
SELECT
  connector,
  settlement_date,
  batch_id,
  part,
  event_type,
  external_ref,
  parent_ref,
  merchant_ref,
  source_line_id,
  gross_minor,
  currency,
  fee_total_minor,
  fee_interchange_minor,
  fee_scheme_minor,
  fee_markup_minor,
  fee_currency,
  net_minor,
  net_currency,
  fx_rate,
  file_name,
  line_no,
  delivered_at
FROM {{ ref('stg_kestrel_settlement_line') }}
WHERE event_type IS NOT NULL
UNION ALL
SELECT
  connector,
  settlement_date,
  batch_id,
  part,
  event_type,
  external_ref,
  parent_ref,
  merchant_ref,
  source_line_id,
  gross_minor,
  currency,
  fee_total_minor,
  fee_interchange_minor,
  fee_scheme_minor,
  fee_markup_minor,
  fee_currency,
  net_minor,
  net_currency,
  fx_rate,
  file_name,
  line_no,
  delivered_at
FROM {{ ref('stg_heron_settlement_line') }}
WHERE event_type IS NOT NULL
