{{ config(materialized='view', tags=['recon']) }}

{%- set _ = require_as_of() -%}

-- Valid lines of current batches that settlement_line cannot classify (spec Lát A §5.1).
-- Stateless view, so it is exempt from the two-run test (AGENTS.md rule 7).
SELECT
  connector,
  settlement_date,
  batch_id,
  part,
  event_code,
  external_ref,
  gross_minor,
  currency,
  file_name,
  line_no,
  delivered_at,
  'unknown_event_code' AS reject_reason
FROM {{ ref('stg_ibis_settlement_line') }}
WHERE event_type IS NULL
UNION ALL
SELECT
  connector,
  settlement_date,
  batch_id,
  part,
  event_code,
  external_ref,
  gross_minor,
  currency,
  file_name,
  line_no,
  delivered_at,
  'unknown_event_code' AS reject_reason
FROM {{ ref('stg_kestrel_settlement_line') }}
WHERE event_type IS NULL
UNION ALL
SELECT
  connector,
  settlement_date,
  batch_id,
  part,
  event_code,
  external_ref,
  gross_minor,
  currency,
  file_name,
  line_no,
  delivered_at,
  'unknown_event_code' AS reject_reason
FROM {{ ref('stg_heron_settlement_line') }}
WHERE event_type IS NULL
