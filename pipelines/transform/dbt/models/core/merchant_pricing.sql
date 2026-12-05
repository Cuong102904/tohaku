{{ config(
    materialized='table',
    on_table_exists='replace',
) }}

WITH pricing_hashes AS (
  SELECT DISTINCT file_hash
  FROM {{ source('raw', 'ref_merchant_pricing') }}
),

latest_snapshot AS (
  SELECT
    lf.file_hash,
    lf.delivered_at
  FROM {{ source('raw', 'landing_file') }} lf
  INNER JOIN pricing_hashes ph
    ON lf.file_hash = ph.file_hash
  WHERE lf.kind = 'reference'
    AND lf.status = 'loaded'
    AND lf.connector = 'ref_merchant_pricing'
  ORDER BY lf.delivered_at DESC, lf.ingested_at DESC, lf.file_hash DESC
  LIMIT 1
),

latest_ingest AS (
  SELECT
    r.file_hash,
    MAX(r.ingested_at) AS ingested_at
  FROM {{ source('raw', 'ref_merchant_pricing') }} r
  INNER JOIN latest_snapshot s
    ON r.file_hash = s.file_hash
  GROUP BY r.file_hash
)

SELECT
  r.merchant_id,
  r.card_scheme,
  r.region_type,
  NULLIF(r.card_funding, '') AS card_funding,
  r.pricing_model,
  CAST(r.blended_pct AS decimal(9, 4)) AS blended_pct,
  CAST(r.fixed_fee_minor AS bigint) AS fixed_fee_minor,
  r.currency,
  CAST(r.fx_surcharge_pct AS decimal(9, 4)) AS fx_surcharge_pct,
  CAST(r.chargeback_fee_minor AS bigint) AS chargeback_fee_minor,
  CAST(r.refund_mdr_returned AS boolean) AS refund_mdr_returned,
  CAST(r.effective_from AS date) AS effective_from,
  CAST(NULLIF(r.effective_to, '') AS date) AS effective_to,
  r.data_origin,
  s.delivered_at
FROM {{ source('raw', 'ref_merchant_pricing') }} r
INNER JOIN latest_snapshot s
  ON r.file_hash = s.file_hash
INNER JOIN latest_ingest i
  ON r.file_hash = i.file_hash
 AND r.ingested_at = i.ingested_at
