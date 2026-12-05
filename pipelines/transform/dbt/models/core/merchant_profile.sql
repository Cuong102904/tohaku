{{ config(
    materialized='table',
    on_table_exists='replace',
) }}

WITH profile_hashes AS (
  SELECT DISTINCT file_hash
  FROM {{ source('raw', 'ref_merchant_profile') }}
),

latest_snapshot AS (
  SELECT
    lf.file_hash,
    lf.delivered_at
  FROM {{ source('raw', 'landing_file') }} lf
  INNER JOIN profile_hashes ph
    ON lf.file_hash = ph.file_hash
  WHERE lf.kind = 'reference'
    AND lf.status = 'loaded'
    AND lf.connector = 'ref_merchant_profile'
  ORDER BY lf.delivered_at DESC, lf.ingested_at DESC, lf.file_hash DESC
  LIMIT 1
),

latest_ingest AS (
  SELECT
    r.file_hash,
    MAX(r.ingested_at) AS ingested_at
  FROM {{ source('raw', 'ref_merchant_profile') }} r
  INNER JOIN latest_snapshot s
    ON r.file_hash = s.file_hash
  GROUP BY r.file_hash
)

SELECT
  r.merchant_id,
  r.display_name,
  r.mcc,
  r.segment,
  CAST(r.onboarded_on AS date) AS onboarded_on,
  CAST(r.is_test AS boolean) AS is_test,
  CAST(r.effective_from AS date) AS effective_from,
  CAST(NULLIF(r.effective_to, '') AS date) AS effective_to,
  r.data_origin,
  s.delivered_at
FROM {{ source('raw', 'ref_merchant_profile') }} r
INNER JOIN latest_snapshot s
  ON r.file_hash = s.file_hash
INNER JOIN latest_ingest i
  ON r.file_hash = i.file_hash
 AND r.ingested_at = i.ingested_at
