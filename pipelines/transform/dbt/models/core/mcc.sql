{{ config(
    materialized='table',
    on_table_exists='replace',
) }}

WITH mcc_hashes AS (
  SELECT DISTINCT file_hash
  FROM {{ source('raw', 'ref_mcc') }}
),

latest_snapshot AS (
  SELECT
    lf.file_hash,
    lf.delivered_at
  FROM {{ source('raw', 'landing_file') }} lf
  INNER JOIN mcc_hashes mh
    ON lf.file_hash = mh.file_hash
  WHERE lf.kind = 'reference'
    AND lf.status = 'loaded'
    AND lf.connector = 'ref_mcc'
  ORDER BY lf.delivered_at DESC, lf.ingested_at DESC, lf.file_hash DESC
  LIMIT 1
),

latest_ingest AS (
  SELECT
    r.file_hash,
    MAX(r.ingested_at) AS ingested_at
  FROM {{ source('raw', 'ref_mcc') }} r
  INNER JOIN latest_snapshot s
    ON r.file_hash = s.file_hash
  GROUP BY r.file_hash
)

SELECT
  r.mcc,
  r.description,
  r.mcc_group,
  r.data_origin,
  s.delivered_at
FROM {{ source('raw', 'ref_mcc') }} r
INNER JOIN latest_snapshot s
  ON r.file_hash = s.file_hash
INNER JOIN latest_ingest i
  ON r.file_hash = i.file_hash
 AND r.ingested_at = i.ingested_at
