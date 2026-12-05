{{ config(
    materialized='table',
    on_table_exists='replace',
) }}

WITH loaded_files AS (
  SELECT
    lf.file_hash,
    lf.delivered_at,
    lf.ingested_at AS file_ingested_at
  FROM {{ source('raw', 'landing_file') }} lf
  WHERE lf.kind = 'reference'
    AND lf.status = 'loaded'
    AND lf.connector = 'ref_fx_rate'
),

latest_ingest AS (
  SELECT
    r.file_hash,
    MAX(r.ingested_at) AS ingested_at
  FROM {{ source('raw', 'ref_fx_rate') }} r
  INNER JOIN loaded_files lf
    ON r.file_hash = lf.file_hash
  GROUP BY r.file_hash
),

ranked AS (
  SELECT
    CAST(r.rate_date AS date) AS rate_date,
    r.base_currency,
    r.quote_currency,
    CAST(r.rate AS decimal(18, 4)) AS rate,
    r.source,
    r.data_origin,
    lf.delivered_at,
    ROW_NUMBER() OVER (
      PARTITION BY CAST(r.rate_date AS date), r.base_currency, r.quote_currency
      ORDER BY lf.delivered_at DESC, i.ingested_at DESC, r.file_hash DESC
    ) AS rn
  FROM {{ source('raw', 'ref_fx_rate') }} r
  INNER JOIN loaded_files lf
    ON r.file_hash = lf.file_hash
  INNER JOIN latest_ingest i
    ON r.file_hash = i.file_hash
   AND r.ingested_at = i.ingested_at
)

SELECT
  rate_date,
  base_currency,
  quote_currency,
  rate,
  source,
  data_origin,
  delivered_at
FROM ranked
WHERE rn = 1
