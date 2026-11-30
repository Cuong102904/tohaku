-- depends_on: {{ ref('recon_run_input') }}
{{ config(
    materialized='table',
    on_table_exists='replace',
    tags=['recon'],
) }}

{%- set reporting_date = require_as_of() -%}
{%- set ctx = fromjson(recon_load_run_context()) -%}

WITH calendar_hashes AS (
  SELECT DISTINCT file_hash
  FROM {{ source('raw', 'ref_business_calendar') }}
),

latest_snapshot AS (
  SELECT
    lf.file_hash,
    lf.delivered_at
  FROM {{ source('raw', 'landing_file') }} lf
  INNER JOIN calendar_hashes ch
    ON lf.file_hash = ch.file_hash
  WHERE lf.kind = 'reference'
    AND lf.status = 'loaded'
    AND CAST(lf.delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) <= DATE '{{ reporting_date }}'
    {% if ctx.get('ready') and ctx.get('ingested_at_max') is not none %}
    AND lf.ingested_at <= CAST('{{ ctx.ingested_at_max }}' AS timestamp(6) with time zone)
    {% endif %}
  ORDER BY lf.delivered_at DESC, lf.ingested_at DESC, lf.file_hash DESC
  LIMIT 1
),

latest_ingest AS (
  SELECT
    r.file_hash,
    MAX(r.ingested_at) AS ingested_at
  FROM {{ source('raw', 'ref_business_calendar') }} r
  INNER JOIN latest_snapshot s
    ON r.file_hash = s.file_hash
  GROUP BY r.file_hash
)

SELECT
  CAST(r."date" AS date) AS "date",
  CAST(r.is_business_day AS boolean) AS is_business_day,
  NULLIF(r.holiday_name, '') AS holiday_name,
  r.data_origin,
  s.delivered_at
FROM {{ source('raw', 'ref_business_calendar') }} r
INNER JOIN latest_snapshot s
  ON r.file_hash = s.file_hash
INNER JOIN latest_ingest i
  ON r.file_hash = i.file_hash
 AND r.ingested_at = i.ingested_at
