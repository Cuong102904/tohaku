-- depends_on: {{ ref('recon_run_input') }}
{{ config(
    materialized='table',
    on_table_exists='replace',
    tags=['recon'],
) }}

{%- set reporting_date = require_as_of() -%}
{%- set ctx = fromjson(recon_load_run_context()) -%}

-- Only v2 snapshots (spec 2026-12-10 Lát A §3.3): rows of v1 files have no pricing_model, and the
-- parser now rejects v1 headers, so a v1 snapshot can only be an old row in the append-only raw table.
WITH cost_hashes AS (
  SELECT DISTINCT file_hash
  FROM {{ source('raw', 'ref_connector_cost') }}
  WHERE pricing_model IS NOT NULL
),

latest_snapshot AS (
  SELECT
    lf.file_hash,
    lf.delivered_at
  FROM {{ source('raw', 'landing_file') }} lf
  INNER JOIN cost_hashes ch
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
  FROM {{ source('raw', 'ref_connector_cost') }} r
  INNER JOIN latest_snapshot s
    ON r.file_hash = s.file_hash
  GROUP BY r.file_hash
)

SELECT
  r.connector,
  r.card_scheme,
  NULLIF(r.region_type, '') AS region_type,
  NULLIF(r.card_funding, '') AS card_funding,
  r.pricing_model,
  CAST(r.expected_fee_pct AS decimal(9, 4)) AS expected_fee_pct,
  CAST(NULLIF(r.interchange_pct, '') AS decimal(9, 4)) AS interchange_pct,
  CAST(NULLIF(r.scheme_fee_pct, '') AS decimal(9, 4)) AS scheme_fee_pct,
  CAST(NULLIF(r.markup_pct, '') AS decimal(9, 4)) AS markup_pct,
  CAST(r.expected_fixed_fee_minor AS bigint) AS expected_fixed_fee_minor,
  CAST(r.fx_fee_pct AS decimal(9, 4)) AS fx_fee_pct,
  CAST(r.chargeback_fee_minor AS bigint) AS chargeback_fee_minor,
  r.currency,
  CAST(r.settlement_delay_days AS integer) AS settlement_delay_days,
  CAST(r.new_merchant_delay_days AS integer) AS new_merchant_delay_days,
  r.day_cutoff_tz,
  CAST(r.effective_from AS date) AS effective_from,
  CAST(NULLIF(r.effective_to, '') AS date) AS effective_to,
  r.data_origin,
  s.delivered_at
FROM {{ source('raw', 'ref_connector_cost') }} r
INNER JOIN latest_snapshot s
  ON r.file_hash = s.file_hash
INNER JOIN latest_ingest i
  ON r.file_hash = i.file_hash
 AND r.ingested_at = i.ingested_at
