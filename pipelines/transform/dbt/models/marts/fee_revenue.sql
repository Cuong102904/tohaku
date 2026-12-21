-- depends_on: {{ ref('recon_run_input') }}
-- depends_on: {{ ref('stg_payment_attempt') }}
-- depends_on: {{ ref('stg_captures') }}
-- depends_on: {{ ref('stg_merchant_connector_account') }}
-- depends_on: {{ ref('merchant_profile') }}
-- depends_on: {{ ref('merchant_pricing') }}
{#- MDR fee revenue per qualified captured event (KPI-FEE-01, docs/06-fee-margin-rules.md).
    Rebuilt in full on every run, sharing the exact capture-scope contract and watermark cut-offs
    with fee_cost so (connector, connector_transaction_id) is in 1-to-1 parity.
    MDR and FX surcharge are kept unrounded as decimal(38, 6) per event and rounded half-up once
    per daily group in fee_margin_daily. -#}
{{ config(
    materialized='table',
    on_table_exists='replace',
    properties={
        'partitioning': "ARRAY['month(event_date_vn)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
    tags=['fee'],
) }}

{% set reporting_date = require_as_of() %}
{% set stg_attempt_rel = load_relation(ref('stg_payment_attempt')) if execute else none %}
{% set stg_captures_rel = load_relation(ref('stg_captures')) if execute else none %}
{% set stg_mca_rel = load_relation(ref('stg_merchant_connector_account')) if execute else none %}
{% set pricing_rel = load_relation(ref('merchant_pricing')) if execute else none %}

{% if execute and stg_attempt_rel is none %}
SELECT
  CAST(NULL AS varchar) AS attempt_id,
  CAST(NULL AS varchar) AS connector,
  CAST(NULL AS varchar) AS connector_transaction_id,
  CAST(NULL AS varchar) AS external_ref,
  CAST(NULL AS varchar) AS parent_ref,
  CAST(NULL AS varchar) AS merchant_id,
  CAST(NULL AS varchar) AS card_network,
  CAST(NULL AS varchar) AS card_funding,
  CAST(NULL AS varchar) AS region_type,
  CAST(NULL AS varchar) AS currency,
  CAST(NULL AS bigint) AS gross_minor,
  CAST(NULL AS date) AS event_date_vn,
  CAST(NULL AS varchar) AS pricing_status,
  CAST(NULL AS decimal(9, 4)) AS blended_pct,
  CAST(NULL AS bigint) AS fixed_fee_minor,
  CAST(NULL AS decimal(9, 4)) AS fx_surcharge_pct,
  CAST(NULL AS decimal(38, 6)) AS mdr_fee_decimal,
  CAST(NULL AS decimal(38, 6)) AS fx_surcharge_decimal,
  CAST(NULL AS decimal(38, 6)) AS revenue_decimal,
  CAST(NULL AS date) AS as_of
WHERE false
{% else %}
{% set ctx = fromjson(recon_load_run_context()) %}
{% set attempt_lsn_max = ctx.get('source_lsn_max') %}
{% set captures_lsn_max = ctx.get('captures_lsn_max') %}
{% if not ctx.get('ready') %}
  {% set attempt_lsn_filter = '' %}
  {% set captures_lsn_filter = '' %}
{% else %}
  {% set attempt_lsn_filter = "AND a.source_lsn <= " ~ attempt_lsn_max if attempt_lsn_max is not none else "AND false" %}
  {% set captures_lsn_filter = "AND c.source_lsn <= " ~ captures_lsn_max if captures_lsn_max is not none else "AND false" %}
{% endif %}

WITH
{{ fee_qualified_captures_ctes(stg_mca_rel, stg_captures_rel, attempt_lsn_filter, captures_lsn_filter) }},

active_pricing AS (
  {% if not execute or pricing_rel is not none %}
  SELECT
    merchant_id,
    card_scheme,
    region_type,
    card_funding,
    pricing_model,
    blended_pct,
    fixed_fee_minor,
    currency,
    fx_surcharge_pct,
    effective_from,
    effective_to
  FROM {{ ref('merchant_pricing') }}
  {% else %}
  SELECT
    CAST(NULL AS varchar) AS merchant_id,
    CAST(NULL AS varchar) AS card_scheme,
    CAST(NULL AS varchar) AS region_type,
    CAST(NULL AS varchar) AS card_funding,
    CAST(NULL AS varchar) AS pricing_model,
    CAST(NULL AS decimal(9, 4)) AS blended_pct,
    CAST(NULL AS bigint) AS fixed_fee_minor,
    CAST(NULL AS varchar) AS currency,
    CAST(NULL AS decimal(9, 4)) AS fx_surcharge_pct,
    CAST(NULL AS date) AS effective_from,
    CAST(NULL AS date) AS effective_to
  WHERE false
  {% endif %}
),

matched_pricing AS (
  -- Specificity match: NULL card_funding is a wildcard (exact card_funding wins over NULL).
  -- Never use IS NOT DISTINCT FROM here because wildcard NULL rows must match credit/debit attempts.
  SELECT *
  FROM (
    SELECT
      c.*,
      mp.blended_pct,
      mp.fixed_fee_minor,
      mp.fx_surcharge_pct,
      row_number() OVER (
        PARTITION BY c.connector, c.connector_transaction_id
        ORDER BY
          CASE WHEN mp.card_funding IS NOT NULL THEN 1 ELSE 0 END DESC,
          mp.effective_from DESC NULLS LAST
      ) AS pricing_rank
    FROM real_merchants c
    LEFT JOIN active_pricing mp
      ON mp.merchant_id = c.merchant_id
     AND mp.card_scheme = c.card_network
     AND mp.region_type = c.region_type
     AND mp.currency = c.currency
     AND mp.pricing_model = 'BLENDED'
     AND (mp.card_funding IS NULL OR mp.card_funding = c.card_funding)
     AND mp.effective_from <= c.event_date_vn
     AND (mp.effective_to IS NULL OR c.event_date_vn < mp.effective_to)
  )
  WHERE pricing_rank = 1
),

classified AS (
  SELECT
    m.*,
    CASE
      WHEN COALESCE(NULLIF(m.payment_method, ''), 'card') <> 'card' OR m.card_network IS NULL THEN 'non_card'
      WHEN m.region_type IS NULL THEN 'missing_region'
      WHEN m.blended_pct IS NULL THEN 'missing_tariff'
      ELSE 'matched'
    END AS pricing_status
  FROM matched_pricing m
),

calculated AS (
  SELECT
    c.attempt_id,
    c.connector,
    c.connector_transaction_id,
    c.external_ref,
    c.parent_ref,
    c.merchant_id,
    c.card_network,
    c.card_funding,
    c.region_type,
    c.currency,
    c.gross_minor,
    c.event_date_vn,
    c.pricing_status,
    CASE WHEN c.pricing_status = 'matched' THEN c.blended_pct END AS blended_pct,
    CASE WHEN c.pricing_status = 'matched' THEN c.fixed_fee_minor END AS fixed_fee_minor,
    CASE
      WHEN c.pricing_status = 'matched' THEN COALESCE(c.fx_surcharge_pct, CAST(0 AS decimal(9, 4)))
    END AS fx_surcharge_pct,
    CASE
      WHEN c.pricing_status = 'matched'
      THEN CAST({{ fee_decimal('c.gross_minor', 'c.blended_pct', 'c.fixed_fee_minor') }} AS decimal(38, 6))
      ELSE CAST(NULL AS decimal(38, 6))
    END AS mdr_fee_decimal,
    CASE
      WHEN c.pricing_status = 'matched' AND c.currency <> 'VND'
      THEN CAST({{ fee_decimal('c.gross_minor', "COALESCE(c.fx_surcharge_pct, DECIMAL '0')", '0') }} AS decimal(38, 6))
      WHEN c.pricing_status = 'matched' AND c.currency = 'VND'
      THEN CAST(0 AS decimal(38, 6))
      ELSE CAST(NULL AS decimal(38, 6))
    END AS fx_surcharge_decimal
  FROM classified c
)

SELECT
  attempt_id,
  connector,
  connector_transaction_id,
  external_ref,
  parent_ref,
  merchant_id,
  card_network,
  card_funding,
  region_type,
  currency,
  gross_minor,
  event_date_vn,
  pricing_status,
  blended_pct,
  fixed_fee_minor,
  fx_surcharge_pct,
  mdr_fee_decimal,
  fx_surcharge_decimal,
  CASE
    WHEN pricing_status = 'matched' THEN mdr_fee_decimal + fx_surcharge_decimal
    ELSE CAST(NULL AS decimal(38, 6))
  END AS revenue_decimal,
  DATE '{{ reporting_date }}' AS as_of
FROM calculated
{% endif %}
