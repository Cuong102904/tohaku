-- depends_on: {{ ref('recon_run_input') }}
-- depends_on: {{ ref('stg_payment_attempt') }}
-- depends_on: {{ ref('stg_captures') }}
-- depends_on: {{ ref('stg_merchant_connector_account') }}
-- depends_on: {{ ref('connector_cost') }}
-- depends_on: {{ ref('merchant_profile') }}
-- depends_on: {{ ref('recon_internal') }}
-- depends_on: {{ ref('settlement_line') }}
{#- Connector cost per qualified captured event (S9b, docs/06-fee-margin-rules.md).
    Rebuilt in full on every run with the same as_of and source_lsn / captures_lsn cut-offs as
    recon_run_input so repeated runs are idempotent. Shares the exact capture-scope contract with
    fee_revenue (attempt_versions -> live_attempt -> automatic/manual vs manual_multiple captures,
    excluding is_deleted, test_mode, and SCD2 is_test merchants). Prices all connectors present in
    connector_cost using specificity matching (region_type, card_funding, fx_fee_pct) and keeps
    unpriced connectors as no_cost_source. -#}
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
  CAST(NULL AS date) AS due_date,
  CAST(NULL AS date) AS settlement_date,
  CAST(NULL AS bigint) AS expected_cost_minor,
  CAST(NULL AS bigint) AS file_cost_minor,
  CAST(NULL AS varchar) AS file_cost_currency,
  CAST(NULL AS decimal(18, 8)) AS file_fx_rate,
  CAST(NULL AS bigint) AS expected_cost_file_ccy_minor,
  CAST(NULL AS bigint) AS cost_minor,
  CAST(NULL AS varchar) AS cost_currency,
  CAST(NULL AS varchar) AS cost_status,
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

cost_connectors AS (
  SELECT DISTINCT connector
  FROM {{ ref('connector_cost') }}
),

priced AS (
  SELECT
    c.*,
    cc.connector IS NOT NULL AS has_cost_source,
    c.expected_fee_pct + COALESCE(c.fx_fee_pct, DECIMAL '0') AS total_expected_fee_pct
  FROM (
    SELECT
      rm.*,
      cost.expected_fee_pct,
      cost.fx_fee_pct,
      cost.expected_fixed_fee_minor,
      row_number() OVER (
        PARTITION BY rm.connector, rm.connector_transaction_id
        ORDER BY
          (CASE WHEN cost.region_type IS NOT NULL THEN 1 ELSE 0 END)
          + (CASE WHEN cost.card_funding IS NOT NULL THEN 1 ELSE 0 END) DESC,
          cost.effective_from DESC NULLS LAST,
          COALESCE(cost.region_type, '') DESC,
          COALESCE(cost.card_funding, '') DESC
      ) AS cost_rank
    FROM real_merchants rm
    LEFT JOIN {{ ref('connector_cost') }} cost
      ON cost.connector = rm.connector
     AND cost.card_scheme = rm.card_network
     AND cost.currency = rm.currency
     AND cost.effective_from <= rm.event_date_vn
     AND (cost.effective_to IS NULL OR rm.event_date_vn < cost.effective_to)
     AND (cost.region_type IS NULL OR cost.region_type = rm.region_type)
     AND (cost.card_funding IS NULL OR cost.card_funding = rm.card_funding)
  ) c
  LEFT JOIN cost_connectors cc
    ON cc.connector = c.connector
  WHERE c.cost_rank = 1
),

with_expected AS (
  SELECT
    p.*,
    CASE
      WHEN p.has_cost_source AND p.expected_fee_pct IS NOT NULL
      THEN CAST(p.gross_minor AS decimal(38, 10)) * p.total_expected_fee_pct / DECIMAL '100'
        + CAST(p.expected_fixed_fee_minor AS decimal(38, 10))
    END AS expected_fee_exact,
    CASE
      WHEN p.has_cost_source AND p.expected_fee_pct IS NOT NULL
      THEN {{ fee_minor('p.gross_minor', 'p.total_expected_fee_pct', 'p.expected_fixed_fee_minor') }}
    END AS expected_cost_minor
  FROM priced p
),

first_settled_line AS (
  SELECT
    connector,
    external_ref,
    settlement_date,
    fee_currency,
    fx_rate
  FROM (
    SELECT
      sl.connector,
      sl.external_ref,
      sl.settlement_date,
      sl.fee_currency,
      sl.fx_rate,
      row_number() OVER (
        PARTITION BY sl.connector, sl.external_ref
        ORDER BY sl.delivered_at ASC, sl.file_name ASC, sl.line_no ASC
      ) AS match_rank
    FROM {{ ref('settlement_line') }} sl
    WHERE sl.event_type = 'settled'
      AND sl.external_ref IS NOT NULL
  )
  WHERE match_rank = 1
)

SELECT
  p.attempt_id,
  p.connector,
  p.connector_transaction_id,
  p.external_ref,
  p.parent_ref,
  p.merchant_id,
  p.card_network,
  p.card_funding,
  p.region_type,
  p.currency,
  p.gross_minor,
  p.event_date_vn,
  ri.due_date,
  CASE
    WHEN ri.status IN ('matched', 'matched_with_diff') THEN sf.settlement_date
    ELSE CAST(NULL AS date)
  END AS settlement_date,
  p.expected_cost_minor,
  ri.file_fee_minor AS file_cost_minor,
  CASE
    WHEN ri.status IN ('matched', 'matched_with_diff') THEN sf.fee_currency
    ELSE CAST(NULL AS varchar)
  END AS file_cost_currency,
  CASE
    WHEN ri.status IN ('matched', 'matched_with_diff') THEN sf.fx_rate
    ELSE CAST(NULL AS decimal(18, 8))
  END AS file_fx_rate,
  CASE
    WHEN ri.file_fee_minor IS NOT NULL AND p.expected_fee_exact IS NOT NULL
    THEN {{ fee_in_file_currency('p.expected_fee_exact', 'sf.fx_rate', 'COALESCE(sf.fee_currency <> p.currency, false)') }}
  END AS expected_cost_file_ccy_minor,
  CASE
    WHEN NOT p.has_cost_source OR p.expected_fee_pct IS NULL THEN CAST(NULL AS bigint)
    WHEN ri.file_fee_minor IS NOT NULL THEN ri.file_fee_minor
    ELSE p.expected_cost_minor
  END AS cost_minor,
  CASE
    WHEN NOT p.has_cost_source OR p.expected_fee_pct IS NULL THEN CAST(NULL AS varchar)
    WHEN ri.file_fee_minor IS NOT NULL THEN COALESCE(sf.fee_currency, p.currency)
    ELSE p.currency
  END AS cost_currency,
  CASE
    WHEN NOT p.has_cost_source THEN 'no_cost_source'
    WHEN p.expected_fee_pct IS NULL THEN 'estimated_missing_tariff'
    WHEN ri.status IN ('matched', 'matched_with_diff') THEN 'actual'
    WHEN ri.status = 'missing_in_file' THEN 'estimated_missing_in_file'
    ELSE 'estimated_pending'
  END AS cost_status,
  DATE '{{ reporting_date }}' AS as_of
FROM with_expected p
LEFT JOIN {{ ref('recon_internal') }} ri
  ON ri.connector = p.connector
 AND ri.event_type = 'settled'
 AND ri.external_ref = p.external_ref
LEFT JOIN first_settled_line sf
  ON sf.connector = p.connector
 AND sf.external_ref = p.external_ref
{% endif %}
