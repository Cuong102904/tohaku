-- depends_on: {{ ref('recon_run_input') }}
-- depends_on: {{ ref('stg_payment_attempt') }}
-- depends_on: {{ ref('stg_merchant_connector_account') }}
-- depends_on: {{ ref('connector_cost') }}
-- depends_on: {{ ref('merchant_profile') }}
-- depends_on: {{ ref('recon_internal') }}
{#- Connector cost per charged attempt (spec 2026-12-08-fee-margin, docs/06-fee-margin-rules.md).
    Rebuilt in full on every run, with the same as_of and source_lsn cut-off as the recon models,
    so the same input gives the same output and a row that no longer qualifies (a merchant that
    became is_test, a changed tariff) simply disappears. Does not touch money_event.
    cost_status takes its time reference from recon_internal.status (computed with the run's
    as_of), never from current_date. -#}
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
{% set stg_mca_rel = load_relation(ref('stg_merchant_connector_account')) if execute else none %}

{% if execute and stg_attempt_rel is none %}
SELECT
  CAST(NULL AS varchar) AS attempt_id,
  CAST(NULL AS varchar) AS connector,
  CAST(NULL AS varchar) AS connector_transaction_id,
  CAST(NULL AS varchar) AS merchant_id,
  CAST(NULL AS varchar) AS card_network,
  CAST(NULL AS varchar) AS currency,
  CAST(NULL AS bigint) AS gross_minor,
  CAST(NULL AS date) AS event_date_vn,
  CAST(NULL AS date) AS due_date,
  CAST(NULL AS bigint) AS expected_cost_minor,
  CAST(NULL AS bigint) AS file_cost_minor,
  CAST(NULL AS bigint) AS cost_minor,
  CAST(NULL AS varchar) AS cost_status,
  CAST(NULL AS date) AS as_of
WHERE false
{% else %}
{% set ctx = fromjson(recon_load_run_context()) %}
{% set lsn_max = ctx.get('source_lsn_max') %}
{% set lsn_max_filter = "AND a.source_lsn <= " ~ lsn_max if lsn_max is not none else "AND false" %}

WITH
{% if stg_mca_rel is not none %}
latest_mca AS (
  SELECT merchant_connector_id, test_mode
  FROM (
    SELECT
      merchant_connector_id,
      test_mode,
      is_deleted,
      row_number() OVER (
        PARTITION BY merchant_connector_id
        ORDER BY source_lsn DESC, kafka_offset DESC
      ) AS rn
    FROM {{ ref('stg_merchant_connector_account') }}
  )
  WHERE rn = 1 AND COALESCE(is_deleted, false) = false
),
{% endif %}

charged AS (
  -- stg_payment_attempt keeps every CDC version, so the same capture can have several charged
  -- rows (later updates, a duplicated connector_transaction_id). The first charged version wins,
  -- the same rule as money_event settled, so (connector, connector_transaction_id) is unique.
  SELECT
    attempt_id,
    merchant_id,
    connector,
    connector_transaction_id,
    card_network,
    currency,
    gross_minor,
    event_date_vn
  FROM (
    SELECT
      a.attempt_id,
      a.merchant_id,
      a.connector,
      a.connector_transaction_id,
      a.card_network,
      a.currency,
      a.amount AS gross_minor,
      CAST(a.modified_at + INTERVAL '7' hour AS date) AS event_date_vn,
      row_number() OVER (
        PARTITION BY a.connector, a.connector_transaction_id
        ORDER BY a.source_lsn ASC
      ) AS charged_rank
    FROM {{ ref('stg_payment_attempt') }} a
    {% if stg_mca_rel is not none %}
    LEFT JOIN latest_mca mca
      ON a.merchant_connector_id = mca.merchant_connector_id
    {% endif %}
    WHERE a.status = 'charged'
      AND a.connector_transaction_id IS NOT NULL
      AND COALESCE(a.is_deleted, false) = false
      {% if stg_mca_rel is not none %}
      AND COALESCE(mca.test_mode, false) = false
      {% endif %}
      {% if ctx.get('ready') %}
      {{ lsn_max_filter }}
      {% endif %}
  )
  WHERE charged_rank = 1
),

real_merchants AS (
  -- A merchant flagged is_test on the capture's VN date is excluded (SCD2 by VN date).
  SELECT c.*
  FROM charged c
  LEFT JOIN {{ ref('merchant_profile') }} p
    ON p.merchant_id = c.merchant_id
   AND p.effective_from <= c.event_date_vn
   AND (p.effective_to IS NULL OR c.event_date_vn < p.effective_to)
  WHERE COALESCE(p.is_test, false) = false
),

priced AS (
  SELECT
    c.*,
    cost.expected_fee_pct,
    cost.expected_fixed_fee_minor
  FROM real_merchants c
  LEFT JOIN {{ ref('connector_cost') }} cost
    ON cost.connector = c.connector
   AND cost.card_scheme = c.card_network
   AND cost.currency = c.currency
   AND cost.region_type IS NULL
   AND cost.card_funding IS NULL
   AND cost.effective_from <= c.event_date_vn
   AND (cost.effective_to IS NULL OR c.event_date_vn < cost.effective_to)
)

SELECT
  p.attempt_id,
  p.connector,
  p.connector_transaction_id,
  p.merchant_id,
  p.card_network,
  p.currency,
  p.gross_minor,
  p.event_date_vn,
  ri.due_date,
  CASE
    WHEN p.expected_fee_pct IS NOT NULL
    THEN {{ fee_minor('p.gross_minor', 'p.expected_fee_pct', 'p.expected_fixed_fee_minor') }}
  END AS expected_cost_minor,
  ri.file_fee_minor AS file_cost_minor,
  CASE
    WHEN p.expected_fee_pct IS NULL THEN CAST(NULL AS bigint)
    WHEN ri.file_fee_minor IS NOT NULL THEN ri.file_fee_minor
    ELSE {{ fee_minor('p.gross_minor', 'p.expected_fee_pct', 'p.expected_fixed_fee_minor') }}
  END AS cost_minor,
  CASE
    WHEN p.connector <> 'ibis' THEN 'no_cost_source'
    WHEN p.expected_fee_pct IS NULL THEN 'estimated_missing_tariff'
    WHEN ri.status IN ('matched', 'matched_with_diff') THEN 'actual'
    WHEN ri.status = 'missing_in_file' THEN 'estimated_missing_in_file'
    ELSE 'estimated_pending'
  END AS cost_status,
  DATE '{{ reporting_date }}' AS as_of
FROM priced p
LEFT JOIN {{ ref('recon_internal') }} ri
  ON ri.connector = p.connector
 AND ri.event_type = 'settled'
 AND ri.external_ref = p.connector_transaction_id
{% endif %}
