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
attempt_versions AS (
  SELECT a.*
  FROM {{ ref('stg_payment_attempt') }} a
  WHERE COALESCE(a.is_deleted, false) = false
    {{ attempt_lsn_filter }}
),

{% if not execute or stg_mca_rel is not none %}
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

-- Aggregate attempt attributes first (matching money_event.sql) so manual_multiple captures that
-- reach charged before the parent payment_attempt still carry connector and card attributes.
attempt AS (
  SELECT
    v.merchant_id,
    v.attempt_id,
    max_by(v.connector, v.source_lsn) FILTER (WHERE v.connector IS NOT NULL) AS connector,
    max_by(v.connector_transaction_id, v.source_lsn) FILTER (WHERE v.connector_transaction_id IS NOT NULL) AS txn_id,
    max_by(v.card_network, v.source_lsn) FILTER (WHERE v.card_network IS NOT NULL) AS card_network,
    max_by(NULLIF(v.payment_method_type, ''), v.source_lsn) FILTER (WHERE NULLIF(v.payment_method_type, '') IS NOT NULL) AS card_funding,
    max_by(NULLIF(v.payment_method, ''), v.source_lsn) FILTER (WHERE NULLIF(v.payment_method, '') IS NOT NULL) AS payment_method,
    max_by(NULLIF(v.payment_method_data, ''), v.source_lsn) FILTER (WHERE NULLIF(v.payment_method_data, '') IS NOT NULL) AS issuer_country,
    COALESCE(min_by(v.capture_method, v.source_lsn) FILTER (WHERE v.capture_method IS NOT NULL), 'automatic') AS capture_method,
    min_by(v.merchant_connector_id, v.source_lsn) FILTER (WHERE v.merchant_connector_id IS NOT NULL) AS merchant_connector_id
  FROM attempt_versions v
  GROUP BY v.merchant_id, v.attempt_id
),

live_attempt AS (
  SELECT a.*
  FROM attempt a
  {% if not execute or stg_mca_rel is not none %}
  LEFT JOIN latest_mca mca
    ON a.merchant_connector_id = mca.merchant_connector_id
  WHERE COALESCE(mca.test_mode, false) = false
  {% endif %}
),

captured_events AS (
  -- Branch A: attempt-level capture (automatic / manual / NULL).
  SELECT
    a.attempt_id,
    a.merchant_id,
    a.connector,
    COALESCE(min_by(v.connector_transaction_id, v.source_lsn), a.txn_id) AS external_ref,
    a.txn_id AS parent_ref,
    a.card_network,
    a.card_funding,
    a.payment_method,
    a.issuer_country,
    min_by(v.currency, v.source_lsn) AS currency,
    min_by(v.amount, v.source_lsn) AS gross_minor,
    CAST(at_timezone(with_timezone(min_by(v.modified_at, v.source_lsn), 'UTC'), 'Asia/Ho_Chi_Minh') AS date) AS event_date_vn,
    min(v.source_lsn) AS source_lsn
  FROM attempt_versions v
  INNER JOIN live_attempt a
    ON a.merchant_id = v.merchant_id
   AND a.attempt_id = v.attempt_id
  WHERE v.status = 'charged'
    AND COALESCE(a.capture_method, 'automatic') <> 'manual_multiple'
  GROUP BY
    a.merchant_id,
    a.attempt_id,
    a.connector,
    a.txn_id,
    a.card_network,
    a.card_funding,
    a.payment_method,
    a.issuer_country

  {% if not execute or stg_captures_rel is not none %}
  UNION ALL
  -- Branch B: capture-level rows for manual_multiple attempts.
  SELECT
    a.attempt_id,
    a.merchant_id,
    a.connector,
    max_by(c.connector_capture_id, c.source_lsn) FILTER (WHERE c.connector_capture_id IS NOT NULL) AS external_ref,
    a.txn_id AS parent_ref,
    a.card_network,
    a.card_funding,
    a.payment_method,
    a.issuer_country,
    min_by(c.currency, c.source_lsn) FILTER (WHERE c.status = 'charged') AS currency,
    min_by(c.amount, c.source_lsn) FILTER (WHERE c.status = 'charged') AS gross_minor,
    CAST(at_timezone(with_timezone(min_by(c.modified_at, c.source_lsn) FILTER (WHERE c.status = 'charged'), 'UTC'), 'Asia/Ho_Chi_Minh') AS date) AS event_date_vn,
    min(c.source_lsn) FILTER (WHERE c.status = 'charged') AS source_lsn
  FROM {{ ref('stg_captures') }} c
  INNER JOIN live_attempt a
    ON a.merchant_id = c.merchant_id
   AND a.attempt_id = c.authorized_attempt_id
  WHERE COALESCE(c.is_deleted, false) = false
    AND a.capture_method = 'manual_multiple'
    {{ captures_lsn_filter }}
  GROUP BY
    a.merchant_id,
    a.attempt_id,
    c.capture_id,
    a.connector,
    a.txn_id,
    a.card_network,
    a.card_funding,
    a.payment_method,
    a.issuer_country
  HAVING count_if(c.status = 'charged') > 0
  {% endif %}
),

charged AS (
  SELECT
    attempt_id,
    merchant_id,
    connector,
    external_ref AS connector_transaction_id,
    external_ref,
    parent_ref,
    card_network,
    card_funding,
    payment_method,
    CASE
      WHEN issuer_country IS NULL THEN CAST(NULL AS varchar)
      WHEN issuer_country = 'VN' THEN 'DOMESTIC'
      ELSE 'INTERNATIONAL'
    END AS region_type,
    currency,
    gross_minor,
    event_date_vn
  FROM (
    SELECT
      e.*,
      row_number() OVER (
        PARTITION BY e.connector, e.external_ref
        ORDER BY e.source_lsn ASC
      ) AS charged_rank
    FROM captured_events e
    WHERE e.external_ref IS NOT NULL
      AND e.parent_ref IS NOT NULL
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
          + (CASE WHEN cost.card_funding IS NOT NULL THEN 1 ELSE 0 END) DESC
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
