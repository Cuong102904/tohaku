-- depends_on: {{ ref('recon_run_input') }}
-- depends_on: {{ ref('fee_revenue') }}
-- depends_on: {{ ref('fee_cost') }}
-- depends_on: {{ ref('fx_rate') }}
{#- Daily fee margin per VN capture date x merchant x connector x card_network x currency
    (KPI-FEE-03, docs/06-fee-margin-rules.md).
    Revenue decimals from fee_revenue are summed per daily group and rounded half-up ONCE before
    computing margin and VND conversion. Cost VND conversion groups costed attempts into
    (cost_currency, cost_fx_date) sub-buckets (settlement_date for actual, event_date_vn for
    estimated) and rounds half-up per sub-bucket using a set-based 7-day FX lookup. -#}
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

WITH
joined AS (
  SELECT
    r.event_date_vn,
    r.merchant_id,
    r.connector,
    r.card_network,
    r.currency,
    r.gross_minor,
    r.pricing_status = 'matched' AS is_priced,
    r.revenue_decimal,
    c.cost_status NOT IN ('no_cost_source', 'estimated_missing_tariff') AS is_costed,
    r.pricing_status = 'matched'
      AND c.cost_status NOT IN ('no_cost_source', 'estimated_missing_tariff') AS is_covered,
    c.expected_cost_minor,
    c.cost_minor,
    c.cost_currency,
    CASE
      WHEN c.cost_status = 'actual' AND c.settlement_date IS NOT NULL THEN c.settlement_date
      ELSE c.event_date_vn
    END AS cost_fx_date
  FROM {{ ref('fee_revenue') }} r
  INNER JOIN {{ ref('fee_cost') }} c
    ON c.connector = r.connector
   AND c.connector_transaction_id = r.connector_transaction_id
),

fx_keys AS (
  SELECT DISTINCT
    currency,
    event_date_vn AS target_date
  FROM joined
  WHERE currency <> 'VND'
  UNION
  SELECT DISTINCT
    cost_currency AS currency,
    cost_fx_date AS target_date
  FROM joined
  WHERE is_costed
    AND cost_currency <> 'VND'
),

fx_lookup AS (
  -- Set-based 7-day fallback lookup (Trino 484 compatible).
  SELECT
    k.currency,
    k.target_date,
    max_by(fx.rate, fx.rate_date) AS rate,
    max(fx.rate_date) AS matched_rate_date,
    date_diff('day', max(fx.rate_date), k.target_date) AS fx_age_days
  FROM fx_keys k
  LEFT JOIN {{ ref('fx_rate') }} fx
    ON fx.base_currency = k.currency
   AND fx.quote_currency = 'VND'
   AND fx.rate_date BETWEEN date_add('day', -7, k.target_date) AND k.target_date
  GROUP BY k.currency, k.target_date
),

cost_buckets AS (
  SELECT
    j.event_date_vn,
    j.merchant_id,
    j.connector,
    j.card_network,
    j.currency,
    j.cost_currency,
    j.cost_fx_date,
    max(cost_fx.rate) AS cost_fx_rate,
    sum(j.cost_minor) AS bucket_cost_minor,
    sum(CASE WHEN j.is_covered THEN j.cost_minor ELSE 0 END) AS bucket_covered_cost_minor
  FROM joined j
  LEFT JOIN fx_lookup cost_fx
    ON j.cost_currency <> 'VND'
   AND cost_fx.currency = j.cost_currency
   AND cost_fx.target_date = j.cost_fx_date
  WHERE j.is_costed
  GROUP BY
    j.event_date_vn,
    j.merchant_id,
    j.connector,
    j.card_network,
    j.currency,
    j.cost_currency,
    j.cost_fx_date
),

cost_vnd_agg AS (
  SELECT
    event_date_vn,
    merchant_id,
    connector,
    card_network,
    currency,
    CAST(sum(
      CASE
        WHEN cost_currency = 'VND' THEN bucket_cost_minor
        WHEN cost_fx_rate IS NOT NULL THEN
          CAST(floor(CAST(bucket_cost_minor AS decimal(38, 4)) * cost_fx_rate / {{ currency_minor_unit_divisor('cost_currency') }} + DECIMAL '0.5') AS bigint)
      END
    ) AS bigint) AS cost_vnd,
    CAST(sum(
      CASE
        WHEN cost_currency = 'VND' THEN bucket_covered_cost_minor
        WHEN cost_fx_rate IS NOT NULL THEN
          CAST(floor(CAST(bucket_covered_cost_minor AS decimal(38, 4)) * cost_fx_rate / {{ currency_minor_unit_divisor('cost_currency') }} + DECIMAL '0.5') AS bigint)
      END
    ) AS bigint) AS covered_cost_vnd
  FROM cost_buckets
  GROUP BY event_date_vn, merchant_id, connector, card_network, currency
),

daily_base AS (
  SELECT
    j.event_date_vn,
    j.merchant_id,
    j.connector,
    j.card_network,
    j.currency,
    count(*) AS attempt_count,
    count_if(j.is_priced) AS priced_attempt_count,
    count_if(j.is_costed) AS costed_attempt_count,
    count_if(j.is_covered) AS both_priced_and_costed_count,
    sum(j.gross_minor) AS gmv_orig_minor,
    sum(CASE WHEN j.is_covered THEN j.gross_minor ELSE 0 END) AS costed_gmv_orig_minor,
    CASE
      WHEN count_if(j.is_priced) > 0
      THEN CAST(floor(sum(CASE WHEN j.is_priced THEN j.revenue_decimal END) + DECIMAL '0.5') AS bigint)
      ELSE CAST(NULL AS bigint)
    END AS revenue_orig_minor,
    CASE
      WHEN count_if(j.is_covered) > 0
      THEN CAST(floor(sum(CASE WHEN j.is_covered THEN j.revenue_decimal END) + DECIMAL '0.5') AS bigint)
      ELSE CAST(NULL AS bigint)
    END AS covered_revenue_orig_minor,
    sum(j.expected_cost_minor) AS expected_cost_orig_minor,
    CASE
      WHEN count_if(j.is_costed) > 0 AND bool_and(NOT j.is_costed OR j.cost_currency = j.currency)
      THEN sum(CASE WHEN j.is_costed THEN j.cost_minor ELSE 0 END)
      ELSE CAST(NULL AS bigint)
    END AS cost_orig_minor,
    CASE
      WHEN count_if(j.is_covered) > 0 AND bool_and(NOT j.is_covered OR j.cost_currency = j.currency)
      THEN CAST(floor(sum(CASE WHEN j.is_covered THEN j.revenue_decimal END) + DECIMAL '0.5') AS bigint)
        - sum(CASE WHEN j.is_covered THEN j.cost_minor ELSE 0 END)
      ELSE CAST(NULL AS bigint)
    END AS margin_orig_minor,
    max(cap_fx.rate) AS cap_fx_rate,
    CASE
      WHEN (j.currency <> 'VND' AND max(cap_fx.rate) IS NULL)
        OR count_if(j.is_costed AND j.cost_currency <> 'VND' AND cost_fx.rate IS NULL) > 0
      THEN 'stale'
      WHEN (j.currency <> 'VND' AND max(cap_fx.fx_age_days) > 0)
        OR count_if(j.is_costed AND j.cost_currency <> 'VND' AND cost_fx.fx_age_days > 0) > 0
      THEN 'fallback'
      ELSE 'ok'
    END AS fx_status
  FROM joined j
  LEFT JOIN fx_lookup cap_fx
    ON j.currency <> 'VND'
   AND cap_fx.currency = j.currency
   AND cap_fx.target_date = j.event_date_vn
  LEFT JOIN fx_lookup cost_fx
    ON j.is_costed
   AND j.cost_currency <> 'VND'
   AND cost_fx.currency = j.cost_currency
   AND cost_fx.target_date = j.cost_fx_date
  GROUP BY
    j.event_date_vn,
    j.merchant_id,
    j.connector,
    j.card_network,
    j.currency
),

valued AS (
  SELECT
    d.*,
    CASE
      WHEN d.fx_status = 'stale' THEN CAST(NULL AS bigint)
      WHEN d.currency = 'VND' THEN d.gmv_orig_minor
      ELSE CAST(floor(CAST(d.gmv_orig_minor AS decimal(38, 4)) * d.cap_fx_rate / {{ currency_minor_unit_divisor('d.currency') }} + DECIMAL '0.5') AS bigint)
    END AS gmv_vnd,
    CASE
      WHEN d.fx_status = 'stale' THEN CAST(NULL AS bigint)
      WHEN d.currency = 'VND' THEN d.costed_gmv_orig_minor
      ELSE CAST(floor(CAST(d.costed_gmv_orig_minor AS decimal(38, 4)) * d.cap_fx_rate / {{ currency_minor_unit_divisor('d.currency') }} + DECIMAL '0.5') AS bigint)
    END AS costed_gmv_vnd,
    CASE
      WHEN d.fx_status = 'stale' OR d.revenue_orig_minor IS NULL THEN CAST(NULL AS bigint)
      WHEN d.currency = 'VND' THEN d.revenue_orig_minor
      ELSE CAST(floor(CAST(d.revenue_orig_minor AS decimal(38, 4)) * d.cap_fx_rate / {{ currency_minor_unit_divisor('d.currency') }} + DECIMAL '0.5') AS bigint)
    END AS revenue_vnd,
    CASE
      WHEN d.fx_status = 'stale' OR d.covered_revenue_orig_minor IS NULL THEN CAST(NULL AS bigint)
      WHEN d.currency = 'VND' THEN d.covered_revenue_orig_minor
      ELSE CAST(floor(CAST(d.covered_revenue_orig_minor AS decimal(38, 4)) * d.cap_fx_rate / {{ currency_minor_unit_divisor('d.currency') }} + DECIMAL '0.5') AS bigint)
    END AS covered_revenue_vnd,
    CASE
      WHEN d.fx_status = 'stale' OR d.costed_attempt_count = 0 THEN CAST(NULL AS bigint)
      ELSE cv.cost_vnd
    END AS cost_vnd,
    CASE
      WHEN d.fx_status = 'stale' OR d.both_priced_and_costed_count = 0 THEN CAST(NULL AS bigint)
      ELSE cv.covered_cost_vnd
    END AS covered_cost_vnd
  FROM daily_base d
  LEFT JOIN cost_vnd_agg cv
    ON cv.event_date_vn = d.event_date_vn
   AND cv.merchant_id = d.merchant_id
   AND cv.connector = d.connector
   AND cv.card_network IS NOT DISTINCT FROM d.card_network
   AND cv.currency = d.currency
),

with_margin AS (
  SELECT
    v.*,
    CASE
      WHEN v.fx_status <> 'stale' AND v.both_priced_and_costed_count > 0
      THEN v.covered_revenue_vnd - v.covered_cost_vnd
      ELSE CAST(NULL AS bigint)
    END AS margin_vnd
  FROM valued v
)

SELECT
  event_date_vn,
  merchant_id,
  connector,
  card_network,
  currency,
  attempt_count,
  priced_attempt_count,
  costed_attempt_count,
  both_priced_and_costed_count,
  gmv_orig_minor,
  costed_gmv_orig_minor,
  revenue_orig_minor,
  expected_cost_orig_minor,
  cost_orig_minor,
  margin_orig_minor,
  gmv_vnd,
  costed_gmv_vnd,
  revenue_vnd,
  cost_vnd,
  margin_vnd,
  CASE
    WHEN fx_status <> 'stale' AND both_priced_and_costed_count > 0
    THEN 100.0 * CAST(margin_vnd AS double) / NULLIF(CAST(costed_gmv_vnd AS double), 0)
    ELSE CAST(NULL AS double)
  END AS margin_pct_of_costed_gmv,
  CASE
    WHEN fx_status <> 'stale' AND both_priced_and_costed_count > 0
    THEN 100.0 * CAST(margin_vnd AS double) / NULLIF(CAST(gmv_vnd AS double), 0)
    ELSE CAST(NULL AS double)
  END AS margin_pct_of_total_gmv,
  100.0 * CAST(costed_gmv_orig_minor AS double) / NULLIF(CAST(gmv_orig_minor AS double), 0) AS margin_coverage_pct,
  fx_status,
  DATE '{{ reporting_date }}' AS as_of
FROM with_margin
