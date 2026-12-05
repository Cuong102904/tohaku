{{ config(enabled=var('ci_guards', false) | as_bool) }}

-- Source 3 DQ checks:
-- 1. fx_rate bounds & continuity
-- 2. mcc 4-digit format & uniqueness
-- 3. SCD2 no_overlap, no_gap, single_open_row for merchant_profile and merchant_pricing
-- 4. Region-split fee bounds excluding pricing_exceptions seed
-- 5. Point-in-time joins on stg_merchant_account and charged stg_payment_attempt (Asia/Ho_Chi_Minh)

WITH fx_bounds AS (
  SELECT 'fx_rate_out_of_bounds' AS err, CAST(rate_date AS varchar) AS detail
  FROM {{ ref('fx_rate') }}
  WHERE rate < 15000 OR rate > 35000
),
fx_gaps AS (
  SELECT 'fx_rate_date_gap' AS err, CAST(rate_date AS varchar) AS detail
  FROM (
    SELECT
      rate_date,
      LEAD(rate_date) OVER (PARTITION BY base_currency, quote_currency ORDER BY rate_date) AS next_date
    FROM {{ ref('fx_rate') }}
  ) t
  WHERE next_date IS NOT NULL
    AND DATE_DIFF('day', rate_date, next_date) <> 1
),
mcc_bad AS (
  SELECT 'mcc_invalid_format' AS err, mcc AS detail
  FROM {{ ref('mcc') }}
  WHERE NOT REGEXP_LIKE(mcc, '^[0-9]{4}$')
     OR TRIM(description) = ''
     OR TRIM(mcc_group) = ''
),
mcc_dup AS (
  SELECT 'mcc_duplicate' AS err, mcc AS detail
  FROM {{ ref('mcc') }}
  GROUP BY mcc
  HAVING COUNT(*) > 1
),
prof_ordered AS (
  SELECT
    merchant_id,
    effective_from,
    effective_to,
    LEAD(effective_from) OVER (PARTITION BY merchant_id ORDER BY effective_from) AS next_from,
    SUM(CASE WHEN effective_to IS NULL THEN 1 ELSE 0 END) OVER (PARTITION BY merchant_id) AS open_cnt
  FROM {{ ref('merchant_profile') }}
),
prof_bad AS (
  SELECT 'profile_scd2_violation' AS err, merchant_id AS detail
  FROM prof_ordered
  WHERE open_cnt <> 1
     OR (effective_to IS NOT NULL AND effective_from >= effective_to)
     OR (next_from IS NOT NULL AND effective_to IS DISTINCT FROM next_from)
     OR (next_from IS NULL AND effective_to IS NOT NULL)
),
price_ordered AS (
  SELECT
    merchant_id,
    card_scheme,
    region_type,
    COALESCE(card_funding, '__ANY__') AS funding_key,
    currency,
    blended_pct,
    effective_from,
    effective_to,
    LEAD(effective_from) OVER (
      PARTITION BY merchant_id, card_scheme, region_type, COALESCE(card_funding, '__ANY__'), currency
      ORDER BY effective_from
    ) AS next_from,
    SUM(CASE WHEN effective_to IS NULL THEN 1 ELSE 0 END) OVER (
      PARTITION BY merchant_id, card_scheme, region_type, COALESCE(card_funding, '__ANY__'), currency
    ) AS open_cnt
  FROM {{ ref('merchant_pricing') }}
),
price_bad AS (
  SELECT 'pricing_scd2_violation' AS err, merchant_id || '|' || card_scheme AS detail
  FROM price_ordered
  WHERE open_cnt <> 1
     OR (effective_to IS NOT NULL AND effective_from >= effective_to)
     OR (next_from IS NOT NULL AND effective_to IS DISTINCT FROM next_from)
     OR (next_from IS NULL AND effective_to IS NOT NULL)
),
fee_bounds_bad AS (
  SELECT 'pricing_fee_out_of_bounds' AS err, p.merchant_id || '|' || p.region_type AS detail
  FROM {{ ref('merchant_pricing') }} p
  LEFT JOIN {{ ref('pricing_exceptions') }} ex
    ON p.merchant_id = ex.merchant_id
   AND p.region_type = ex.region_type
   AND p.effective_from = CAST(ex.effective_from AS date)
  WHERE ex.merchant_id IS NULL
    AND (
      (p.region_type = 'DOMESTIC' AND (p.blended_pct < 2.2000 OR p.blended_pct > 3.0000))
      OR (p.region_type = 'INTERNATIONAL' AND (p.blended_pct < 3.0000 OR p.blended_pct > 3.5000))
    )
),
pit_merchant_bad AS (
  SELECT 'merchant_pit_missing_profile_or_mcc' AS err, ma.merchant_id AS detail
  FROM {{ ref('stg_merchant_account') }} ma
  LEFT JOIN {{ ref('merchant_profile') }} mp
    ON ma.merchant_id = mp.merchant_id
   AND CAST(ma.created_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) >= mp.effective_from
   AND (mp.effective_to IS NULL OR CAST(ma.created_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) < mp.effective_to)
  LEFT JOIN {{ ref('mcc') }} m
    ON mp.mcc = m.mcc
  GROUP BY ma.merchant_id, ma.source_lsn
  HAVING COUNT(mp.merchant_id) <> 1 OR COUNT(m.mcc) <> 1
),
pit_attempt_bad AS (
  SELECT 'attempt_pit_missing_pricing' AS err, pa.attempt_id AS detail
  FROM {{ ref('stg_payment_attempt') }} pa
  LEFT JOIN {{ ref('merchant_pricing') }} pr
    ON pa.merchant_id = pr.merchant_id
   AND pa.card_network = pr.card_scheme
   AND pa.currency = pr.currency
   AND CAST(pa.created_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) >= pr.effective_from
   AND (pr.effective_to IS NULL OR CAST(pa.created_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) < pr.effective_to)
  WHERE pa.status = 'charged'
    AND pa.card_network IS NOT NULL
    AND pa.merchant_connector_id NOT LIKE 'mca_sandbox_%'
  GROUP BY pa.attempt_id, pa.card_network
  HAVING COUNT(pr.merchant_id) = 0
      OR (pa.card_network = 'Napas' AND COUNT(pr.merchant_id) <> 1)
)

SELECT * FROM fx_bounds
UNION ALL SELECT * FROM fx_gaps
UNION ALL SELECT * FROM mcc_bad
UNION ALL SELECT * FROM mcc_dup
UNION ALL SELECT * FROM prof_bad
UNION ALL SELECT * FROM price_bad
UNION ALL SELECT * FROM fee_bounds_bad
UNION ALL SELECT * FROM pit_merchant_bad
UNION ALL SELECT * FROM pit_attempt_bad
