{#- KPI-PERF-04 (docs/02 section 5): why attempts fail. numerator = declined + blocked attempts of one error
    group, denominator = all declined + blocked attempts of the same VN day x connector x merchant.
    unclassified_share = share of the `unclassified` group in that denominator (the data-quality signal). -#}
WITH grouped AS (
  SELECT date_vn, connector, merchant_id, error_group, error_hardness, count(*) AS numerator
  FROM {{ ref('fct_payment_attempt') }}
  WHERE status_class IN ('declined', 'blocked')
  GROUP BY 1, 2, 3, 4, 5
)
SELECT
  date_vn,
  connector,
  merchant_id,
  error_group,
  error_hardness,
  numerator,
  sum(numerator) OVER (PARTITION BY date_vn, connector, merchant_id) AS denominator,
  CAST(numerator AS double) / NULLIF(sum(numerator) OVER (PARTITION BY date_vn, connector, merchant_id), 0) AS rate,
  CAST(sum(CASE WHEN error_group = 'unclassified' THEN numerator ELSE 0 END)
         OVER (PARTITION BY date_vn, connector, merchant_id) AS double)
    / NULLIF(sum(numerator) OVER (PARTITION BY date_vn, connector, merchant_id), 0) AS unclassified_share
FROM grouped
