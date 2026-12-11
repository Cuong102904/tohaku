{#- KPI-PERF-01 (docs/02 section 5): approval rate per attempt. numerator = approved attempts,
    denominator = attempts sent to a connector (approved + declined; blocked and in-progress ones are
    out). Grain: VN day x connector x merchant x the cuts below. The rate exists only here. -#}
SELECT
  date_vn,
  connector,
  merchant_id,
  card_network,
  payment_method,
  three_ds,
  hour_vn,
  amount_band,
  currency,
  count_if(is_approved) AS numerator,
  count(*) AS denominator,
  CAST(count_if(is_approved) AS double) / NULLIF(count(*), 0) AS rate,
  sum(CASE WHEN is_approved THEN amount_vnd END) AS numerator_amount_vnd,
  sum(amount_vnd) AS denominator_amount_vnd,
  CAST(sum(CASE WHEN is_approved THEN amount_vnd END) AS double) / NULLIF(sum(amount_vnd), 0) AS rate_amount
FROM {{ ref('fct_payment_attempt') }}
WHERE is_sent
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9
