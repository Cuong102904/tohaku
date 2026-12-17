{#- KPI-PERF-05 (docs/02 section 5): attempts per order. numerator = attempts sent to a connector,
    denominator = orders attempted; rate = the average. orders_1 .. orders_4plus is the distribution. -#}
SELECT
  date_vn,
  first_sent_connector AS connector,
  merchant_id,
  currency,
  sum(attempts_sent) AS numerator,
  count(*) AS denominator,
  CAST(sum(attempts_sent) AS double) / NULLIF(count(*), 0) AS rate,
  count_if(attempts_sent = 1) AS orders_1,
  count_if(attempts_sent = 2) AS orders_2,
  count_if(attempts_sent = 3) AS orders_3,
  count_if(attempts_sent >= 4) AS orders_4plus
FROM {{ ref('fct_payment_order') }}
GROUP BY 1, 2, 3, 4
