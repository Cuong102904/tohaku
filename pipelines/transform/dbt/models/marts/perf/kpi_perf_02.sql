{#- KPI-PERF-02 (docs/02 section 5): conversion per order. numerator = orders with at least one approved
    attempt, denominator = orders with at least one attempt sent to a connector. Dated by the intent's
    VN day; connector = the first connector the order was sent to. -#}
SELECT
  date_vn,
  first_sent_connector AS connector,
  merchant_id,
  currency,
  count_if(is_converted) AS numerator,
  count(*) AS denominator,
  CAST(count_if(is_converted) AS double) / NULLIF(count(*), 0) AS rate
FROM {{ ref('fct_payment_order') }}
GROUP BY 1, 2, 3, 4
