{#- KPI-PERF-03 (docs/02 section 5): revenue saved by retry. numerator = rescued orders (first sent attempt
    declined, a later one approved), denominator = orders whose first sent attempt was declined.
    connector = the connector of the first attempt. rescued_auto / rescued_manual / rescued_mixed split the
    numerator by retry kind. -#}
SELECT
  date_vn,
  first_sent_connector AS connector,
  merchant_id,
  currency,
  first_error_group,
  count_if(is_rescued) AS numerator,
  count(*) AS denominator,
  CAST(count_if(is_rescued) AS double) / NULLIF(count(*), 0) AS rate,
  count_if(rescue_kind = 'auto_retry') AS rescued_auto,
  count_if(rescue_kind = 'manual_retry') AS rescued_manual,
  count_if(rescue_kind = 'mixed') AS rescued_mixed,
  sum(CASE WHEN is_rescued THEN amount_vnd END) AS rescued_amount_vnd
FROM {{ ref('fct_payment_order') }}
WHERE first_sent_status = 'declined'
GROUP BY 1, 2, 3, 4, 5
