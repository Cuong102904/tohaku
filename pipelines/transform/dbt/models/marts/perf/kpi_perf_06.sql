{#- KPI-PERF-06 (docs/02 section 5): 3DS drop. numerator = 3DS attempts that did not pass (failed or
    abandoned), denominator = 3DS attempts with a final outcome (passed, failed, abandoned; `pending` is
    still open and counted nowhere). failed_n and abandoned_n split the numerator. Cuts by issuer and
    device are not in the lake (card_network only). -#}
SELECT
  date_vn,
  connector,
  merchant_id,
  card_network,
  count_if(three_ds_outcome IN ('failed', 'abandoned')) AS numerator,
  count(*) AS denominator,
  CAST(count_if(three_ds_outcome IN ('failed', 'abandoned')) AS double) / NULLIF(count(*), 0) AS rate,
  count_if(three_ds_outcome = 'failed') AS failed_n,
  count_if(three_ds_outcome = 'abandoned') AS abandoned_n
FROM {{ ref('fct_payment_attempt') }}
WHERE three_ds_outcome IN ('passed', 'failed', 'abandoned')
GROUP BY 1, 2, 3, 4
