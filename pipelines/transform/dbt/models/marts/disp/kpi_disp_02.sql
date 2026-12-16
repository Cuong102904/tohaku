{#- KPI-DISP-02 (spec 2026-12-15-disp-analytics §5.4): chargeback rate. Disputes reaching stage dispute
    in the VN month over successful card captures of that month (core.money_event settled, card_network
    not null, count(DISTINCT attempt_id)). level compares the rate with vars disp_warning_rate and
    disp_breach_rate. -#}
{%- set as_of = require_as_of() -%}

WITH chargeback AS (
  SELECT chargeback_month_vn, merchant_id, card_network, count(*) AS chargeback_count
  FROM {{ ref('fct_dispute') }}
  WHERE is_chargeback
  GROUP BY 1, 2, 3
),

capture AS (
  SELECT
    CAST(date_trunc('month', e.event_date_vn) AS date) AS month_vn,
    e.merchant_id,
    e.card_network,
    count(DISTINCT e.attempt_id) AS capture_count
  FROM {{ ref('money_event') }} e
  LEFT JOIN {{ ref('merchant_profile') }} p
    ON p.merchant_id = e.merchant_id
   AND p.effective_from <= e.event_date_vn
   AND (p.effective_to IS NULL OR e.event_date_vn < p.effective_to)
  WHERE e.event_type = 'settled'
    AND e.card_network IS NOT NULL
    AND e.event_date_vn <= DATE '{{ as_of }}'
    AND COALESCE(p.is_test, false) = false
  GROUP BY 1, 2, 3
),

joined AS (
  SELECT
    COALESCE(cb.chargeback_month_vn, c.month_vn) AS chargeback_month_vn,
    COALESCE(cb.merchant_id, c.merchant_id) AS merchant_id,
    COALESCE(cb.card_network, c.card_network) AS card_network,
    COALESCE(cb.chargeback_count, 0) AS chargeback_count,
    COALESCE(c.capture_count, 0) AS capture_count
  FROM chargeback cb
  FULL OUTER JOIN capture c
    ON c.month_vn = cb.chargeback_month_vn
   AND c.merchant_id = cb.merchant_id
   AND c.card_network = cb.card_network
)

SELECT
  chargeback_month_vn,
  merchant_id,
  card_network,
  chargeback_count,
  capture_count,
  CAST(chargeback_count AS double) / NULLIF(capture_count, 0) AS chargeback_rate,
  CASE
    WHEN capture_count = 0 THEN NULL
    WHEN CAST(chargeback_count AS double) / capture_count >= {{ var('disp_breach_rate') }} THEN 'breach'
    WHEN CAST(chargeback_count AS double) / capture_count >= {{ var('disp_warning_rate') }} THEN 'warning'
    ELSE 'ok'
  END AS level
FROM joined
