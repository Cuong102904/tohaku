{#- KPI-DISP-01 (spec 2026-12-15-disp-analytics §5.4): refund rate. Successful refund amount of the VN
    refund date over that day's GMV (core.money_event settled, by event_date_vn), per original currency.
    A day with refunds and no GMV gives a NULL rate; a small GMV may give a rate above 1. The GMV columns
    repeat on each refund_reason row of the same day, merchant and currency. -#}
{%- set as_of = require_as_of() -%}

WITH refund AS (
  SELECT
    refund_date_vn,
    merchant_id,
    mcc,
    refund_reason,
    currency,
    sum(refund_amount_minor) AS refund_amount_minor,
    count(*) AS refund_count
  FROM {{ ref('fct_refund') }}
  WHERE refund_status = 'success'
  GROUP BY 1, 2, 3, 4, 5
),

gmv AS (
  SELECT
    e.event_date_vn,
    e.merchant_id,
    e.currency,
    sum(e.amount_minor) AS gmv_minor,
    -- manual_multiple: several settled rows for one payment still count once
    count(DISTINCT e.attempt_id) AS capture_count
  FROM {{ ref('money_event') }} e
  LEFT JOIN {{ ref('merchant_profile') }} p
    ON p.merchant_id = e.merchant_id
   AND p.effective_from <= e.event_date_vn
   AND (p.effective_to IS NULL OR e.event_date_vn < p.effective_to)
  WHERE e.event_type = 'settled'
    AND e.event_date_vn <= DATE '{{ as_of }}'
    AND COALESCE(p.is_test, false) = false
  GROUP BY 1, 2, 3
)

SELECT
  r.refund_date_vn,
  r.merchant_id,
  r.mcc,
  r.refund_reason,
  r.currency,
  r.refund_amount_minor,
  g.gmv_minor,
  CAST(r.refund_amount_minor AS double) / NULLIF(g.gmv_minor, 0) AS refund_rate,
  r.refund_count,
  g.capture_count,
  CAST(r.refund_count AS double) / NULLIF(g.capture_count, 0) AS refund_count_rate
FROM refund r
LEFT JOIN gmv g
  ON g.event_date_vn = r.refund_date_vn
 AND g.merchant_id = r.merchant_id
 AND g.currency = r.currency
