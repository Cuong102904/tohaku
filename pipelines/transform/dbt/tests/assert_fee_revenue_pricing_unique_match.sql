{{ config(tags=['fee'], severity='error') }}
{%- if execute and (load_relation(ref('fee_revenue')) is none or load_relation(ref('merchant_pricing')) is none) %}
SELECT 1 WHERE false
{%- else %}
-- Every matched row in fee_revenue must match exactly one merchant_pricing row at its top specificity.
WITH candidates AS (
  SELECT
    r.connector,
    r.connector_transaction_id,
    CASE WHEN mp.card_funding IS NOT NULL THEN 1 ELSE 0 END AS specificity
  FROM {{ ref('fee_revenue') }} r
  INNER JOIN {{ ref('merchant_pricing') }} mp
    ON mp.merchant_id = r.merchant_id
   AND mp.card_scheme = r.card_network
   AND mp.region_type = r.region_type
   AND mp.currency = r.currency
   AND mp.pricing_model = 'BLENDED'
   AND (mp.card_funding IS NULL OR mp.card_funding = r.card_funding)
   AND mp.effective_from <= r.event_date_vn
   AND (mp.effective_to IS NULL OR r.event_date_vn < mp.effective_to)
  WHERE r.pricing_status = 'matched'
),
best AS (
  SELECT
    connector,
    connector_transaction_id,
    max(specificity) AS top
  FROM candidates
  GROUP BY connector, connector_transaction_id
)
SELECT
  c.connector,
  c.connector_transaction_id,
  count(*) AS rows_at_top
FROM candidates c
INNER JOIN best b
  ON b.connector = c.connector
 AND b.connector_transaction_id = c.connector_transaction_id
 AND c.specificity = b.top
GROUP BY c.connector, c.connector_transaction_id
HAVING count(*) <> 1
{%- endif %}
