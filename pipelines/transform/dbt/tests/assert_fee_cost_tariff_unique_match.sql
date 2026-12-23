{{ config(tags=['fee'], severity='error') }}
{%- if execute and (load_relation(ref('fee_cost')) is none or load_relation(ref('connector_cost')) is none) %}
SELECT 1 WHERE false
{%- else %}
-- Every priced row in fee_cost must match exactly one connector_cost row at its top specificity.
WITH candidates AS (
  SELECT
    c.connector,
    c.connector_transaction_id,
    (CASE WHEN cost.region_type IS NOT NULL THEN 1 ELSE 0 END)
      + (CASE WHEN cost.card_funding IS NOT NULL THEN 1 ELSE 0 END) AS specificity
  FROM {{ ref('fee_cost') }} c
  INNER JOIN {{ ref('connector_cost') }} cost
    ON cost.connector = c.connector
   AND cost.card_scheme = c.card_network
   AND cost.currency = c.currency
   AND cost.effective_from <= c.event_date_vn
   AND (cost.effective_to IS NULL OR c.event_date_vn < cost.effective_to)
   AND (cost.region_type IS NULL OR cost.region_type = c.region_type)
   AND (cost.card_funding IS NULL OR cost.card_funding = c.card_funding)
  WHERE c.cost_status NOT IN ('no_cost_source', 'estimated_missing_tariff')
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
