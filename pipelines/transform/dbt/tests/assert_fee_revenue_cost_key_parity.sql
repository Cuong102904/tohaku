{{ config(tags=['fee'], severity='error') }}
{%- if execute and (load_relation(ref('fee_revenue')) is none or load_relation(ref('fee_cost')) is none) %}
SELECT 1 WHERE false
{%- else %}
-- fee_revenue and fee_cost share the same capture-scope contract and must have 1-to-1 key parity.
SELECT
  COALESCE(r.connector, c.connector) AS connector,
  COALESCE(r.connector_transaction_id, c.connector_transaction_id) AS connector_transaction_id,
  r.connector_transaction_id IS NOT NULL AS in_revenue,
  c.connector_transaction_id IS NOT NULL AS in_cost
FROM {{ ref('fee_revenue') }} r
FULL OUTER JOIN {{ ref('fee_cost') }} c
  ON c.connector = r.connector
 AND c.connector_transaction_id = r.connector_transaction_id
WHERE r.connector_transaction_id IS NULL
   OR c.connector_transaction_id IS NULL
{%- endif %}
