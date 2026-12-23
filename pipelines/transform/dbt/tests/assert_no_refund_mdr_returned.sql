-- depends_on: {{ ref('fee_revenue') }}
{{ config(tags=['fee'], severity='error') }}
{%- if execute and load_relation(ref('merchant_pricing')) is none %}
SELECT 1 WHERE false
{%- else %}
-- A6 contract guard: refund_mdr_returned = true is not implemented in S9; refuse explicitly.
SELECT
  merchant_id,
  card_scheme,
  region_type,
  card_funding,
  currency,
  effective_from,
  refund_mdr_returned
FROM {{ ref('merchant_pricing') }}
WHERE COALESCE(refund_mdr_returned, false) = true
{%- endif %}
