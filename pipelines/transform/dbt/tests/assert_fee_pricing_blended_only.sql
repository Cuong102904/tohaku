-- depends_on: {{ ref('fee_revenue') }}
{{ config(tags=['fee'], severity='error') }}
{%- if execute and load_relation(ref('merchant_pricing')) is none %}
SELECT 1 WHERE false
{%- else %}
-- fee_revenue only supports pricing_model = 'BLENDED'; fail explicitly if another model appears.
SELECT
  merchant_id,
  card_scheme,
  region_type,
  card_funding,
  currency,
  effective_from,
  pricing_model
FROM {{ ref('merchant_pricing') }}
WHERE pricing_model <> 'BLENDED'
{%- endif %}
