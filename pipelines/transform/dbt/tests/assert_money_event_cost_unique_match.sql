{{ config(tags=['recon']) }}
{#- A build that selects connector_cost alone pulls this test in before money_event exists. -#}
{%- if execute and load_relation(ref('money_event')) is none %}
SELECT 1 WHERE false
{%- else %}
-- Every money_event row matches exactly one connector_cost row at the best specificity
-- (spec 2026-12-10 Lát A §3.3): two rows tied at the same level are a reference-data error.
WITH candidates AS (
  SELECT
    m.connector,
    m.event_type,
    m.external_ref,
    (CASE WHEN c.region_type IS NOT NULL THEN 1 ELSE 0 END)
      + (CASE WHEN c.card_funding IS NOT NULL THEN 1 ELSE 0 END) AS specificity
  FROM {{ ref('money_event') }} m
  INNER JOIN {{ ref('connector_cost') }} c
    ON c.connector = m.connector
   AND c.card_scheme = m.card_network
   AND c.currency = m.currency
   AND c.effective_from <= m.event_date_vn
   AND (c.effective_to IS NULL OR m.event_date_vn < c.effective_to)
   AND (c.region_type IS NULL OR c.region_type = m.region_type)
   AND (c.card_funding IS NULL OR c.card_funding = m.card_funding)
),
best AS (
  SELECT connector, event_type, external_ref, max(specificity) AS top
  FROM candidates
  GROUP BY connector, event_type, external_ref
)
SELECT c.connector, c.event_type, c.external_ref, count(*) AS rows_at_top
FROM candidates c
INNER JOIN best b
  ON b.connector = c.connector AND b.event_type = c.event_type AND b.external_ref = c.external_ref
 AND c.specificity = b.top
GROUP BY c.connector, c.event_type, c.external_ref
HAVING count(*) <> 1
{%- endif %}
