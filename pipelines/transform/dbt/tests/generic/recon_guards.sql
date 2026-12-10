{% test scd2_no_overlap(model) %}
WITH numbered AS (
  SELECT
    connector,
    card_scheme,
    COALESCE(region_type, '') AS region_type_key,
    COALESCE(card_funding, '') AS card_funding_key,
    currency,
    effective_from,
    effective_to,
    row_number() OVER (
      ORDER BY connector, card_scheme, region_type, card_funding, currency, effective_from, effective_to
    ) AS rn
  FROM {{ model }}
)
SELECT
  a.connector,
  a.card_scheme,
  a.currency,
  a.effective_from AS a_from,
  a.effective_to AS a_to,
  b.effective_from AS b_from,
  b.effective_to AS b_to
FROM numbered a
INNER JOIN numbered b
  ON a.rn < b.rn
 AND a.connector = b.connector
 AND a.card_scheme = b.card_scheme
 AND a.region_type_key = b.region_type_key
 AND a.card_funding_key = b.card_funding_key
 AND a.currency = b.currency
 AND a.effective_from < COALESCE(b.effective_to, DATE '9999-12-31')
 AND b.effective_from < COALESCE(a.effective_to, DATE '9999-12-31')
UNION ALL
SELECT
  connector,
  card_scheme,
  currency,
  effective_from AS a_from,
  effective_to AS a_to,
  effective_from AS b_from,
  effective_to AS b_to
FROM numbered
WHERE effective_to IS NOT NULL
  AND effective_from >= effective_to
{% endtest %}

{% test ibis_card_network_has_cost(model) %}
SELECT DISTINCT
  a.card_network,
  a.currency
FROM {{ ref('stg_payment_attempt') }} a
WHERE a.connector = 'ibis'
  AND (
    a.card_network IS NULL
    OR NOT EXISTS (
      SELECT 1
      FROM {{ model }} c
      WHERE c.connector = 'ibis'
        AND c.card_scheme = a.card_network
        AND c.currency = a.currency
    )
  )
{% endtest %}

{% test batch_net_equals_payout(model) %}
SELECT
  connector,
  batch_id,
  currency,
  SUM(CASE WHEN event_type = 'settled' THEN net_minor ELSE 0 END) AS settled_net_minor,
  -SUM(CASE WHEN event_type = 'payout' THEN net_minor ELSE 0 END) AS payout_minor
FROM {{ model }}
GROUP BY connector, batch_id, currency
HAVING SUM(CASE WHEN event_type = 'payout' THEN 1 ELSE 0 END) > 0
   AND SUM(net_minor) <> 0
{% endtest %}


{% test ic_plus_plus_components_sum(model) %}
-- IC++ rows: total = interchange + scheme fee + markup; BLENDED rows carry no components
-- (spec 2026-12-10 Lát A §3.3).
SELECT connector, card_scheme, currency, effective_from, pricing_model
FROM {{ model }}
WHERE (
    pricing_model = 'IC_PLUS_PLUS'
    AND (
      interchange_pct IS NULL OR scheme_fee_pct IS NULL OR markup_pct IS NULL
      OR interchange_pct + scheme_fee_pct + markup_pct <> expected_fee_pct
    )
  )
  OR (
    pricing_model = 'BLENDED'
    AND (interchange_pct IS NOT NULL OR scheme_fee_pct IS NOT NULL OR markup_pct IS NOT NULL)
  )
{% endtest %}


{% test has_no_rows(model) %}
-- Fails (or warns, by severity) when the model has any row.
SELECT * FROM {{ model }}
{% endtest %}

{% test manual_multiple_charged_has_captures(model) %}
-- depends_on: {{ ref('stg_captures') }}
-- depends_on: {{ ref('stg_payment_attempt') }}
-- A manual_multiple attempt that reached charged with no captures row: the capture-level rule
-- of money_event (spec 2026-12-10 Lát A §3.1, §10) would miss its settled events.
{%- set captures_rel = load_relation(ref('stg_captures')) if execute else none -%}
{%- if captures_rel is none %}
SELECT 1 WHERE false
{%- else %}
SELECT a.merchant_id, a.attempt_id
FROM {{ ref('stg_payment_attempt') }} a
WHERE a.status = 'charged'
  AND a.capture_method = 'manual_multiple'
  AND COALESCE(a.is_deleted, false) = false
  AND NOT EXISTS (
    SELECT 1
    FROM {{ ref('stg_captures') }} c
    WHERE c.merchant_id = a.merchant_id
      AND c.authorized_attempt_id = a.attempt_id
  )
GROUP BY a.merchant_id, a.attempt_id
{%- endif %}
{% endtest %}

{% test gross_median_within_ratio(model, ratio) %}
-- Unit plausibility (spec 2026-12-10 Lát A §5.3, unit_x100): the median VND gross of a file's
-- money lines must stay within `ratio` x the median of the same connector over the 30 days
-- before the file's settlement date.
WITH lines AS (
  SELECT connector, file_name, settlement_date, abs(gross_minor) AS gross
  FROM {{ model }}
  WHERE currency = 'VND'
    AND event_type NOT IN ('payout', 'reserve_adjustment', 'fee_other')
    AND gross_minor <> 0
),
per_file AS (
  SELECT connector, file_name, settlement_date, approx_percentile(gross, 0.5) AS median_gross
  FROM lines
  GROUP BY connector, file_name, settlement_date
)
SELECT f.connector, f.file_name, f.median_gross, approx_percentile(l.gross, 0.5) AS baseline
FROM per_file f
INNER JOIN lines l
  ON l.connector = f.connector
 AND l.settlement_date >= date_add('day', -30, f.settlement_date)
 AND l.settlement_date < f.settlement_date
GROUP BY f.connector, f.file_name, f.median_gross
HAVING f.median_gross > {{ ratio }} * approx_percentile(l.gross, 0.5)
{% endtest %}
