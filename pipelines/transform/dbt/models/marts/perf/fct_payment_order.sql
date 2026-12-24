{#- One row per payment intent that has at least one attempt sent to a connector (docs/02 section 4.5),
    dated by the intent's VN creation day. Built from fct_payment_attempt, so the same exclusions apply.
    is_rescued: the first sent attempt was declined and a later one was approved. rescue_kind: retry_type
    of the sent attempts from the second one up to the first approved one (auto_retry, manual_retry, mixed).
    Rebuilt in full on every run (spec 2026-12-10-perf-analytics, section 5.1). -#}
{{ config(
    materialized='table',
    on_table_exists='replace',
    properties={
        'partitioning': "ARRAY['month(date_vn)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
    },
    tags=['perf'],
) }}

WITH sent AS (
  SELECT
    payment_id, merchant_id, attempt_id, connector, status_class, error_group, retry_type, created_at,
    row_number() OVER (PARTITION BY payment_id, merchant_id ORDER BY created_at, attempt_id) AS seq
  FROM {{ ref('fct_payment_attempt') }}
  WHERE is_sent
),

first_ok AS (
  SELECT payment_id, merchant_id, min(seq) AS ok_seq, count(*) AS approved_attempts
  FROM sent
  WHERE status_class = 'approved'
  GROUP BY 1, 2
),

per_order AS (
  SELECT
    s.payment_id,
    s.merchant_id,
    count(*) AS attempts_sent,
    max_by(s.connector, -s.seq) AS first_sent_connector,
    max_by(s.status_class, -s.seq) AS first_sent_status,
    max_by(s.error_group, -s.seq) AS first_error_group,
    COALESCE(max(f.approved_attempts), 0) AS approved_attempts,
    max(f.ok_seq) AS ok_seq
  FROM sent s
  LEFT JOIN first_ok f ON f.payment_id = s.payment_id AND f.merchant_id = s.merchant_id
  GROUP BY 1, 2
),

rescue AS (
  SELECT
    s.payment_id,
    s.merchant_id,
    count(DISTINCT s.retry_type) AS kinds,
    min(s.retry_type) AS kind_min
  FROM sent s
  JOIN per_order p ON p.payment_id = s.payment_id AND p.merchant_id = s.merchant_id
  WHERE p.ok_seq IS NOT NULL AND s.seq >= 2 AND s.seq <= p.ok_seq
  GROUP BY 1, 2
)

SELECT
  p.payment_id,
  p.merchant_id,
  {{ perf_vn_date('i.created_at') }} AS date_vn,
  i.currency,
  i.amount AS amount_minor,
  p.attempts_sent,
  p.first_sent_connector,
  p.first_sent_status,
  p.first_error_group,
  p.approved_attempts,
  p.approved_attempts > 0 AS is_converted,
  (p.first_sent_status = 'declined' AND p.approved_attempts > 0) AS is_rescued,
  CASE
    WHEN p.first_sent_status = 'declined' AND p.approved_attempts > 0 THEN
      CASE
        WHEN r.kinds = 1 THEN r.kind_min
        WHEN r.kinds > 1 THEN 'mixed'
      END
  END AS rescue_kind,
  CASE
    WHEN i.currency = 'VND' THEN i.amount
    WHEN f.rate IS NOT NULL THEN CAST(round(CAST(i.amount AS decimal(38, 4)) * f.rate / 100) AS bigint)
  END AS amount_vnd,
  DATE '{{ require_as_of() }}' AS as_of
FROM per_order p
JOIN {{ ref('intent_current') }} i
  ON i.payment_id = p.payment_id AND i.merchant_id = p.merchant_id
 AND COALESCE(i.is_deleted, false) = false
LEFT JOIN rescue r ON r.payment_id = p.payment_id AND r.merchant_id = p.merchant_id
LEFT JOIN {{ ref('fx_rate') }} f
  ON f.rate_date = {{ perf_vn_date('i.created_at') }}
 AND f.base_currency = i.currency
 AND f.quote_currency = 'VND'
