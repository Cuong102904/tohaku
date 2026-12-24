{#- One row per payment attempt, with the class, error group and 3DS outcome the performance KPIs need
    (spec 2026-12-10-perf-analytics, section 5.1). Rebuilt in full on every run over core.attempt_current
    (the incremental current state), so a changed reference file, fx_rate, error-group seed or as_of is
    always reflected and a row that no longer qualifies (a merchant that became is_test) disappears.

    Excluded, like docs/02 section 4.3: deleted attempts (CDC tombstones), merchants flagged is_test on
    the attempt's VN date (SCD2), and connector accounts in test_mode.
    as_of: the last VN day reported. An attempt still authentication_pending `three_ds_timeout_minutes`
    after its creation, at the cut-off (00:00 VN of as_of + 1 day), is `abandoned`; a younger one is
    `pending`. Never the clock. -#}
{{ config(
    materialized='table',
    on_table_exists='replace',
    properties={
        'partitioning': "ARRAY['month(date_vn)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
    tags=['perf'],
) }}

{% set reporting_date = require_as_of() %}

WITH live AS (
  SELECT
    a.*,
    {{ perf_vn_date('a.created_at') }} AS date_vn
  FROM {{ ref('attempt_current') }} a
  WHERE COALESCE(a.is_deleted, false) = false
),

real AS (
  -- test connector accounts and test merchants never count (SCD2 by the attempt's VN date)
  SELECT l.*
  FROM live l
  LEFT JOIN {{ ref('dim_connector') }} c
    ON c.merchant_connector_id = l.merchant_connector_id
  LEFT JOIN {{ ref('dim_merchant') }} m
    ON m.merchant_id = l.merchant_id
   AND m.effective_from <= l.date_vn
   AND (m.effective_to IS NULL OR l.date_vn < m.effective_to)
  WHERE COALESCE(c.test_mode, false) = false
    AND COALESCE(m.is_test, false) = false
),

classified AS (
  SELECT
    r.*,
    {{ perf_status_class('r.status') }} AS status_class,
    COALESCE(r.authentication_type = 'three_ds', false) AS is_three_ds
  FROM real r
)

SELECT
  c.attempt_id,
  c.merchant_id,
  c.payment_id,
  c.connector,
  c.created_at,
  c.date_vn,
  hour(c.created_at + INTERVAL '7' hour) AS hour_vn,
  c.status,
  c.status_class,
  c.status_class IN ('approved', 'declined') AS is_sent,
  c.status_class = 'approved' AS is_approved,
  c.status_class = 'declined' AS is_declined,
  c.status_class = 'blocked' AS is_blocked,
  CASE
    WHEN c.status_class = 'declined' THEN COALESCE(g.error_group, 'unclassified')
    WHEN c.status_class = 'blocked' THEN 'psp_blocked'
  END AS error_group,
  CASE
    WHEN c.status_class = 'declined' THEN COALESCE(g.error_hardness, 'unknown')
    WHEN c.status_class = 'blocked' THEN 'hard'
  END AS error_hardness,
  c.is_three_ds AS three_ds,
  CASE
    WHEN NOT c.is_three_ds OR c.status_class IN ('blocked', 'anomalous') THEN 'none'
    WHEN c.status = 'authentication_failed' THEN 'failed'
    WHEN c.status = 'authentication_pending' THEN
      CASE WHEN c.created_at + INTERVAL '{{ perf_three_ds_timeout_minutes() }}' minute <= {{ perf_cutoff_utc() }}
           THEN 'abandoned' ELSE 'pending' END
    WHEN c.status IN ('authentication_successful', 'authorizing', 'pending')
      OR c.status_class IN ('approved', 'declined') THEN 'passed'
    ELSE 'pending'
  END AS three_ds_outcome,
  c.retry_type,
  c.payment_method,
  c.card_network,
  c.amount AS amount_minor,
  c.currency,
  CASE
    WHEN c.currency = 'VND' THEN c.amount
    WHEN f.rate IS NOT NULL THEN CAST(round(CAST(c.amount AS decimal(38, 4)) * f.rate / 100) AS bigint)
  END AS amount_vnd,
  CASE
    WHEN c.currency = 'VND' THEN
      CASE WHEN c.amount < 100000 THEN '<100k' WHEN c.amount < 1000000 THEN '100k-1m'
           WHEN c.amount < 10000000 THEN '1m-10m' ELSE '>10m' END
    WHEN f.rate IS NOT NULL THEN
      CASE WHEN round(CAST(c.amount AS decimal(38, 4)) * f.rate / 100) < 100000 THEN '<100k'
           WHEN round(CAST(c.amount AS decimal(38, 4)) * f.rate / 100) < 1000000 THEN '100k-1m'
           WHEN round(CAST(c.amount AS decimal(38, 4)) * f.rate / 100) < 10000000 THEN '1m-10m'
           ELSE '>10m' END
    ELSE 'unknown'
  END AS amount_band,
  c.source_lsn,
  DATE '{{ reporting_date }}' AS as_of
FROM classified c
LEFT JOIN {{ ref('perf_error_group') }} g
  ON g.connector = c.connector
 AND g.error_code = c.error_code
LEFT JOIN {{ ref('fx_rate') }} f
  ON f.rate_date = c.date_vn
 AND f.base_currency = c.currency
 AND f.quote_currency = 'VND'
