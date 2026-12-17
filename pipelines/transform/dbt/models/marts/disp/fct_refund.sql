{#- One row per refund (refund_id, merchant_id), pending and failure included (spec
    2026-12-15-disp-analytics §5.2). Rebuilt in full from every CDC version of stg_refund read up to the
    as_of cut-off (00:00 VN of as_of + 1), so a rerun with an old as_of gives the old answer.
    refund_date_vn is the VN date of the first version (by source_lsn) that reached success, never of a
    later UPDATE. Excluded: tombstones, test_mode connector accounts, merchants is_test on the refund's
    VN date (SCD2). -#}
{{ config(
    materialized='table',
    on_table_exists='replace',
    properties={
        'partitioning': "ARRAY['month(created_date_vn)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
) }}

{%- set _ = require_as_of() -%}

WITH refund AS (
  SELECT
    refund_id,
    merchant_id,
    max_by(payment_id, source_lsn) AS payment_id,
    max_by(attempt_id, source_lsn) AS attempt_id,
    max_by(connector, source_lsn) AS connector,
    max_by(merchant_connector_id, source_lsn) AS merchant_connector_id,
    max_by(refund_reason, source_lsn) AS refund_reason,
    max_by(refund_status, source_lsn) AS refund_status,
    max_by(currency, source_lsn) AS currency,
    max_by(refund_amount, source_lsn) AS refund_amount_minor,
    max_by(created_at, source_lsn) AS created_at,
    max_by(COALESCE(is_deleted, false), source_lsn) AS is_deleted,
    min_by(modified_at, source_lsn) FILTER (
      WHERE refund_status = 'success' AND NOT COALESCE(is_deleted, false)
    ) AS success_at
  FROM {{ ref('stg_refund') }}
  WHERE modified_at < {{ perf_cutoff_utc() }}
  GROUP BY refund_id, merchant_id
),

attempt AS (
  SELECT attempt_id, merchant_id, max_by(card_network, source_lsn) AS card_network
  FROM {{ ref('stg_payment_attempt') }}
  WHERE modified_at < {{ perf_cutoff_utc() }}
  GROUP BY attempt_id, merchant_id
),

latest_mca AS (
  SELECT merchant_connector_id, max_by(test_mode, source_lsn) AS test_mode
  FROM {{ ref('stg_merchant_connector_account') }}
  GROUP BY merchant_connector_id
),

dated AS (
  SELECT
    r.*,
    {{ perf_vn_date('r.created_at') }} AS created_date_vn,
    {{ perf_vn_date('r.success_at') }} AS refund_date_vn,
    -- the refund's event date: success when reached, else creation
    {{ perf_vn_date('COALESCE(r.success_at, r.created_at)') }} AS event_date_vn
  FROM refund r
  WHERE NOT r.is_deleted
)

SELECT
  d.refund_id,
  d.merchant_id,
  d.payment_id,
  d.attempt_id,
  d.connector,
  d.merchant_connector_id,
  a.card_network,
  p.mcc,
  d.refund_reason,
  d.refund_status,
  d.created_date_vn,
  d.refund_date_vn,
  d.currency,
  d.refund_amount_minor,
  CASE
    WHEN d.currency = 'VND' THEN d.refund_amount_minor
    WHEN f.rate IS NOT NULL THEN CAST(round(CAST(d.refund_amount_minor AS decimal(38, 4)) * f.rate / 100) AS bigint)
  END AS refund_amount_vnd
FROM dated d
LEFT JOIN attempt a
  ON a.attempt_id = d.attempt_id
 AND a.merchant_id = d.merchant_id
LEFT JOIN latest_mca mca
  ON mca.merchant_connector_id = d.merchant_connector_id
LEFT JOIN {{ ref('merchant_profile') }} p
  ON p.merchant_id = d.merchant_id
 AND p.effective_from <= d.event_date_vn
 AND (p.effective_to IS NULL OR d.event_date_vn < p.effective_to)
LEFT JOIN {{ ref('fx_rate') }} f
  ON f.rate_date = d.event_date_vn
 AND f.base_currency = d.currency
 AND f.quote_currency = 'VND'
WHERE COALESCE(mca.test_mode, false) = false
  AND COALESCE(p.is_test, false) = false
