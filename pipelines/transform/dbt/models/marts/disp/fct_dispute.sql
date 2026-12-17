{#- One row per dispute (spec 2026-12-15-disp-analytics §5.3). Rebuilt in full from every CDC version of
    stg_dispute read up to the as_of cut-off (00:00 VN of as_of + 1). Each milestone is the modified_at
    of the first version (by source_lsn) reaching it: opened_at (first version), dispute_stage_at (first
    at stage dispute or later: the chargeback), closed_at (first final status). Status, stage and
    challenge_required_by are those of the last version before the cut-off.
    The chargeback fee is the real one, fee_total_minor of the chargeback_fee settlement line whose
    external_ref is the connector_dispute_id (simulator ledger/money_events.py:284); no line yet is
    NULL with fee_status 'pending_file', never a tariff value. Excluded: tombstones, test_mode connector
    accounts, merchants is_test on the opening VN date (SCD2). -#}
{{ config(
    materialized='table',
    on_table_exists='replace',
    properties={
        'partitioning': "ARRAY['month(opened_date_vn)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
) }}

{%- set _ = require_as_of() -%}

WITH dispute AS (
  SELECT
    dispute_id,
    max_by(connector_dispute_id, source_lsn) AS connector_dispute_id,
    max_by(merchant_id, source_lsn) AS merchant_id,
    max_by(payment_id, source_lsn) AS payment_id,
    max_by(attempt_id, source_lsn) AS attempt_id,
    max_by(connector, source_lsn) AS connector,
    max_by(merchant_connector_id, source_lsn) AS merchant_connector_id,
    max_by(connector_reason_code, source_lsn) AS connector_reason_code,
    max_by(dispute_stage, source_lsn) AS dispute_stage,
    max_by(dispute_status, source_lsn) AS dispute_status,
    max_by(challenge_required_by, source_lsn) AS challenge_required_by,
    max_by(dispute_currency, source_lsn) AS dispute_currency,
    max_by(dispute_amount, source_lsn) AS dispute_amount_minor,
    max_by(COALESCE(is_deleted, false), source_lsn) AS is_deleted,
    min_by(modified_at, source_lsn) FILTER (WHERE NOT COALESCE(is_deleted, false)) AS opened_at,
    min_by(modified_at, source_lsn) FILTER (
      WHERE dispute_stage IN ('dispute', 'pre_arbitration') AND NOT COALESCE(is_deleted, false)
    ) AS dispute_stage_at,
    min_by(modified_at, source_lsn) FILTER (
      WHERE dispute_status IN ('dispute_won', 'dispute_lost', 'dispute_accepted', 'dispute_expired',
                               'dispute_cancelled')
        AND NOT COALESCE(is_deleted, false)
    ) AS closed_at
  FROM {{ ref('stg_dispute') }}
  WHERE modified_at < {{ perf_cutoff_utc() }}
  GROUP BY dispute_id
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

-- settlement_line already keeps only files delivered by as_of. A resent file repeats the same line:
-- per line identity (Heron source_line_id; Ibis and Kestrel have none, so batch, part and line number)
-- the latest delivery wins, then every distinct fee line of the dispute is summed.
fee_line AS (
  SELECT
    connector,
    external_ref,
    max_by(fee_total_minor, delivered_at) AS fee_minor,
    max_by(fee_currency, delivered_at) AS fee_currency
  FROM {{ ref('settlement_line') }}
  WHERE event_type = 'chargeback_fee'
  GROUP BY
    connector,
    external_ref,
    COALESCE(source_line_id, batch_id || '|' || CAST(part AS varchar) || '|' || CAST(line_no AS varchar))
),

fee AS (
  SELECT connector, external_ref, sum(fee_minor) AS fee_minor, arbitrary(fee_currency) AS fee_currency
  FROM fee_line
  GROUP BY connector, external_ref
),

dated AS (
  SELECT
    d.*,
    {{ perf_vn_date('d.opened_at') }} AS opened_date_vn,
    {{ perf_vn_date('d.closed_at') }} AS closed_date_vn,
    -- the money moves at the chargeback; a dispute that never got there is valued on its opening day
    {{ perf_vn_date('COALESCE(d.dispute_stage_at, d.opened_at)') }} AS amount_date_vn
  FROM dispute d
  WHERE NOT d.is_deleted
)

SELECT
  d.dispute_id,
  d.connector_dispute_id,
  d.merchant_id,
  d.payment_id,
  d.attempt_id,
  d.connector,
  a.card_network,
  d.connector_reason_code,
  r.reason_category,
  r.is_fraud,
  d.dispute_stage,
  d.dispute_status,
  d.challenge_required_by,
  d.opened_at,
  d.dispute_stage_at,
  d.closed_at,
  d.opened_date_vn,
  d.closed_date_vn,
  CAST(date_trunc('month', {{ perf_vn_date('d.dispute_stage_at') }}) AS date) AS chargeback_month_vn,
  d.dispute_stage_at IS NOT NULL AS is_chargeback,
  d.dispute_currency,
  d.dispute_amount_minor,
  CASE
    WHEN d.dispute_currency = 'VND' THEN d.dispute_amount_minor
    WHEN fx.rate IS NOT NULL THEN CAST(round(CAST(d.dispute_amount_minor AS decimal(38, 4)) * fx.rate / 100) AS bigint)
  END AS dispute_amount_vnd,
  fee.fee_minor AS chargeback_fee_minor,
  fee.fee_currency,
  CASE
    WHEN d.dispute_stage_at IS NULL THEN 'not_applicable'
    WHEN fee.fee_minor IS NOT NULL THEN 'from_file'
    ELSE 'pending_file'
  END AS fee_status
FROM dated d
LEFT JOIN attempt a
  ON a.attempt_id = d.attempt_id
 AND a.merchant_id = d.merchant_id
LEFT JOIN latest_mca mca
  ON mca.merchant_connector_id = d.merchant_connector_id
LEFT JOIN {{ ref('merchant_profile') }} p
  ON p.merchant_id = d.merchant_id
 AND p.effective_from <= d.opened_date_vn
 AND (p.effective_to IS NULL OR d.opened_date_vn < p.effective_to)
LEFT JOIN {{ ref('dispute_reason') }} r
  ON r.connector = d.connector
 AND r.connector_reason_code = d.connector_reason_code
LEFT JOIN {{ ref('fx_rate') }} fx
  ON fx.rate_date = d.amount_date_vn
 AND fx.base_currency = d.dispute_currency
 AND fx.quote_currency = 'VND'
LEFT JOIN fee
  ON fee.connector = d.connector
 AND fee.external_ref = d.connector_dispute_id
 AND d.dispute_stage_at IS NOT NULL
WHERE COALESCE(mca.test_mode, false) = false
  AND COALESCE(p.is_test, false) = false
