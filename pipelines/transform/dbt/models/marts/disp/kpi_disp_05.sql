{#- KPI-DISP-05 (spec 2026-12-15-disp-analytics §5.4): dispute loss of lost, accepted and expired
    disputes, dispute_amount_vnd plus the chargeback fee from the settlement file. A fee not yet in a
    file is never valued at 0 silently: it is left out of chargeback_fee_vnd and counted in
    fee_pending_count. The fee goes to VND with core.fx_rate of the chargeback VN date (fee_cost pattern). -#}
WITH loss AS (
  SELECT
    CAST(date_trunc('month', d.closed_date_vn) AS date) AS closed_month_vn,
    d.merchant_id,
    d.reason_category,
    d.dispute_amount_vnd,
    d.fee_status,
    CASE
      WHEN d.fee_currency = 'VND' THEN d.chargeback_fee_minor
      WHEN fx.rate IS NOT NULL THEN CAST(round(CAST(d.chargeback_fee_minor AS decimal(38, 4)) * fx.rate / 100) AS bigint)
    END AS chargeback_fee_vnd
  FROM {{ ref('fct_dispute') }} d
  LEFT JOIN {{ ref('fx_rate') }} fx
    ON fx.rate_date = {{ perf_vn_date('d.dispute_stage_at') }}
   AND fx.base_currency = d.fee_currency
   AND fx.quote_currency = 'VND'
  WHERE d.dispute_status IN ('dispute_lost', 'dispute_accepted', 'dispute_expired')
)

SELECT
  closed_month_vn,
  merchant_id,
  reason_category,
  sum(dispute_amount_vnd) + COALESCE(sum(chargeback_fee_vnd), 0) AS lost_amount_vnd,
  sum(chargeback_fee_vnd) AS chargeback_fee_vnd,
  count_if(fee_status = 'pending_file') AS fee_pending_count,
  count(*) AS dispute_count
FROM loss
GROUP BY 1, 2, 3
