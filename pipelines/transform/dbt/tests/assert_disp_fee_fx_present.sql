-- A chargeback fee from a settlement file in a foreign currency needs a core.fx_rate on the VN date of
-- dispute_stage_at, the same join kpi_disp_05 uses; without it chargeback_fee_vnd is NULL and the loss is
-- understated silently. Returns the offenders so the build fails.
SELECT d.dispute_id, d.fee_currency, {{ perf_vn_date('d.dispute_stage_at') }} AS rate_date
FROM {{ ref('fct_dispute') }} d
LEFT JOIN {{ ref('fx_rate') }} fx
  ON fx.rate_date = {{ perf_vn_date('d.dispute_stage_at') }}
 AND fx.base_currency = d.fee_currency
 AND fx.quote_currency = 'VND'
WHERE d.dispute_status IN ('dispute_lost', 'dispute_accepted', 'dispute_expired')
  AND d.fee_status = 'from_file'
  AND d.fee_currency <> 'VND'
  AND fx.rate IS NULL
