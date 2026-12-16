{#- KPI-DISP-03 (spec 2026-12-15-disp-analytics §5.4): win rate won / (won + lost) and accept rate
    accepted / closed, closed = won, lost, accepted, expired, cancelled. Grain: VN closing month x
    merchant x connector x reason_category. -#}
SELECT
  CAST(date_trunc('month', closed_date_vn) AS date) AS closed_month_vn,
  merchant_id,
  connector,
  reason_category,
  count_if(dispute_status = 'dispute_won') AS won_count,
  count_if(dispute_status = 'dispute_lost') AS lost_count,
  count_if(dispute_status = 'dispute_accepted') AS accepted_count,
  count(*) AS closed_count,
  CAST(count_if(dispute_status = 'dispute_won') AS double)
    / NULLIF(count_if(dispute_status IN ('dispute_won', 'dispute_lost')), 0) AS win_rate,
  CAST(count_if(dispute_status = 'dispute_accepted') AS double) / NULLIF(count(*), 0) AS accept_rate
FROM {{ ref('fct_dispute') }}
WHERE dispute_status IN ('dispute_won', 'dispute_lost', 'dispute_accepted', 'dispute_expired',
                         'dispute_cancelled')
GROUP BY 1, 2, 3, 4
