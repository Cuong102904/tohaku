{#- KPI-RECON-05 (docs/02 §6): actual settlement time of matched events, settlement date of the matched
    line - VN event date; mean and p90 against the commitment (mean of due date - event date, the
    due date core computed from the contract), and the late share (settled after the due date).
    Grain: month of the event x connector x card network. -#}
SELECT
  date_trunc('month', event_date_vn) AS month,
  connector,
  card_network,
  count(*) AS matched_count,
  avg(CAST(date_diff('day', event_date_vn, settlement_date) AS double)) AS avg_days,
  -- On bigint, approx_percentile returns a day count that occurs in the data, not an interpolation.
  approx_percentile(date_diff('day', event_date_vn, settlement_date), 0.9) AS p90_days,
  avg(CAST(date_diff('day', event_date_vn, due_date) AS double)) AS avg_commit_days,
  CAST(count_if(settlement_date > due_date) AS double) / count(*) AS late_rate,
  max(report_date) AS report_date
FROM {{ ref('fct_recon_event') }}
WHERE status = 'matched'
  AND settlement_date IS NOT NULL
GROUP BY 1, 2, 3
