{#- KPI-RECON-03 (docs/02 §6): open breaks by age band at the report date, count and VND. Age of an
    event = report date - due date; of a file-only line = report date - VN delivery date. -#}
SELECT
  connector,
  CASE
    WHEN age_days <= 2 THEN '0-2'
    WHEN age_days <= 7 THEN '3-7'
    WHEN age_days <= 30 THEN '8-30'
    ELSE '>30'
  END AS age_band,
  count(*) AS break_count,
  sum(amount_vnd) AS amount_vnd,
  max(report_date) AS report_date
FROM {{ ref('recon_open_item') }}
GROUP BY 1, 2
