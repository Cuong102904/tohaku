{#- KPI-RECON-01 (docs/02 §6): match rate. numerator = matched events, denominator = events already due
    (due_date before the report date: matched, matched_with_diff, missing_in_file); pending is out.
    By count and by VND value of the internal amount. Grain: due date x connector x event type x merchant. -#}
SELECT
  due_date,
  connector,
  event_type,
  merchant_id,
  count_if(status = 'matched') AS matched_count,
  count(*) AS due_count,
  CAST(count_if(status = 'matched') AS double) / NULLIF(count(*), 0) AS rate,
  sum(CASE WHEN status = 'matched' THEN gross_vnd ELSE 0 END) AS matched_vnd,
  sum(gross_vnd) AS due_vnd,
  CAST(sum(CASE WHEN status = 'matched' THEN gross_vnd ELSE 0 END) AS double) / NULLIF(sum(gross_vnd), 0)
    AS rate_amount,
  max(report_date) AS report_date
FROM {{ ref('fct_recon_event') }}
WHERE is_due
GROUP BY 1, 2, 3, 4
