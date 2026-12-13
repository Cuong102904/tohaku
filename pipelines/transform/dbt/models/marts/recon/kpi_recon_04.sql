{#- KPI-RECON-04 (docs/02 §6): breaks by kind, count and VND. Kinds: missing_in_file, missing_internal,
    duplicate and core's diff_type (amount, fee, fee_downgrade, fx, both; `both` once, as its own kind).
    Day: due date of an event, VN delivery date of a file-only line. -#}
SELECT
  item_date AS report_day,
  connector,
  break_kind,
  count(*) AS break_count,
  sum(amount_vnd) AS amount_vnd,
  max(report_date) AS report_date
FROM {{ ref('recon_open_item') }}
GROUP BY 1, 2, 3
