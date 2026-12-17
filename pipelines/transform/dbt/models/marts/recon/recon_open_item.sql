{#- Every open break of the event and file side in one shape, shared by KPI-RECON-02/03/04 and the break
    list so the three add up the same rows. Not a KPI itself (spec 2026-12-13-recon-analytics §5.3). -#}
SELECT
  'money_event' AS subject,
  connector,
  event_type,
  external_ref,
  CAST(NULL AS varchar) AS file_name,
  CAST(NULL AS bigint) AS line_no,
  status,
  diff_type,
  CASE WHEN status = 'missing_in_file' THEN 'missing_in_file' ELSE diff_type END AS break_kind,
  gross_minor AS amount_minor,
  currency,
  break_vnd AS amount_vnd,
  amount_diff_abs_vnd,
  fee_diff_abs_vnd,
  due_date AS item_date,
  age_days,
  report_date
FROM {{ ref('fct_recon_event') }}
WHERE is_open_break

UNION ALL

SELECT
  'file_line' AS subject,
  connector,
  event_type,
  external_ref,
  file_name,
  line_no,
  status,
  CAST(NULL AS varchar) AS diff_type,
  status AS break_kind,
  gross_minor AS amount_minor,
  currency,
  gross_vnd AS amount_vnd,
  0 AS amount_diff_abs_vnd,
  0 AS fee_diff_abs_vnd,
  delivered_date_vn AS item_date,
  age_days,
  report_date
FROM {{ ref('fct_recon_file_line') }}
WHERE status IN ('missing_internal', 'duplicate')
