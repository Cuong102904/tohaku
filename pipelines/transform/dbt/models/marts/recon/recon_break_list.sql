{#- Read-only list of open breaks for whoever follows them up (spec 2026-12-13-recon-analytics §5.4).
    Keys are stable, so a future resolution source can join on them. Ages come from the data only:
    breaks resolved outside the platform are not subtracted. Bank batches have no KPI of their own. -#}
{%- set report_date = require_as_of() -%}
SELECT
  subject,
  connector,
  event_type,
  external_ref,
  file_name,
  line_no,
  CAST(NULL AS varchar) AS batch_id,
  status,
  diff_type,
  amount_minor,
  currency,
  amount_vnd,
  item_date AS due_or_delivered_date,
  age_days,
  report_date
FROM {{ ref('recon_open_item') }}

UNION ALL

SELECT
  'bank_batch' AS subject,
  b.connector,
  CAST(NULL AS varchar) AS event_type,
  CAST(NULL AS varchar) AS external_ref,
  CAST(NULL AS varchar) AS file_name,
  CAST(NULL AS bigint) AS line_no,
  b.batch_id,
  b.status,
  CAST(NULL AS varchar) AS diff_type,
  CASE WHEN b.status = 'amount_diff' THEN abs(b.diff_minor) ELSE abs(b.payout_minor) END AS amount_minor,
  b.currency,
  {{ recon_to_vnd("CASE WHEN b.status = 'amount_diff' THEN abs(b.diff_minor) ELSE abs(b.payout_minor) END", 'b.currency', 'b.due_date') }} AS amount_vnd,
  b.due_date AS due_or_delivered_date,
  date_diff('day', b.due_date, DATE '{{ report_date }}') AS age_days,
  DATE '{{ report_date }}' AS report_date
FROM {{ ref('recon_bank_batch') }} b
WHERE b.status IN ('missing_in_bank', 'amount_diff')
