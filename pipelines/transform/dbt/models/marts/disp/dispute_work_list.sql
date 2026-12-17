{#- Daily work list of the dispute team (spec 2026-12-15-disp-analytics §5.4, §6): every dispute still
    dispute_opened whose current challenge_required_by (as of the cut-off, so a deadline reset at stage
    dispute wins) falls in [cutoff, cutoff + 3 days), cutoff = 00:00 VN of as_of + 1. -#}
{%- set as_of = require_as_of() -%}

SELECT
  DATE '{{ as_of }}' AS as_of,
  dispute_id,
  connector_dispute_id,
  merchant_id,
  connector,
  dispute_stage,
  reason_category,
  dispute_currency,
  dispute_amount_minor,
  dispute_amount_vnd,
  challenge_required_by,
  date_diff('day', DATE '{{ as_of }}', {{ perf_vn_date('challenge_required_by') }}) AS days_left
FROM {{ ref('fct_dispute') }}
WHERE dispute_status = 'dispute_opened'
  AND challenge_required_by >= {{ perf_cutoff_utc() }}
  AND challenge_required_by < {{ perf_cutoff_utc() }} + INTERVAL '3' day
