{#- KPI-DISP-04 (spec 2026-12-15-disp-analytics §5.4): one row for as_of. due_in_3d_count is the size of
    dispute_work_list; expired_count the disputes expired with a closing date in the as_of VN month. -#}
{%- set as_of = require_as_of() -%}

SELECT
  DATE '{{ as_of }}' AS as_of,
  (SELECT count(*) FROM {{ ref('dispute_work_list') }}) AS due_in_3d_count,
  (
    SELECT count(*)
    FROM {{ ref('fct_dispute') }}
    WHERE dispute_status = 'dispute_expired'
      AND date_trunc('month', closed_date_vn) = date_trunc('month', DATE '{{ as_of }}')
  ) AS expired_count
