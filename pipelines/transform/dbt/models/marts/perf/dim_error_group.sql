{#- Error groups of docs/02 section 5 (KPI-PERF-04): the core.perf_error_group rows plus the two groups the marts derive
    (psp_blocked: router_declined; unclassified: a code that table does not know). -#}
{{ config(materialized='view') }}

SELECT DISTINCT error_group, error_hardness FROM {{ ref('perf_error_group') }}
UNION
SELECT 'psp_blocked', 'hard'
UNION
SELECT 'unclassified', 'unknown'
