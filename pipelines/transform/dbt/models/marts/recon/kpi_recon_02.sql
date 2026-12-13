{#- KPI-RECON-02 (docs/02 §6): money not reconciled, absolute VND at the report date. missing_in_file and
    missing_internal and duplicate count their whole amount; a matched_with_diff event counts its amount
    difference under `amount` and its fee difference under `fee` (a `both` event feeds the two). -#}
SELECT connector, 'missing_in_file' AS break_kind, sum(amount_vnd) AS amount_vnd, max(report_date) AS report_date
FROM {{ ref('recon_open_item') }} WHERE break_kind = 'missing_in_file' GROUP BY 1
UNION ALL
SELECT connector, 'missing_internal', sum(amount_vnd), max(report_date)
FROM {{ ref('recon_open_item') }} WHERE break_kind = 'missing_internal' GROUP BY 1
UNION ALL
SELECT connector, 'duplicate', sum(amount_vnd), max(report_date)
FROM {{ ref('recon_open_item') }} WHERE break_kind = 'duplicate' GROUP BY 1
UNION ALL
SELECT connector, 'amount', sum(amount_diff_abs_vnd), max(report_date)
FROM {{ ref('recon_open_item') }} WHERE status = 'matched_with_diff' GROUP BY 1
UNION ALL
SELECT connector, 'fee', sum(fee_diff_abs_vnd), max(report_date)
FROM {{ ref('recon_open_item') }} WHERE status = 'matched_with_diff' GROUP BY 1
