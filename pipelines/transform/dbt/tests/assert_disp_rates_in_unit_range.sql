-- Chargeback, win and accept rates lie in [0, 1] (spec 2026-12-15-disp-analytics §6). NULL rates
-- (zero denominator) pass. Refund rate is excluded on purpose. Returns the offenders.
SELECT 'kpi_disp_02' AS model, chargeback_rate AS rate FROM {{ ref('kpi_disp_02') }}
WHERE chargeback_rate < 0 OR chargeback_rate > 1
UNION ALL
SELECT 'kpi_disp_03.win_rate', win_rate FROM {{ ref('kpi_disp_03') }}
WHERE win_rate < 0 OR win_rate > 1
UNION ALL
SELECT 'kpi_disp_03.accept_rate', accept_rate FROM {{ ref('kpi_disp_03') }}
WHERE accept_rate < 0 OR accept_rate > 1
